"""Flow ``quality_hr`` — run HR marts quality checks + publish Artifacts.

Prefect 3 features demonstrated:
* **Subflows** — ``quality_hr_flow`` calls ``publish_artifacts_subflow`` as a
  nested flow. Subflows have no direct equivalent in Airflow (TaskGroups are
  the closest analogy but lack independent run tracking).
* **Prefect Artifacts** — ``create_table_artifact()`` publishes a rich table
  visible in the Prefect UI on every run. Replaces the custom
  ``DataQualityCheckOperator`` from airflow-bigquery.
"""
from __future__ import annotations

from prefect import flow, task
from prefect.artifacts import create_table_artifact
from prefect.logging import get_run_logger

from flows.common import DEFAULT_TAGS, on_flow_failure
from hr_pipeline.config import Settings
from hr_pipeline.quality import build_marts_quality_suite, run_suite
from hr_pipeline.warehouse import get_warehouse


@task(log_prints=True)
def run_quality_checks() -> dict:
    """Execute the HR marts quality suite and return a serialisable report."""
    settings = Settings.from_env()
    suite = build_marts_quality_suite(
        marts_schema=settings.marts_schema,
        freshness_max_age_hours=settings.freshness_error_hours,
    )
    with get_warehouse(settings, read_only=True) as wh:
        report = run_suite(wh, suite)
    return report.as_dict()


@flow(name="publish-quality-artifacts", log_prints=True)
def publish_artifacts_subflow(report: dict) -> None:
    """Subflow: publish the quality report as a Prefect Artifact table.

    Extracted as a subflow so it can be called independently or reused.
    Demonstrates Prefect's native subflow composition — no Airflow equivalent.
    """
    rows = [
        {
            "check": r["name"],
            "status": "✓ PASS" if r["passed"] else (
                "✗ FAIL" if r["severity"] == "error" else "⚠ WARN"
            ),
            "failing_rows": r["failing_rows"],
            "description": r["description"],
        }
        for r in report["results"]
    ]
    create_table_artifact(
        key="hr-quality-report",
        table=rows,
        description=(
            f"HR marts quality: {report['passed_count']}/{report['total']} checks passed"
        ),
    )


@flow(
    name="quality-hr-marts",
    description="Run HR marts data quality checks and publish Artifacts.",
    tags=DEFAULT_TAGS + ["quality"],
    on_failure=[on_flow_failure],
    log_prints=True,
)
def quality_hr_flow() -> None:
    """Run checks → publish artifact subflow → fail if blocking errors."""
    logger = get_run_logger()

    report = run_quality_checks()
    publish_artifacts_subflow(report)  # subflow call

    if report["blocking_failures"] > 0:
        raise RuntimeError(
            f"Quality gate failed: {report['blocking_failures']} blocking check(s). "
            "See the HR Quality Report artifact in the Prefect UI."
        )
    logger.info(
        "Quality OK: %d/%d checks passed, %d warning(s)",
        report["passed_count"],
        report["total"],
        report["warnings"],
    )


if __name__ == "__main__":
    quality_hr_flow()
