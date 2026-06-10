"""Flow ``transform_hr`` — run dbt build via subprocess.

Prefect 3 features demonstrated:
* ``@task`` wrapping a dbt CLI invocation — any Python code becomes a Prefect task
* Explicit env-var injection: DUCKDB_PATH and DBT_TARGET are passed to the
  dbt subprocess to select the right warehouse and profile target

Airflow/Prefect architectural difference:
* Airflow (Cosmos): one Airflow task per dbt node → granular task-level UI,
  retry per model.
* Prefect (subprocess): one Prefect task runs the whole ``dbt build``
  → simpler setup, no extra API dependency, less UI granularity.
  See ``docs/adr/0002-prefect-dbt-vs-subprocess.md`` for the full tradeoff,
  including why ``DbtCoreOperation`` from prefect-dbt was not used.
"""

from __future__ import annotations

import os
import subprocess

from prefect import flow, task
from prefect.logging import get_run_logger

from flows.common import DEFAULT_TAGS, on_flow_failure
from hr_pipeline.config import Settings


@task(retries=1, retry_delay_seconds=60, log_prints=True)
def dbt_build(project_dir: str, profiles_dir: str, target: str, duckdb_path: str) -> None:
    """Run ``dbt build`` as a subprocess with explicit env-var injection."""
    subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir", project_dir,
            "--profiles-dir", profiles_dir,
        ],
        env={**os.environ, "DUCKDB_PATH": duckdb_path, "DBT_TARGET": target},
        check=True,
        text=True,
    )


@flow(
    name="transform-hr-dbt",
    description="Run dbt build on the embedded HR analytics project.",
    tags=DEFAULT_TAGS + ["transform", "layer:marts"],
    on_failure=[on_flow_failure],
    log_prints=True,
)
def transform_hr_flow() -> None:
    """Build all dbt models, seeds and snapshots."""
    logger = get_run_logger()
    settings = Settings.from_env()
    logger.info(
        "Running dbt build | target=%s | project=%s",
        settings.dbt_target,
        settings.dbt_project_dir,
    )
    dbt_build(
        project_dir=str(settings.dbt_project_dir),
        profiles_dir=str(settings.dbt_profiles_dir),
        target=settings.dbt_target,
        duckdb_path=str(settings.duckdb_path),
    )
    logger.info("dbt build complete")


if __name__ == "__main__":
    transform_hr_flow()
