"""Flow ``maintenance`` — weekly housekeeping.

Tasks:
1. Remove Parquet files from the staging zone (ephemeral landing area).
2. Log current warehouse table sizes for observability.
"""
from __future__ import annotations

from prefect import flow, task
from prefect.logging import get_run_logger

from flows.common import DEFAULT_TAGS, on_flow_failure
from hr_pipeline.config import Settings
from hr_pipeline.warehouse import get_warehouse


@task(log_prints=True)
def clean_staging_dir() -> int:
    """Remove all Parquet files from the staging zone. Returns count deleted."""
    settings = Settings.from_env()
    staging = settings.staging_dir
    if not staging.exists():
        return 0
    deleted = 0
    for f in staging.glob("*.parquet"):
        try:
            f.unlink()
            deleted += 1
        except OSError:
            pass
    return deleted


@task(log_prints=True)
def log_warehouse_state() -> dict:
    """Query key table sizes and return a summary for observability."""
    settings = Settings.from_env()
    state: dict[str, int] = {}
    tables = [
        (settings.raw_schema, "employees"),
        (settings.marts_schema, "fct_employees_active"),
        (settings.marts_schema, "dim_departments"),
    ]
    with get_warehouse(settings, read_only=True) as wh:
        for schema, table in tables:
            state[f"{schema}.{table}"] = (
                wh.row_count(schema, table) if wh.table_exists(schema, table) else -1
            )
    return state


@flow(
    name="platform-maintenance",
    description="Weekly housekeeping: clean staging zone, log warehouse state.",
    tags=DEFAULT_TAGS + ["maintenance"],
    on_failure=[on_flow_failure],
    log_prints=True,
)
def maintenance_flow() -> None:
    """Run housekeeping tasks in sequence."""
    logger = get_run_logger()

    deleted = clean_staging_dir()
    logger.info("Cleaned %d staging file(s)", deleted)

    state = log_warehouse_state()
    for table, rows in state.items():
        logger.info("  %s: %s", table, f"{rows} rows" if rows >= 0 else "table missing")


if __name__ == "__main__":
    maintenance_flow()
