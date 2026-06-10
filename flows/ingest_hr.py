"""Flow ``ingest_hr`` — land regional HR extracts into raw_hr.employees.

Prefect 3 features demonstrated:
* ``@task`` with retries for I/O-bound operations
* Dynamic mapping — ``.map()`` + ``unmapped()`` runs one extract task per region
  in parallel (Prefect equivalent of Airflow's ``.expand()``)
* Return values flow naturally between tasks — no XCom serialisation needed

Pipeline shape::

    discover → [extract_region × 3 (parallel)] → load_raw
"""
from __future__ import annotations

from pathlib import Path

from prefect import flow, task, unmapped
from prefect.logging import get_run_logger

from flows.common import DEFAULT_TAGS, on_flow_failure
from hr_pipeline.config import Settings
from hr_pipeline.ingestion import (
    RegionExtract,
    SourceFile,
    discover_source_files,
    extract_to_parquet,
    load_raw_employees,
)
from hr_pipeline.warehouse import get_warehouse


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def extract_region(source_dict: dict, staging_dir: str) -> dict:
    """Validate and land one region CSV as Parquet."""
    sf = SourceFile(path=Path(source_dict["path"]), region=source_dict["region"])
    extract = extract_to_parquet(sf, Path(staging_dir))
    return extract.as_dict()


@task(log_prints=True)
def load_raw(extract_dicts: list[dict]) -> dict:
    """Consolidate every landed Parquet into raw_hr.employees."""
    settings = Settings.from_env()
    extracts = [RegionExtract.from_dict(e) for e in extract_dicts]
    with get_warehouse(settings) as wh:
        result = load_raw_employees(wh, settings.raw_schema, extracts)
    return result.as_dict()


@flow(
    name="ingest-hr-sources",
    description="Extract regional HR CSV extracts and load raw_hr.employees.",
    tags=DEFAULT_TAGS + ["ingestion", "layer:raw"],
    on_failure=[on_flow_failure],
    log_prints=True,
)
def ingest_hr_flow() -> dict:
    """Ingest HR sources: discover → parallel extract → consolidate."""
    logger = get_run_logger()
    settings = Settings.from_env()

    source_files = discover_source_files(settings.raw_data_dir)
    source_dicts = [{"path": str(sf.path), "region": sf.region} for sf in source_files]
    logger.info("Discovered %d source file(s)", len(source_dicts))

    # One task run per region, all parallel.
    # unmapped() broadcasts staging_dir to every mapped run unchanged.
    extracts = extract_region.map(
        source_dict=source_dicts,
        staging_dir=unmapped(str(settings.staging_dir)),
    )

    result = load_raw(extracts)
    logger.info("Ingestion complete: %s", result)
    return result


if __name__ == "__main__":
    ingest_hr_flow()
