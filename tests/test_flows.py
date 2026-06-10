"""Integration tests for Prefect flows using prefect_test_harness.

These tests use Prefect's in-process test harness — no running server required.
They prove the flow orchestration logic (task wiring, dynamic mapping, subflows)
works correctly end-to-end on DuckDB.

Run with:  pytest -m integration
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pandas as pd
import pytest

from hr_pipeline.config import Environment, Settings
from hr_pipeline.warehouse import DuckDBWarehouse


@pytest.fixture
def flow_settings(tmp_path) -> Settings:
    """Settings pointing at tmp_path, suitable for flow tests."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    return Settings(
        environment=Environment.LOCAL,
        duckdb_path=tmp_path / "warehouse.duckdb",
        raw_data_dir=raw_dir,
        dbt_project_dir=tmp_path / "dbt",
        dbt_profiles_dir=tmp_path / "dbt",
        gcp_project=None,
        bq_location="EU",
    )


def _write_csv(path: Path, rows: list[str]) -> None:
    header = "employee_id,email,hire_date,updated_at,is_active,department,salary"
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def _seed_marts(warehouse: DuckDBWarehouse) -> None:
    """Seed minimal marts so quality checks have something to query."""
    fct = pd.DataFrame(
        {
            "employee_id": ["E1", "E2"],
            "employee_sk": ["s1", "s2"],
            "email": ["a@x.com", "b@x.com"],
            "hire_date": pd.to_datetime(["2020-01-01", "2021-06-15"]),
            "department": ["engineering", "sales"],
            "salary": [90000.0, 70000.0],
            "salary_vs_target": ["below_target", "below_target"],
            "years_of_service": [5, 4],
            "dbt_loaded_at": [pd.Timestamp.now()] * 2,
        }
    )
    warehouse.load_dataframe("marts", "fct_employees_active", fct)
    dim = pd.DataFrame({"department_sk": ["d1", "d2"], "department": ["engineering", "sales"]})
    warehouse.load_dataframe("marts", "dim_departments", dim)
    headcount = pd.DataFrame(
        {"hired_month": [dt.date(2020, 1, 1)], "department": ["engineering"], "headcount": [1]}
    )
    warehouse.load_dataframe("marts", "fct_employee_headcount_monthly", headcount)


@pytest.mark.integration
def test_ingest_hr_flow_end_to_end(flow_settings, monkeypatch, tmp_path):
    """ingest_hr_flow ingests 3 CSV regions and loads raw_hr.employees."""
    from prefect.testing.utilities import prefect_test_harness

    # Write 3 source CSV files
    for region, eid in [("eu", "E1"), ("us", "E2"), ("apac", "E3")]:
        _write_csv(
            flow_settings.raw_data_dir / f"employees_{region}.csv",
            [f"{eid},{eid.lower()}@x.com,2020-01-01,2026-01-01 10:00:00,true,engineering,80000"],
        )

    monkeypatch.setenv("HR_ENV", "local")
    monkeypatch.setenv("DUCKDB_PATH", str(flow_settings.duckdb_path))
    monkeypatch.setenv("HR_RAW_DATA_DIR", str(flow_settings.raw_data_dir))

    with prefect_test_harness():
        from flows.ingest_hr import ingest_hr_flow

        result = ingest_hr_flow()

    assert result["rows_loaded"] == 3
    assert sorted(result["regions"]) == ["apac", "eu", "us"]

    with DuckDBWarehouse(flow_settings.duckdb_path) as wh:
        assert wh.row_count("raw_hr", "employees") == 3


@pytest.mark.integration
def test_quality_hr_flow_passes_on_clean_marts(flow_settings, monkeypatch):
    """quality_hr_flow completes when all quality checks pass."""
    from prefect.testing.utilities import prefect_test_harness

    with DuckDBWarehouse(flow_settings.duckdb_path) as wh:
        _seed_marts(wh)

    monkeypatch.setenv("HR_ENV", "local")
    monkeypatch.setenv("DUCKDB_PATH", str(flow_settings.duckdb_path))

    with prefect_test_harness():
        from flows.quality_hr import quality_hr_flow

        quality_hr_flow()  # must not raise


@pytest.mark.integration
def test_quality_hr_flow_raises_on_blocking_failure(flow_settings, monkeypatch):
    """quality_hr_flow raises RuntimeError when an ERROR-severity check fails."""
    from prefect.testing.utilities import prefect_test_harness

    with DuckDBWarehouse(flow_settings.duckdb_path) as wh:
        _seed_marts(wh)
        # Corrupt the data: negative salary triggers blocking failure
        wh._conn.execute("UPDATE marts.fct_employees_active SET salary = -1 WHERE employee_id = 'E1'")

    monkeypatch.setenv("HR_ENV", "local")
    monkeypatch.setenv("DUCKDB_PATH", str(flow_settings.duckdb_path))

    with prefect_test_harness():
        from flows.quality_hr import quality_hr_flow

        with pytest.raises(RuntimeError, match="Quality gate failed"):
            quality_hr_flow()


@pytest.mark.integration
def test_maintenance_flow_cleans_staging(flow_settings, monkeypatch, tmp_path):
    """maintenance_flow removes Parquet files from the staging directory."""
    from prefect.testing.utilities import prefect_test_harness

    staging = flow_settings.staging_dir
    staging.mkdir(parents=True)
    (staging / "employees_eu.parquet").write_bytes(b"fake")
    (staging / "employees_us.parquet").write_bytes(b"fake")

    monkeypatch.setenv("HR_ENV", "local")
    monkeypatch.setenv("DUCKDB_PATH", str(flow_settings.duckdb_path))
    monkeypatch.setenv("HR_RAW_DATA_DIR", str(flow_settings.raw_data_dir))

    with prefect_test_harness():
        from flows.maintenance import maintenance_flow

        maintenance_flow()

    assert list(staging.glob("*.parquet")) == []
