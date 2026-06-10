# prefect-bigquery

HR data platform built with **Prefect 3** — the Prefect-native counterpart to
[`airflow-bigquery`](../airflow-bigquery).

Same pipeline, different orchestrator:

```
CSV sources (EU / US / APAC)
  → ingest-hr-sources   (daily 06:00)   → raw_hr.employees
  → transform-hr-dbt    (daily 06:30)   → marts/* via dbt
  → quality-hr-marts    (daily 08:00)   → Prefect Artifacts
  → platform-maintenance (Sun 02:00)    → housekeeping
```

## Stack

| Tool | Version | Role |
|---|---|---|
| Prefect | 3.x | Orchestrator (Process Worker) |
| dbt-core + dbt-duckdb | 1.11+ | Transformations |
| DuckDB | 1.5+ | Local warehouse |
| BigQuery | — | Production warehouse (`HR_ENV=production`) |
| Python | 3.12 | Runtime |
| Docker Compose | v2 | Local cluster (Prefect Server + Worker) |

## Quick start

```bash
cp .env.example .env          # fill in values
docker compose build
docker compose up -d
# UI: http://localhost:4200

# First-time deployment registration
docker compose exec prefect-worker prefect deploy --all
```

## Local development (without Docker)

```bash
pip install -e ".[dev]"
pytest -m "not integration"   # fast unit tests
```

## Key differences vs airflow-bigquery

See [`docs/comparison/airflow-vs-prefect.md`](docs/comparison/airflow-vs-prefect.md)
and the ADRs in [`docs/adr/`](docs/adr/).
