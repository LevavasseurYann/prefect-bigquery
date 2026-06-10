# Airflow vs Prefect — Structural Comparison

This document compares the two implementations of the **same HR pipeline** —
`airflow-bigquery` and `prefect-bigquery` — focusing on the structural
differences between Apache Airflow 3 and Prefect 3.

The business logic in `src/hr_pipeline/` is **identical** between both repos.
Only the orchestration layer differs. Use this document to understand which
orchestrator fits which use case.

---

## 1. Scheduling model: cron DAG vs Deployment

**Airflow** — the schedule is part of the DAG definition. The DAG is
the schedulable unit. Change the cron, push code, restart the scheduler.

```python
# airflow-bigquery/dags/ingest_hr_sources.py
with DAG(
    dag_id="ingest_hr_sources",
    schedule="@daily",                 # schedule lives with the code
    default_args=DEFAULT_ARGS,
    start_date=DEFAULT_START_DATE,
    catchup=False,
    tags=["hr", "ingestion"],
) as dag:
    ...
```

**Prefect** — flows are pure Python functions. Schedules live in
**Deployments**, declared in `prefect.yaml`. The same flow can be deployed
multiple times with different schedules, parameters, or work pools.

```python
# prefect-bigquery/flows/ingest_hr.py — no schedule here
@flow(name="ingest-hr-sources", ...)
def ingest_hr_flow() -> dict:
    ...
```

```yaml
# prefect-bigquery/prefect.yaml — schedule is separate
deployments:
  - name: ingest-hr-daily
    entrypoint: flows/ingest_hr.py:ingest_hr_flow
    schedule:
      cron: "0 6 * * *"
      timezone: "UTC"
    work_pool: { name: hr-process-pool }
```

**Why it matters** — Prefect decouples code from runtime config.
You can register the same flow under two deployments (e.g. `ingest-hr-daily`
and `ingest-hr-backfill`) without duplicating any Python. With Airflow,
multiple schedules require copy-pasting DAG files or using `Dataset`/`Asset`
triggers.

---

## 2. Task definition: class Operator vs `@task` decorator

**Airflow** — tasks are subclasses of `BaseOperator` (or use `@task` from
TaskFlow, which generates a `PythonOperator` under the hood). Each operator
must implement `execute(context)`.

```python
# airflow-bigquery — custom DataQualityCheckOperator
class DataQualityCheckOperator(BaseOperator):
    def __init__(self, *, checks, settings_factory, **kwargs):
        super().__init__(**kwargs)
        self.checks = checks
        self.settings_factory = settings_factory

    def execute(self, context):
        settings = self.settings_factory()
        with get_warehouse(settings, read_only=True) as wh:
            report = run_suite(wh, build_suite(self.checks))
        return report.as_dict()
```

**Prefect** — tasks are plain Python functions with the `@task` decorator.
Retries, caching, timeouts are decorator arguments.

```python
# prefect-bigquery — no class, no inheritance
@task(retries=2, retry_delay_seconds=30, log_prints=True)
def extract_region(source_dict: dict, staging_dir: str) -> dict:
    sf = SourceFile(path=Path(source_dict["path"]), region=source_dict["region"])
    extract = extract_to_parquet(sf, Path(staging_dir))
    return extract.as_dict()
```

**Why it matters** — Prefect tasks are unit-testable as ordinary functions
(call the underlying `fn` attribute or just call them outside a flow context).
Airflow operators require a context dict and often an `XCom` backend to test.

---

## 3. Inter-task data: XCom vs return values

**Airflow** — task outputs are serialised through the metadata DB (XCom).
Large objects must use `xcom_backend` (S3/GCS) or be passed as references.
Default XCom size limit is ~48KB in SQLite, 1GB in Postgres.

```python
# Airflow TaskFlow style — TaskFlow hides the XCom mechanics
@task
def extract_one(source: dict, *, settings) -> dict:
    sf = SourceFile(path=Path(source["path"]), region=source["region"])
    return extract_to_parquet(sf, settings.staging_dir).as_dict()

@task
def load(extracts: list[dict], *, settings) -> dict:
    # `extracts` was XCom-pulled from upstream task instances
    ...
```

**Prefect** — task outputs are normal Python values returned from the
decorated function. No serialisation required between tasks in the same flow
run. Persistence to a remote backend (`Result` storage) is opt-in and only
activated when result persistence is configured.

```python
# Prefect — return values flow as regular Python objects
extracts = extract_region.map(source_dict=source_dicts, staging_dir=unmapped(str(d)))
result = load_raw([e.result() for e in extracts])
```

**Why it matters** — passing large DataFrames between tasks is friction-free
in Prefect, painful in Airflow. The tradeoff: Prefect's in-memory hand-off
means a worker crash loses intermediate state, whereas Airflow's XCom is
durable.

---

## 4. Dynamic parallelism: `expand()` vs `.map()`

**Airflow** — `expand()` creates N task instances from a list at runtime.
Each task instance gets its own row in the metadata DB. Use `partial()` to
fix arguments that should be the same across all instances.

```python
# airflow-bigquery/dags/ingest_hr_sources.py
extracts = extract_region.partial(
    settings=settings  # shared across all expanded instances
).expand(
    source=sources_payload  # one task instance per element
)
```

**Prefect** — `.map()` creates N task runs. `unmapped()` wraps arguments
that should be broadcast unchanged to every mapped run.

```python
# prefect-bigquery/flows/ingest_hr.py
extracts = extract_region.map(
    source_dict=source_dicts,
    staging_dir=unmapped(str(settings.staging_dir)),  # broadcast
)
```

**Why it matters** — semantically identical, but Prefect's mapping happens
in-process and doesn't require the scheduler to materialise N database rows
upfront. For thousands of small tasks, Prefect is faster to schedule.

---

## 5. dbt integration: Cosmos `DbtDag` vs `DbtCoreOperation`

**Airflow + Cosmos** — Cosmos parses the dbt project's `manifest.json` and
generates **one Airflow task per dbt node** (model, seed, snapshot, test).
This gives granular UI, per-model retry, and partial reruns.

```python
# airflow-bigquery/dags/transform_hr_dbt.py
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig

transform_hr_dbt = DbtDag(
    dag_id="transform_hr_dbt",
    schedule=[RAW_EMPLOYEES_ASSET],
    project_config=ProjectConfig(DBT_PROJECT_DIR),
    profile_config=ProfileConfig(...),
    execution_config=ExecutionConfig(dbt_executable_path="dbt"),
)
# Result: ~30 Airflow tasks in the UI, one per dbt node
```

**Prefect + prefect-dbt** — `DbtCoreOperation` runs `dbt build` as a
**single Prefect task** with streamed logs. No per-node task instances.

```python
# prefect-bigquery/flows/transform_hr.py
@task(retries=1, retry_delay_seconds=60)
def dbt_build(project_dir: str, profiles_dir: str, target: str, duckdb_path: str) -> None:
    from prefect_dbt.cli.commands import DbtCoreOperation
    DbtCoreOperation(
        commands=["dbt build"],
        project_dir=project_dir,
        profiles_dir=profiles_dir,
        stream_output=True,
        env={"DUCKDB_PATH": duckdb_path, "DBT_TARGET": target},
    ).run()
# Result: 1 Prefect task per flow run
```

**Why it matters** — Cosmos wins for production observability of large dbt
projects (find the failing model in 2 clicks). `DbtCoreOperation` wins for
simplicity and matches dbt's own UX. See
[`docs/adr/0002-prefect-dbt-vs-subprocess.md`](../adr/0002-prefect-dbt-vs-subprocess.md)
for the full tradeoff analysis.

---

## 6. Subflows: TaskGroup (UI grouping) vs real subflows

**Airflow** — `TaskGroup` groups tasks visually in the UI but is **purely a
display construct**. There is no separate state, no independent retry policy,
no reusable subgraph. To get reuse, you must use a `SubDagOperator`
(deprecated) or a `TriggerDagRunOperator` (a different DAG with its own run).

```python
# Airflow — TaskGroup is only for visual grouping
with TaskGroup("quality_checks") as quality:
    check_a >> check_b
```

**Prefect** — calling a `@flow` inside another `@flow` creates a real
**subflow run** with its own state, logs, retries, and UI page. Subflows are
first-class composable units.

```python
# prefect-bigquery/flows/quality_hr.py
@flow(name="publish-quality-artifacts")
def publish_artifacts_subflow(report: dict) -> None:
    create_table_artifact(key="hr-quality-report", table=[...])

@flow(name="quality-hr-marts")
def quality_hr_flow() -> None:
    report = run_quality_checks()
    publish_artifacts_subflow(report)  # real subflow run, own UI page
```

**Why it matters** — subflows enable true composition. The
`publish_artifacts_subflow` can be invoked independently (e.g., for a manual
republish) without code duplication. In Airflow, this would require a
separate DAG and dataset coordination.

---

## 7. Failure hooks: `on_failure_callback` dict vs `on_failure` list

**Airflow** — failure callbacks are passed via `DEFAULT_ARGS` (a dict
applied to every task). Adding multiple callbacks requires wrapping them.

```python
# airflow-bigquery/dags/common.py
def alert_on_failure(context: dict) -> None:
    log.error("DAG FAILURE | dag=%s | task=%s", ...)

DEFAULT_ARGS = {
    "owner": PROJECT_OWNER,
    "retries": 1,
    "on_failure_callback": alert_on_failure,  # applied to every task
}
```

**Prefect** — `on_failure` is a list passed to the `@flow` decorator. Each
hook receives `(flow, flow_run, state)` as keyword arguments. Multiple hooks
just go in the list — no wrapping.

```python
# prefect-bigquery/flows/common.py
def on_flow_failure(flow, flow_run, state) -> None:
    _alert_log.error("FLOW FAILURE | flow=%s | ...", flow.name)

@flow(on_failure=[on_flow_failure])
def ingest_hr_flow() -> dict:
    ...
```

**Why it matters** — Prefect's list-based hooks compose cleanly. Adding a
Slack hook next to the log hook is one line:
`on_failure=[log_failure, slack_alert]`.

---

## Summary table

| Concern | Airflow 3 | Prefect 3 | Winner for HR pipeline |
|---|---|---|---|
| Schedule location | In DAG code | In `prefect.yaml` Deployment | Prefect (decouples code/config) |
| Task definition | Operator class or `@task` | `@task` decorator on plain function | Prefect (simpler, testable) |
| Inter-task data | XCom (DB-backed) | Return values (in-memory) | Prefect (no serialisation) |
| Dynamic parallelism | `.expand()` + `.partial()` | `.map()` + `unmapped()` | Tie |
| dbt integration | Cosmos: 1 task per node | `DbtCoreOperation`: 1 task total | Airflow for large dbt projects, Prefect for simplicity |
| Subflows | TaskGroup (UI only) | Real subflows | Prefect |
| Failure hooks | Single callback in `DEFAULT_ARGS` | List in `@flow(on_failure=[...])` | Prefect |
| Asset-driven scheduling | `Asset` (native) | `prefect.events.Event` triggers | Airflow (more mature) |
| Backfills | First-class (`catchup=True`) | Manual deployment runs | Airflow |
| Local dev story | Docker Compose, 6 services | Server + worker, 2 services | Prefect |

---

## When to pick which

**Pick Airflow when**:
- You need **asset/dataset-driven scheduling** between many DAGs
- You want **per-model dbt task visibility** (Cosmos)
- You need **first-class backfills** with `catchup=True`
- Your team already runs Airflow at scale

**Pick Prefect when**:
- You want flows to feel like **regular Python** (decorator + functions)
- You need **real composability** (subflows, dynamic spawning at runtime)
- You want **lighter local dev** (2 containers vs 6)
- You prefer **deployments as config** rather than schedules-in-code

For this HR pipeline — a small DAG with 4 flows, a single dbt project, and
DuckDB-or-BigQuery duality — both are reasonable. The Prefect implementation
is **~30% less code** at the orchestration layer but loses Cosmos' per-model
dbt observability.
