# ADR 0002 — `subprocess.run` vs `DbtCoreOperation` (prefect-dbt)

- **Status**: Accepted
- **Date**: 2026-06-10
- **Deciders**: data-platform
- **Context**: `flows/transform_hr.py` — how to invoke dbt from Prefect

---

## Context

Prefect needs to run `dbt build` on the embedded dbt project at
`include/dbt/`. There are three plausible integration patterns:

1. **`subprocess.run(["dbt", "build", ...])`** — direct shell-out from a
   `@task`. Zero Prefect-specific dependencies.
2. **`DbtCoreOperation` from `prefect-dbt`** — Prefect's former dbt
   integration that wrapped the dbt CLI. **Removed in prefect-dbt 0.6**
   (the Prefect 3 generation).
3. **`@dbt_assets` from `prefect-dbt` (planned/experimental)** — parse the
   dbt manifest and create one Prefect task per dbt node. This is the
   closest equivalent of Cosmos `DbtDag`.

We must pick one for the production-ready transform flow.

For reference, the sister repo `airflow-bigquery` uses **Cosmos** (option 3
on the Airflow side), creating ~30 Airflow tasks for the dbt project — one
per model, seed, snapshot, and test.

---

## Decision

**Use `subprocess.run`** wrapped in a single Prefect `@task`.

```python
@task(retries=1, retry_delay_seconds=60, log_prints=True)
def dbt_build(project_dir: str, profiles_dir: str, target: str, duckdb_path: str) -> None:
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
```

---

## Consequences

### Positive

- **Zero extra runtime dependency** — no `prefect-dbt` in `pyproject.toml`.
  Reduces image size by ~10MB and eliminates API-stability risk.
- **Same invocation as the CLI** — `dbt build` with `--project-dir` and
  `--profiles-dir` is exactly how operators would run dbt manually. No
  hidden wrappers or framework-specific quirks.
- **Transparent env-var injection** — `{**os.environ, "DUCKDB_PATH": ...,
  "DBT_TARGET": ...}` is readable and predictable. The merging strategy is
  explicit.
- **Non-zero exit → exception** — `check=True` raises `subprocess.CalledProcessError`
  on dbt failure, which integrates with Prefect's task retry mechanism
  exactly like any other exception.
- **log_prints=True captures stdout/stderr** — Prefect captures the merged
  output in the task's run logs, visible in the UI.

### Negative

- **No per-model Prefect task** — one Prefect task covers the entire
  `dbt build`. A single failing model requires reading the task log, not
  clicking a red node in the UI.
- **Single retry policy** — `retries=1` retries the entire `dbt build`, not
  just the failed model. For the HR pipeline's ~10 models this is
  acceptable.
- **Output is buffered** — `subprocess.run` (without `Popen`) buffers the
  full dbt output. Very long builds (> 5 min, 50+ models) would produce no
  intermediate UI feedback. Not a concern for this project size.

### Mitigations

- The task logs include dbt's full output, which contains per-model timing
  and error messages — comparable to log streaming.
- For the HR pipeline (~10 models, ~15 tests), a single retry of the full
  build is acceptable.
- We can revisit and switch to `@dbt_assets` if the dbt project grows
  past ~50 models.

---

## Alternatives considered

### A. `DbtCoreOperation` from `prefect-dbt`

**Rejected** because `DbtCoreOperation` was **removed in prefect-dbt 0.6**
(the release that added Prefect 3 support). It no longer exists at
`prefect_dbt.cli.commands`. Using it would cause an `ImportError` at task
execution time.

Historical note: this class offered streaming output and Prefect-native
error handling, but it was replaced by the `@dbt_assets` pattern when
`prefect-dbt` was redesigned for Prefect 3. We cannot use it regardless
of its merits.

### B. `@dbt_assets` / per-model tasks (Prefect equivalent of Cosmos)

**Rejected** for now because:
- The `prefect-dbt` per-node API requires parsing `manifest.json` and
  defining tasks via decorators that were experimental at writing time.
- The HR pipeline has only ~10 models — the per-node UI overhead doesn't
  pay off until ~50+ models.
- We deliberately accept the simpler-task / less-granular-UI tradeoff
  to keep the orchestration story understandable.

If we needed per-model observability comparable to Cosmos, we would
upgrade to `@dbt_assets` or switch to the Airflow + Cosmos sister repo.

### C. Prefect's `ShellOperation` (from `prefect-shell`)

`prefect-shell` provides a `ShellOperation` that wraps subprocess with
some extras. **Rejected** because:
- It adds a dependency (`prefect-shell`) with no dbt-specific benefit.
- `subprocess.run` is already straightforward — an extra wrapper adds
  abstraction without value.
- `ShellOperation` uses `Popen` internally, which would give us streaming
  output, but at the cost of a non-trivial dependency.

---

## Tradeoff with Cosmos (sister repo)

The `airflow-bigquery` repo uses **Cosmos** (`DbtDag`), which parses
`manifest.json` and emits one Airflow task per dbt node. The contrast:

| Aspect | `prefect-bigquery` (`subprocess`) | `airflow-bigquery` (Cosmos `DbtDag`) |
|---|---|---|
| Tasks in UI | 1 | ~30 (1 per dbt node) |
| Retry granularity | Whole `dbt build` | Per dbt node |
| Setup complexity | 5 lines | `ProjectConfig` + `ProfileConfig` + `ExecutionConfig` |
| Log visibility | Buffered in one task log | Per-node task logs |
| Manifest parsing | Not required | Required at DAG parse time |
| Extra dependencies | None | `astronomer-cosmos` |
| Local debugging | Same as `dbt build` from CLI | Cosmos-specific quirks |

The Cosmos approach is **strictly more powerful** but **strictly more
complex**. For a learning repo whose goal is "understand Prefect", a single
clear task wins over a more sophisticated but harder-to-explain setup.

---

## References

- `prefect-dbt` changelog — confirms `DbtCoreOperation` removed in 0.6:
  https://docs.prefect.io/integrations/prefect-dbt
- `airflow-bigquery` ADR 0003 (Cosmos for dbt orchestration) — the
  contrasting decision
- `docs/comparison/airflow-vs-prefect.md` § 5 (dbt integration)
