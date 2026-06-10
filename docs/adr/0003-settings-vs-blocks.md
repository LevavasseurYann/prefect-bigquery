# ADR 0003 — `Settings.from_env()` vs Prefect Blocks for configuration

- **Status**: Accepted
- **Date**: 2026-06-10
- **Deciders**: data-platform
- **Context**: Configuration access pattern across `src/hr_pipeline/` and `flows/`

---

## Context

Prefect 3 offers a first-class configuration primitive: **Blocks**. Blocks
are typed config objects (`Secret`, `Variable`, `JSON`, `String`, custom)
stored in the Prefect server's database and editable from the UI.

```python
from prefect.blocks.system import Secret
api_key = Secret.load("openai-key").get()  # fetched from Prefect server
```

This is the Prefect-native config story — values live in the server, agents
fetch them at flow runtime, and ops teams can edit them from the UI without
redeploying code.

The sister repo `airflow-bigquery` uses a different pattern: a plain
`Settings` dataclass populated from environment variables via
`Settings.from_env()`. The dataclass lives in `src/hr_pipeline/config.py`
and has **zero orchestrator-specific imports**.

We must pick one configuration access pattern and apply it consistently
across `src/hr_pipeline/` and `flows/`.

---

## Decision

**Use `Settings.from_env()` everywhere** — the same pattern as
`airflow-bigquery`.

The `src/hr_pipeline/` package must contain **zero Prefect imports**. Any
task or flow that needs configuration calls `Settings.from_env()` at the
top of the function.

```python
# flows/ingest_hr.py
from hr_pipeline.config import Settings

@task
def load_raw(extract_dicts: list[dict]) -> dict:
    settings = Settings.from_env()       # ← env var lookup, no Prefect
    with get_warehouse(settings) as wh:
        ...
```

Environment variables are provided by `docker-compose.yml` and the GitHub
Actions CI workflows. Secrets (e.g., a GCP service account JSON) are mounted
as files, not passed as env vars.

---

## Consequences

### Positive

- **`src/hr_pipeline/` stays orchestrator-agnostic** — the same code is
  imported unchanged by Airflow DAGs (sister repo) and Prefect flows
  (this repo). Swapping orchestrators doesn't require rewriting the
  business logic.
- **Testable without a Prefect server** — unit tests just set env vars
  with `monkeypatch.setenv()` and call functions directly. No
  `prefect_test_harness`, no DB, no Block registration boilerplate.
- **CI simplicity** — the CI workflow injects env vars into the job;
  no need to spin up a Prefect server or pre-register Blocks.
- **Same mental model as Airflow** — engineers fluent in
  `airflow-bigquery` understand `prefect-bigquery` immediately.
- **No vendor lock-in** — if we migrate off Prefect, only `flows/` changes.

### Negative

- **No UI-editable config** — changing `DBT_TARGET` from `dev` to `prod`
  requires restarting the worker container. With Blocks, you click a button.
- **Secrets management is manual** — there's no built-in Block-style
  encryption. Production secrets must come from an external secret manager
  (GCP Secret Manager, Vault) and be injected as env vars by the deployment
  platform.
- **Loses one of Prefect's selling points** — Blocks are a nice DX feature
  we're consciously declining to use.

### Mitigations

- **Restart cost is low** — `docker compose restart prefect-worker` is
  ~10 seconds. Config changes are rare.
- **Production secrets** — when the pipeline ships to production, mount
  secrets via GCP Secret Manager → Kubernetes Secrets → env vars. The
  `Settings.from_env()` code path doesn't change.
- **If Blocks become valuable later** — we can add a thin
  `Settings.from_blocks()` classmethod in `flows/` (not `src/`) without
  touching the business logic.

---

## Alternatives considered

### A. Prefect Blocks everywhere

```python
# flows/ingest_hr.py — hypothetical
from prefect.blocks.system import JSON

@task
def load_raw(...) -> dict:
    config = JSON.load("hr-pipeline-config").value
    settings = Settings(**config)
    ...
```

**Rejected** because:
- Forces a Prefect dependency into `src/hr_pipeline/` (Settings dataclass
  would need Block-aware construction).
- Tests would need either a Prefect test harness or mocking of `JSON.load`.
- Diverges from `airflow-bigquery`, defeating the goal of comparing
  orchestrators while holding the business logic constant.

### B. Hybrid — `Settings.from_env()` in `src/`, Blocks in `flows/`

A flow would call `Settings.from_blocks()` to pull from Prefect Blocks,
then pass the dataclass into `src/hr_pipeline/` functions.

**Rejected** because:
- Doubles the config code paths (env vars in tests, Blocks in flows) —
  inconsistency breeds bugs.
- The extra ceremony (define a Block schema, register it via
  `prefect block register`) outweighs the benefit for this learning repo.
- If we *did* want to enable UI-editable config later, we can add this
  later without disrupting the current setup.

### C. Pydantic `BaseSettings` (pydantic-settings)

A more powerful env-var loader with validation, .env file support, nested
config. **Rejected** because:
- Overkill for ~10 env vars.
- Adds a dependency and changes the parity story with `airflow-bigquery`.
- The current `Settings` dataclass is ~30 lines and does the job.

---

## When to revisit this decision

Switch to Prefect Blocks if **any** of these become true:

1. Ops teams need to change config (e.g., enable/disable a check)
   without an engineer's involvement.
2. Secrets rotation becomes frequent enough that env-var redeploy friction
   is a real cost.
3. The repo grows multiple flows that need **different** config that varies
   per deployment (currently all flows share the same `Settings`).

Until then, env-var-based config wins on simplicity and orchestrator
agnosticism.

---

## References

- `airflow-bigquery` ADR 0007 (DAG parse-time vs run-time config) — the
  parallel decision on the Airflow side
- Prefect Blocks documentation:
  https://docs.prefect.io/v3/develop/blocks
- `src/hr_pipeline/config.py` — the actual `Settings` implementation
