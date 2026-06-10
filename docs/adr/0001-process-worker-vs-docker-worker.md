# ADR 0001 — Process worker vs Docker worker for local dev

- **Status**: Accepted
- **Date**: 2026-06-10
- **Deciders**: data-platform
- **Context**: `prefect-bigquery` local development setup

---

## Context

Prefect 3 supports multiple **worker types**, each backed by a different
execution environment:

| Worker type | Execution unit | When to use |
|---|---|---|
| **Process** | Flow run executes as a subprocess of the worker | Local dev, simple deployments |
| **Docker** | Flow run executes in a fresh container per run | Strong isolation, production |
| **Kubernetes** | Flow run executes as a K8s Job | Cloud-native production |
| **ECS / Cloud Run** | Flow run executes as a managed task | Serverless production |

The choice affects:
1. **Isolation** — process workers share Python env with the worker;
   Docker workers get a fresh container per flow run
2. **Operational complexity** — process workers need only one container,
   Docker workers need Docker-in-Docker or socket mounting
3. **Pedagogy** — this repo exists to learn Prefect, not to learn DinD
4. **Production parity** — Docker workers more closely mirror Kubernetes
   workers (a real prod target)

We need to choose **one** worker type for the local `docker-compose.yml` of
this learning repo.

---

## Decision

**Use the Process worker** for `prefect-bigquery` local development.

The `docker-compose.yml` runs a `prefect-worker` container whose only job is
to maintain a long-lived `prefect worker start --pool hr-process-pool`
process. Each flow run becomes a subprocess of that worker.

The architectural analogy is **Airflow's CeleryExecutor**: long-lived workers
that receive tasks and execute them in-process (or in forked workers).

---

## Consequences

### Positive

- **Single container to manage** — no Docker socket mount, no DinD, no
  network plumbing for child containers
- **Faster flow runs** — no per-run container startup (saves ~5s per flow)
- **Simpler debugging** — `docker compose exec prefect-worker bash` gives a
  shell into the exact environment the flow runs in
- **Matches the pedagogical goal** — the focus is "learn Prefect", not
  "learn Docker-in-Docker"
- **Lower memory footprint** — one Python process vs N short-lived containers

### Negative

- **No per-run isolation** — a flow run that corrupts process state (e.g.,
  monkey-patches a module) affects subsequent runs on the same worker
- **No per-run dependency variation** — every flow runs with the same Python
  environment frozen into the worker image
- **Not a production pattern** — most production Prefect deployments use
  Kubernetes or Docker workers for isolation

### Mitigations

- For local dev, the lack of isolation is acceptable — restart the worker
  if state gets weird
- For production, document the upgrade path (below)

---

## Production upgrade path

When this pipeline graduates to production, swap the worker type:

```bash
# 1. Create a Docker work pool (or use Kubernetes/ECS/etc.)
prefect work-pool create hr-docker-pool --type docker

# 2. Update prefect.yaml deployments to reference the new pool
# definitions:
#   work_pool: &default_pool
#     name: hr-docker-pool        # was: hr-process-pool
#     job_variables:
#       image: prefect-bigquery-worker:latest
#       env:
#         HR_ENV: production

# 3. Start a Docker worker (on a host with Docker socket access)
prefect worker start --pool hr-docker-pool
```

No flow code changes are required — only the deployment configuration.

---

## Alternatives considered

### A. Docker worker

Each flow run executes in a fresh container. **Rejected** for local dev
because it requires:
- Mounting `/var/run/docker.sock` into the worker container (security
  implications, OS-specific paths)
- A registry-accessible image for the flow runtime
- Network configuration so child containers can reach `prefect-server`

The added complexity has no learning benefit for understanding Prefect's
flow/task/deployment model.

### B. No worker — run flows manually from the host

We could skip Docker entirely and run `python flows/ingest_hr.py` from the
host. **Rejected** because:
- Demonstrating the worker → server architecture is part of the learning
  goal
- The CLI `prefect deploy --all` requires a worker to actually execute runs

### C. Kubernetes worker

Real production pattern. **Rejected** for local dev because requiring a
local Kubernetes cluster (kind/minikube) is a massive friction tax for a
learning repo.

---

## References

- Prefect 3 worker types:
  https://docs.prefect.io/v3/deploy/infrastructure-concepts/workers
- `airflow-bigquery` ADR 0005 (Celery Executor) — the equivalent decision
  on the Airflow side
