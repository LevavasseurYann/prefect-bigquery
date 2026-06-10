# prefect-bigquery — Contexte agent

> Fichier lu automatiquement par Claude Code.

---

## Stack et versions

| Outil | Version | Rôle |
|---|---|---|
| Apache Prefect | 3.x | Orchestrateur (Process Worker) |
| prefect-dbt | 0.6+ | Intégration dbt dans Prefect |
| dbt-core | 1.11+ | Transformations embarquées dans `include/dbt/` |
| DuckDB | 1.5+ | Warehouse local (défaut, sans cloud) |
| Google BigQuery | — | Warehouse production (`HR_ENV=production`) |
| Python | 3.12 | Runtime |
| Docker Compose | v2 | Runtime local (Prefect Server + Worker) |
| pytest | 8+ | Tests unitaires + flow integration |
| ruff | 0.8+ | Lint + format |
| mypy | 1.11+ | Type-checking du package `hr_pipeline` |

---

## Architecture en 30 secondes

```
CSV sources (EU/US/APAC)
  → ingest_hr (Flow 1, daily)          → raw_hr.employees
  → transform_hr (Flow 2, daily +30m)  → marts/* via prefect-dbt
  → quality_hr (Flow 3, daily +2h)     → Prefect Artifacts (quality report)
  → maintenance (Flow 4, weekly)       → housekeeping
```

**Règle fondamentale :** logique métier dans `src/hr_pipeline/`, **jamais** dans `flows/`.
Les flows orchestrent — ils n'implémentent pas.
**Corollaire :** `src/hr_pipeline/` ne doit avoir aucune dépendance Prefect — testable sans serveur.

---

## Structure critique

```
flows/
  common.py          # on_flow_failure hook, DEFAULT_TAGS, FLOW_OWNER
  ingest_hr.py       # Flow 1 — dynamic mapping EU/US/APAC
  transform_hr.py    # Flow 2 — prefect-dbt DbtCoreOperation
  quality_hr.py      # Flow 3 — subflows + Prefect Artifacts
  maintenance.py     # Flow 4 — housekeeping

src/hr_pipeline/
  config.py          # Settings.from_env() — même pattern qu'airflow-bigquery
  warehouse.py       # abstraction DuckDB / BigQuery
  ingestion.py       # extract → land (Parquet) → load
  assets.py          # constantes de nommage (schemas, tables)
  quality/
    checks.py        # QualityCheck, CheckResult, run_check, run_suite
    suite.py         # suite HR complète (build_marts_quality_suite)

include/
  dbt/               # projet dbt embarqué (copie de airflow-bigquery)
  data/
    raw/             # CSV sources
    _staging/        # Parquet landing (gitignored)

scripts/
  seed_local_warehouse.py  # seed DuckDB sans Prefect (CI + exploration)

prefect.yaml         # Deployments (4 flows avec cron schedules)
docker-compose.yml   # Prefect Server + Worker
Dockerfile.worker    # image worker custom
```

---

## Commandes

```bash
# Démarrage cluster local
cp .env.example .env   # une seule fois
docker compose up -d
# UI : http://localhost:4200

# Créer le work pool (une seule fois)
prefect work-pool create hr-process-pool --type process

# Déployer les flows
prefect deploy --all

# Tests (sans Docker)
pytest -m "not integration"   # rapide, hermétique
pytest -m integration         # nécessite prefect_test_harness
pytest                        # tout

# Seed DuckDB local
python scripts/seed_local_warehouse.py

# dbt standalone
dbt build --project-dir include/dbt --profiles-dir include/dbt
```

---

## Conventions de code

1. **Flows = orchestration uniquement** — pas de logique SQL/pandas dans `flows/`
2. **src/ sans Prefect** — aucun import `prefect` dans `src/hr_pipeline/`
3. **Settings** : `Settings.from_env()` dans chaque tâche, jamais en global
4. **@task avec I/O** : toujours `retries >= 1`
5. **Dynamic mapping** : `.map()` + `unmapped()` pour les collections parallèles
6. **Type hints** obligatoires dans `src/hr_pipeline/`
7. **Langue** : code et docstrings en anglais

---

## Limites à respecter

- **Ne jamais committer `.env`**
- **DuckDB par défaut** — éviter BigQuery/GCP sans nécessité (coûts)
- **Pas d'import Prefect dans `src/`** — c'est la frontière fondamentale
- **Tests doivent passer** avant tout commit — `pytest -m "not integration"` au minimum

---

## Contexte à charger selon la tâche

| Tâche | Lire en priorité |
|---|---|
| Modifier un flow | `flows/common.py` + le flow concerné |
| Intégration dbt | `docs/adr/0002-prefect-dbt-vs-subprocess.md` + `flows/transform_hr.py` |
| Ajouter un quality check | `src/hr_pipeline/quality/checks.py` + `suite.py` + `flows/quality_hr.py` |
| Modifier la config | `docs/adr/0003-settings-vs-blocks.md` + `src/hr_pipeline/config.py` |
| Worker / infra | `docs/adr/0001-process-worker-vs-docker-worker.md` + `docker-compose.yml` |
| Écrire des tests | `tests/conftest.py` + test existant similaire |
