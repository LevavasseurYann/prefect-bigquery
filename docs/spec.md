# Spec: prefect-bigquery

> Spec validée le 2026-06-10 — pipeline HR orchestré par Prefect 3, Prefect natif.
> Repo miroir de `airflow-bigquery` mais réécrit avec les idiomes Prefect.

---

## Objective

Construire un pipeline de données RH complet avec **Prefect 3** (self-hosted) en exploitant
ses idiomes natifs : flows, tasks, dynamic mapping, subflows, Blocks, Artifacts, Deployments.

**Use-case :** ingestion de fichiers CSV RH (EU/US/APAC) → landing DuckDB → transformations
dbt → checks qualité → housekeeping. Même logique métier qu'`airflow-bigquery`, architecture
Prefect native.

**Utilisateur :** Yann Levavasseur (Senior Data Engineer), montée en compétence Prefect pour
missions freelance GCP. Ce repo est à la fois un outil d'apprentissage et une vitrine.

**Succès :**
- Les 4 flows tournent end-to-end sur DuckDB en local
- Prefect UI (localhost:4200) affiche les runs, les Artifacts qualité, les Deployments
- `prefect-dbt` orchestre le projet dbt embarqué
- CI verte (lint + unit-tests + dbt-build)
- `docs/comparison/airflow-vs-prefect.md` documente ≥5 différences structurelles

---

## Tech Stack

| Outil | Version | Rôle |
|---|---|---|
| Python | 3.12 | Runtime |
| Prefect | 3.x (latest stable) | Orchestrateur |
| prefect-dbt | 0.6+ | Intégration dbt dans Prefect |
| dbt-core | 1.11+ | Transformations (embarqué dans `include/dbt/`) |
| dbt-duckdb | 1.10+ | Adapter dbt pour DuckDB |
| DuckDB | 1.5+ | Warehouse local (défaut) |
| Google BigQuery | — | Warehouse prod (`HR_ENV=production`) |
| Docker Compose | v2 | Prefect Server + Worker en local |
| pytest | 8+ | Tests unitaires + flow integration |
| ruff | 0.8+ | Lint + format |
| mypy | 1.11+ | Type-checking de `src/hr_pipeline/` |
| uv | latest | Package manager (lock file) |

---

## Commands

```bash
# --- Démarrage cluster local ---
cp .env.example .env        # une seule fois
docker compose up -d        # Prefect Server + Worker
# UI : http://localhost:4200

# --- Déployer les flows ---
prefect deploy --all        # enregistre tous les Deployments

# --- Run manuel (sans Deployment) ---
python flows/ingest_hr.py
python flows/transform_hr.py
python flows/quality_hr.py

# --- Tests (sans Docker) ---
pytest -m "not integration"   # rapide, hermétique
pytest -m integration         # nécessite Prefect server
pytest                        # tout

# --- Qualité code ---
ruff check src flows tests
ruff format src flows tests
mypy src

# --- Seed DuckDB local (CI + exploration) ---
python scripts/seed_local_warehouse.py

# --- dbt standalone ---
dbt build --project-dir include/dbt --profiles-dir include/dbt
```

---

## Project Structure

```
prefect-bigquery/
│
├── flows/                        # Prefect flows (équivalent de dags/)
│   ├── common.py                 # Settings, hooks, Block references partagés
│   ├── ingest_hr.py              # Flow 1 : extract CSV → Parquet → DuckDB (dynamic mapping)
│   ├── transform_hr.py           # Flow 2 : dbt build via prefect-dbt
│   ├── quality_hr.py             # Flow 3 : checks + Prefect Artifacts
│   └── maintenance.py            # Flow 4 : housekeeping DuckDB / logs
│
├── src/hr_pipeline/              # Logique métier (réécrite, @task-friendly)
│   ├── __init__.py
│   ├── config.py                 # Settings (pydantic) + Prefect Block accessors
│   ├── warehouse.py              # Abstraction DuckDB / BigQuery
│   ├── ingestion.py              # Extract / land (Parquet) / load — fonctions pures @task
│   ├── assets.py                 # Constantes de nommage (schemas, tables) — pas d'Airflow Assets
│   └── quality/
│       ├── __init__.py
│       ├── checks.py             # Fonctions de vérification retournant des résultats structurés
│       └── suite.py              # Suite HR complète, génère un Prefect Artifact
│
├── deployments/                  # Définitions Prefect Deployments (cron schedules)
│   └── prefect.yaml              # fichier de config Prefect Deployments (préféré à scripts séparés)
│
├── include/
│   ├── dbt/                      # Projet dbt embarqué (copie de airflow-bigquery/include/dbt/)
│   └── data/
│       ├── raw/                  # CSVs sources (employees_eu/us/apac.csv)
│       └── _staging/             # Landing Parquet (gitignored)
│
├── scripts/
│   └── seed_local_warehouse.py   # Seed DuckDB hors Prefect (CI + exploration)
│
├── tests/
│   ├── test_flows.py             # Tests flows via prefect_test_harness
│   ├── test_ingestion.py
│   ├── test_warehouse.py
│   └── test_quality.py
│
├── docs/
│   ├── ideas/prefect-bigquery.md # One-pager idea-refine
│   ├── spec.md                   # Ce fichier
│   ├── comparison/
│   │   └── airflow-vs-prefect.md # Diff structurel progressif
│   └── adr/                      # Architecture Decision Records Prefect
│
├── docker-compose.yml            # prefect-server + prefect-worker
├── Dockerfile.worker             # Image worker custom (python + hr_pipeline)
├── pyproject.toml
├── uv.lock
├── .env.example
├── .pre-commit-config.yaml
├── .github/workflows/ci.yml
└── CLAUDE.md
```

---

## Code Style

**Règle fondamentale :** logique métier dans `src/hr_pipeline/`, **jamais** dans `flows/`.
Les flows orchestrent, les tasks exécutent, le code métier réside dans `src/`.

```python
# flows/ingest_hr.py — exemple de style cible

from prefect import flow, task, unmapped
from prefect.logging import get_run_logger

from hr_pipeline.config import Settings
from hr_pipeline.ingestion import extract_csv, land_parquet, load_to_warehouse


@task(retries=2, retry_delay_seconds=10, log_prints=True)
def ingest_source(region: str, settings: Settings) -> int:
    """Extract, land et charge une source régionale. Retourne le nombre de lignes."""
    df = extract_csv(region, settings)
    path = land_parquet(df, region, settings)
    return load_to_warehouse(path, region, settings)


@flow(name="ingest-hr-sources", log_prints=True)
def ingest_hr_flow() -> None:
    settings = Settings.from_env()
    counts = ingest_source.map(
        region=["eu", "us", "apac"],
        settings=unmapped(settings),
    )
    total = sum(c.result() for c in counts)
    logger = get_run_logger()
    logger.info("Ingested %d rows total", total)
```

**Conventions :**
- `@flow` : `name` en kebab-case, `log_prints=True` par défaut
- `@task` : toujours typer les paramètres et le retour, `retries` si I/O externe
- Blocks pour toute config/secret : jamais `os.getenv()` direct dans les flows
- `unmapped()` pour passer un paramètre partagé à `.map()`
- Tests flows avec `prefect_test_harness` (pas de server requis)
- Ligne max : 100 caractères (ruff)
- Langue : code + docstrings en anglais

---

## Testing Strategy

```python
# Exemple test flow avec prefect_test_harness
from prefect.testing.utilities import prefect_test_harness

def test_ingest_hr_flow(tmp_path, monkeypatch):
    monkeypatch.setenv("HR_ENV", "local")
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "test.duckdb"))
    monkeypatch.setenv("HR_RAW_DATA_DIR", "include/data/raw")

    with prefect_test_harness():
        from flows.ingest_hr import ingest_hr_flow
        state = ingest_hr_flow(return_state=True)
        assert state.is_completed()
```

| Marqueur pytest | Scope | Prérequis |
|---|---|---|
| _(aucun)_ | Tests purs (fonctions `src/`) | Rien |
| `integration` | Flows complets (prefect_test_harness) | DuckDB local |
| `dbt` | dbt build sur DuckDB | dbt-duckdb installé |

Couverture cible : ≥80% sur `src/hr_pipeline/`.

---

## Boundaries

**Always :**
- `uv sync --extra dev` avant de travailler
- `pytest -m "not integration"` doit passer avant tout commit
- `ruff check` + `ruff format` avant commit (pre-commit hook)
- Utiliser `Settings.from_env()` (jamais `os.getenv()` direct dans les flows)
- Tout `@task` avec I/O externe a `retries >= 1`

**Ask first :**
- Modifier le schéma dbt (impacts sur les tests dbt et les quality checks)
- Ajouter une dépendance lourde (vérifier compatibilité avec Prefect 3)
- Activer Prefect Cloud (vs Server self-hosted)
- Implémenter les Automations event-driven (hors scope MVP)
- Toucher `docker-compose.yml` ou `Dockerfile.worker`

**Never :**
- Committer `.env` ou tout fichier contenant des credentials
- `os.getenv()` direct dans `flows/` — passer par `Settings` ou Blocks
- Modifier `include/dbt/` sans mettre à jour les tests dbt
- Skiper les pre-commit hooks (`--no-verify`)

---

## Prefect Concepts Couverts

| Concept | Où | Priorité |
|---|---|---|
| `@flow` + `@task` | Tous les flows | MVP |
| Dynamic mapping (`.map()` + `unmapped()`) | `ingest_hr.py` | MVP |
| Subflows | `quality_hr.py` appelle un sub-flow de checks | MVP |
| Prefect Blocks (config/secrets) | `config.py` + `common.py` | MVP |
| Prefect Artifacts (markdown, table) | `quality_hr.py` | MVP |
| State hooks (`on_failure`, `on_completion`) | `common.py` | MVP |
| prefect-dbt `DbtCoreOperation` | `transform_hr.py` | MVP |
| Deployments (cron schedules) | `prefect.yaml` | MVP |
| Retries + retry_delay_seconds | Toutes les tasks I/O | MVP |
| Result persistence | Quality checks | MVP |
| Automations (event-driven) | — | Post-MVP |

---

## Mapping Airflow → Prefect (référence impl.)

| Concept Airflow | Équivalent Prefect | Différence clé |
|---|---|---|
| `with DAG(...)` | `@flow` | Flow = fonction Python ordinaire |
| `BaseOperator` / `@task` | `@task` | Pas de classe à étendre |
| `Asset-driven schedule` | Deployment cron + Automation | Moins natif, plus verbeux |
| Cosmos `DbtDag` | `DbtCoreOperation` | Moins de granularité UI (pas de nœud par modèle) |
| `CeleryExecutor` | Prefect Worker (Process/Docker) | Infiniment plus simple |
| Connections / Variables | Blocks | Pattern unifié config + secrets |
| XCom | Return values natifs | Transparent, pas de sérialisation |
| `on_failure_callback` | State hooks | Même concept, syntaxe différente |
| `DEFAULT_ARGS` | Paramètres de flow | Pas de wrapper global |
| `DataQualityCheckOperator` | `@task` + Artifact | Artifact = reporting visuel natif |

---

## Success Criteria

- [ ] `docker compose up` démarre Prefect Server + Worker, UI accessible à localhost:4200
- [ ] `ingest_hr_flow()` s'exécute end-to-end sur DuckDB, 3 régions via dynamic mapping
- [ ] `transform_hr_flow()` orchestre `dbt build` via `DbtCoreOperation` avec succès
- [ ] `quality_hr_flow()` génère un Artifact markdown visible dans l'UI Prefect
- [ ] `maintenance_flow()` tourne sans erreur
- [ ] `pytest -m "not integration"` passe (≥80% coverage `src/`)
- [ ] CI GitHub Actions : lint + unit-tests + dbt-build tous verts
- [ ] `docs/comparison/airflow-vs-prefect.md` couvre ≥5 différences avec exemples de code

## Open Questions

- `prefect-dbt` + DuckDB : `DbtCoreOperation` ou `DbtCoreOperationModel` ? À valider lors
  du premier sprint (l'API a changé entre prefect-dbt 0.5 et 0.6).
- Prefect Blocks pour DuckDB path : `Variable` (string simple) ou `LocalFileSystem` Block ?
  `Variable` est plus simple pour un chemin local.
- ~~Worker type dans Docker~~ — **décidé : Docker worker** (isolation réelle, chaque flow run
  s'exécute dans son propre container). Équivalent du CeleryExecutor Airflow. `docker-compose.yml`
  inclut : `prefect-server` (API + UI + scheduler intégré) + `prefect-worker` (Docker worker).
