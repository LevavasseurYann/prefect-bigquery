# Implementation Plan: prefect-bigquery

> Généré le 2026-06-10 via /agent-skills:planning-and-task-breakdown
> Basé sur `docs/spec.md` — lire la spec avant d'attaquer une phase.

---

## Overview

Pipeline HR complet orchestré par Prefect 3 natif : 4 flows (ingest → transform → quality →
maintenance), prefect-dbt, dynamic mapping, Artifacts, Blocks, Docker worker. Repo indépendant
d'`airflow-bigquery`, réécrit from scratch avec les idiomes Prefect.

## Architecture Decisions

- **src/ réécrit** : fonctions pures `@task`-ready, pas de couplage Airflow
- **Blocks pour la config** : `Settings.from_env()` + `prefect.variables.Variable` pour les
  paths locaux — pas de `os.getenv()` direct dans les flows
- **prefect-dbt** `DbtCoreOperation` comme équivalent de Cosmos — si API incompatible DuckDB,
  fallback subprocess documenté dans `docs/comparison/`
- **Docker worker** : isolation réelle (1 container par flow run), équivalent CeleryExecutor
- **prefect.yaml** à la racine : source unique des Deployments (cron schedules)

---

## Dependency Graph

```
config.py
    ├── warehouse.py
    │       ├── ingestion.py
    │       └── quality/checks.py + suite.py
    └── flows/common.py
            ├── flows/ingest_hr.py     (+ ingestion.py)
            ├── flows/transform_hr.py  (+ include/dbt/)
            ├── flows/quality_hr.py    (+ quality/)
            └── flows/maintenance.py

Tout ──→ docker-compose.yml + prefect.yaml ──→ .github/workflows/ci.yml
```

---

## Phase 1 — Repo Foundation

### Task 1 — Initialiser la structure du repo

**Description :** Créer le squelette complet du repo : `pyproject.toml` (uv, dépendances,
extras dev), `.env.example`, `.gitignore`, `.pre-commit-config.yaml` (ruff + secret detection),
`CLAUDE.md`, `src/hr_pipeline/__init__.py`, répertoires vides (`flows/`, `tests/`, `include/`,
`deployments/`, `docs/`).

**Acceptance criteria :**
- [ ] `uv sync --extra dev` s'exécute sans erreur
- [ ] `pre-commit install` s'exécute sans erreur
- [ ] `mypy src` retourne "Success: no issues found" (package vide)
- [ ] `ruff check src flows tests` passe

**Verification :** `uv sync --extra dev && pre-commit install && mypy src && ruff check src`

**Dependencies :** None

**Files :**
`pyproject.toml`, `uv.lock`, `.env.example`, `.gitignore`, `.pre-commit-config.yaml`,
`CLAUDE.md`, `src/hr_pipeline/__init__.py`, `src/hr_pipeline/py.typed`

**Size :** M

---

## Phase 2 — Business Logic Layer (`src/hr_pipeline/`)

### Task 2 — `config.py` : Settings + Prefect Block accessors

**Description :** Implémenter `Settings` (pydantic BaseSettings) avec les mêmes variables
d'env qu'`airflow-bigquery` (`HR_ENV`, `DUCKDB_PATH`, `HR_RAW_DATA_DIR`, `DBT_PROJECT_DIR`,
`GCP_PROJECT`) + accesseurs Prefect Variable pour les paths locaux. Tests unitaires complets.

**Acceptance criteria :**
- [ ] `Settings.from_env()` fonctionne avec les valeurs par défaut
- [ ] `HR_ENV=production` bascule sur BigQuery
- [ ] Tests passent : `pytest tests/test_config.py`

**Verification :** `pytest tests/test_config.py -v`

**Dependencies :** Task 1

**Files :** `src/hr_pipeline/config.py`, `tests/test_config.py`

**Size :** S

---

### Task 3 — `warehouse.py` + `seed_local_warehouse.py`

**Description :** Abstraction DuckDB/BigQuery réutilisée d'`airflow-bigquery` mais adaptée
(suppression des imports Airflow, fonctions pures). Script `scripts/seed_local_warehouse.py`
pour alimenter DuckDB hors Prefect (CI + exploration). Tests unitaires sur DuckDB.

**Acceptance criteria :**
- [ ] `python scripts/seed_local_warehouse.py` crée `warehouse.duckdb` avec `raw_hr.employees`
- [ ] Tests DuckDB passent : `pytest tests/test_warehouse.py`

**Verification :** `python scripts/seed_local_warehouse.py && pytest tests/test_warehouse.py -v`

**Dependencies :** Task 2

**Files :** `src/hr_pipeline/warehouse.py`, `scripts/seed_local_warehouse.py`,
`tests/test_warehouse.py`, `include/data/raw/*.csv` (copie depuis airflow-bigquery)

**Size :** M

---

### Task 4 — `ingestion.py` : extract / land / load (@task-ready)

**Description :** Fonctions pures d'ingestion (extract CSV → DataFrame, land Parquet, load
DuckDB) sans décorateur Prefect — le décorateur `@task` sera appliqué dans le flow.
Tests unitaires hermétiques (tmp_path, pas de DuckDB réel).

**Acceptance criteria :**
- [ ] `extract_csv(region, settings)` retourne un DataFrame valide pour eu/us/apac
- [ ] `land_parquet(df, region, settings)` écrit un fichier Parquet dans `_staging/`
- [ ] `load_to_warehouse(path, region, settings)` charge dans DuckDB
- [ ] Tests passent : `pytest tests/test_ingestion.py`

**Verification :** `pytest tests/test_ingestion.py -v`

**Dependencies :** Task 3

**Files :** `src/hr_pipeline/ingestion.py`, `src/hr_pipeline/assets.py` (constantes schémas),
`tests/test_ingestion.py`

**Size :** M

---

### Task 5 — `quality/checks.py` + `quality/suite.py`

**Description :** Fonctions de vérification retournant des résultats structurés (dataclass
`CheckResult` avec name, passed, details). Suite HR complète. Pas de dépendance Prefect dans
ce module — les Artifacts sont créés dans le flow. Tests unitaires sur DuckDB.

**Acceptance criteria :**
- [ ] Chaque check retourne un `CheckResult` (passed: bool, details: dict)
- [ ] `run_hr_quality_suite(settings)` retourne une liste de `CheckResult`
- [ ] Tests passent : `pytest tests/test_quality.py`

**Verification :** `pytest tests/test_quality.py -v`

**Dependencies :** Task 3

**Files :** `src/hr_pipeline/quality/__init__.py`, `src/hr_pipeline/quality/checks.py`,
`src/hr_pipeline/quality/suite.py`, `tests/test_quality.py`

**Size :** M

---

### Checkpoint 1 — Business logic complète

- [ ] `pytest -m "not integration"` passe (≥80% coverage src/)
- [ ] `mypy src` : pas d'erreur
- [ ] `ruff check src tests` : propre

---

## Phase 3 — Flow 1 : Ingest HR

### Task 6 — `flows/common.py` : hooks + block references partagés

**Description :** Équivalent de `dags/common.py` Airflow. State hooks (`on_failure_callback`
loggue l'erreur + contexte), constantes partagées (`DEFAULT_TAGS`, `FLOW_OWNER`), helper
pour résoudre les settings depuis l'environnement.

**Acceptance criteria :**
- [ ] `on_flow_failure` hook importable et appelable avec un objet State Prefect
- [ ] Aucun import Prefect runtime dans `src/` (frontière claire)

**Verification :** `python -c "from flows.common import on_flow_failure; print('ok')"` + ruff

**Dependencies :** Task 2

**Files :** `flows/__init__.py`, `flows/common.py`

**Size :** S

---

### Task 7 — `flows/ingest_hr.py` : dynamic mapping EU/US/APAC

**Description :** Flow principal d'ingestion. `@task` wrappant les fonctions `src/` avec
`retries=2`. Dynamic mapping via `.map()` + `unmapped()` sur les 3 régions. Test avec
`prefect_test_harness`.

**Acceptance criteria :**
- [ ] `ingest_hr_flow()` tourne end-to-end sur DuckDB (3 régions en parallèle)
- [ ] Le flow est visible dans `prefect_test_harness` comme `Completed`
- [ ] `pytest tests/test_flows.py::test_ingest_hr_flow` passe

**Verification :** `pytest tests/test_flows.py::test_ingest_hr_flow -v`

**Dependencies :** Tasks 4, 6

**Files :** `flows/ingest_hr.py`, `tests/test_flows.py` (section ingest)

**Size :** M

---

## Phase 4 — Flow 2 : Transform HR (dbt)

### Task 8 — Copier et adapter le projet dbt dans `include/dbt/`

**Description :** Copier `airflow-bigquery/include/dbt/` dans `include/dbt/`. Adapter
`profiles.yml` pour pointer sur le DuckDB local via variable d'env. Valider
`dbt debug` + `dbt build` standalone.

**Acceptance criteria :**
- [ ] `dbt debug --project-dir include/dbt --profiles-dir include/dbt` : OK
- [ ] `dbt build --project-dir include/dbt --profiles-dir include/dbt` : tous les tests passent

**Verification :** `dbt build --project-dir include/dbt --profiles-dir include/dbt`

**Dependencies :** Task 3 (DuckDB seedé)

**Files :** `include/dbt/` (copie + adaptation profiles.yml)

**Size :** S

---

### Task 9 — `flows/transform_hr.py` : prefect-dbt DbtCoreOperation

**Description :** Flow dbt via `prefect_dbt.dbt_core_operation.DbtCoreOperation`. Valider
la compatibilité prefect-dbt + DuckDB. Si `DbtCoreOperation` ne supporte pas DuckDB
correctement, fallback subprocess documenté et noté dans `docs/comparison/`. Test avec
`prefect_test_harness`.

**Acceptance criteria :**
- [ ] `transform_hr_flow()` exécute `dbt build` avec succès via prefect-dbt
- [ ] Le flow affiche les logs dbt dans Prefect UI (ou test harness)
- [ ] `pytest tests/test_flows.py::test_transform_hr_flow` passe

**Verification :** `pytest tests/test_flows.py::test_transform_hr_flow -v`

**Dependencies :** Tasks 6, 8

**Files :** `flows/transform_hr.py`, `tests/test_flows.py` (section transform)

**Size :** M

---

### Checkpoint 2 — Ingest + Transform end-to-end sur DuckDB

- [ ] Seed → ingest flow → transform flow → marts dbt peuplés
- [ ] `pytest tests/test_flows.py -k "ingest or transform"` passe

---

## Phase 5 — Flows 3 + 4 : Quality & Maintenance

### Task 10 — `flows/quality_hr.py` : subflows + Prefect Artifacts

**Description :** Flow qualité utilisant le pattern subflow : un flow parent qui appelle
un sous-flow par catégorie de checks. Les résultats `CheckResult` sont transformés en
`create_table_artifact()` visible dans l'UI Prefect. Test avec `prefect_test_harness`.

**Acceptance criteria :**
- [ ] `quality_hr_flow()` tourne et crée un Artifact de type table dans le test harness
- [ ] Le subflow pattern est démontré (≥1 sous-flow appelé depuis le flow parent)
- [ ] `pytest tests/test_flows.py::test_quality_hr_flow` passe

**Verification :** `pytest tests/test_flows.py::test_quality_hr_flow -v`

**Dependencies :** Tasks 5, 6

**Files :** `flows/quality_hr.py`, `tests/test_flows.py` (section quality)

**Size :** M

---

### Task 11 — `flows/maintenance.py` : housekeeping

**Description :** Flow de maintenance (nettoyage des fichiers Parquet staging, vacuum DuckDB,
log de l'état du warehouse). Simple, pas de dépendances complexes. Test basique.

**Acceptance criteria :**
- [ ] `maintenance_flow()` tourne sans erreur
- [ ] Les fichiers `_staging/` sont supprimés après exécution
- [ ] `pytest tests/test_flows.py::test_maintenance_flow` passe

**Verification :** `pytest tests/test_flows.py::test_maintenance_flow -v`

**Dependencies :** Task 6

**Files :** `flows/maintenance.py`, `tests/test_flows.py` (section maintenance)

**Size :** S

---

### Checkpoint 3 — 4 flows complets, tous les tests passent

- [ ] `pytest -m "not integration"` : vert, ≥80% coverage
- [ ] Les 4 flows tournent individuellement en local via `python flows/<flow>.py`

---

## Phase 6 — Infrastructure : Docker + Deployments

### Task 12 — `docker-compose.yml` + `Dockerfile.worker`

**Description :** Prefect Server (API + UI + scheduler intégré) sur le port 4200.
Docker worker connecté au server. `Dockerfile.worker` : image Python 3.12 + hr_pipeline
installé + dbt-duckdb. Volumes pour `include/data/` et `include/dbt/`.

**Acceptance criteria :**
- [ ] `docker compose up -d` démarre sans erreur
- [ ] UI accessible à `http://localhost:4200`
- [ ] `docker compose exec prefect-worker prefect worker ls` confirme le worker actif

**Verification :** `docker compose up -d && curl -s http://localhost:4200/api/health`

**Dependencies :** Task 1

**Files :** `docker-compose.yml`, `Dockerfile.worker`, `.dockerignore`

**Size :** M

---

### Task 13 — `prefect.yaml` : Deployments cron pour les 4 flows

**Description :** Fichier `prefect.yaml` à la racine définissant les 4 Deployments avec
cron schedules (ingest daily, transform asset-triggered via cron, quality daily, maintenance
weekly). `prefect deploy --all` les enregistre dans le Prefect Server local.

**Acceptance criteria :**
- [ ] `prefect deploy --all` s'exécute sans erreur (server Docker actif)
- [ ] Les 4 Deployments apparaissent dans l'UI Prefect
- [ ] Un flow run manuel depuis l'UI se termine en `Completed`

**Verification :** `prefect deploy --all && prefect deployment ls`

**Dependencies :** Tasks 7, 9, 10, 11, 12

**Files :** `prefect.yaml`

**Size :** S

---

### Checkpoint 4 — Cluster complet, UI opérationnelle

- [ ] Les 4 flows déployés et visibles dans l'UI
- [ ] Un run end-to-end ingest → transform → quality depuis l'UI : vert
- [ ] Artifacts qualité visibles dans l'UI

---

## Phase 7 — CI + Documentation

### Task 14 — `.github/workflows/ci.yml`

**Description :** 3 jobs indépendants : `lint` (ruff), `unit-tests` (pytest -m "not
integration", avec coverage), `dbt-build` (seed + dbt build sur DuckDB). Même pattern uv
qu'`airflow-bigquery`. Pas de job `flow-validation` Docker en CI (trop lourd) — couvert
par `prefect_test_harness` dans `unit-tests`.

**Acceptance criteria :**
- [ ] Les 3 jobs passent sur `main`
- [ ] `uv sync --extra dev` utilisé (lock file)

**Verification :** Push sur main + vérifier GitHub Actions

**Dependencies :** Task 1, Checkpoint 3

**Files :** `.github/workflows/ci.yml`, `.github/dependabot.yml`

**Size :** S

---

### Task 15 — `docs/comparison/airflow-vs-prefect.md` + ADRs Prefect

**Description :** Document de comparaison progressive (mis à jour à chaque phase). ≥5
différences structurelles avec exemples de code côte-à-côte. 2-3 ADRs Prefect-spécifiques
(ADR-001: Docker worker vs Process, ADR-002: prefect-dbt vs subprocess, ADR-003: Blocks
vs env vars).

**Acceptance criteria :**
- [ ] ≥5 différences documentées avec exemples code Airflow / code Prefect
- [ ] ≥2 ADRs écrits et versionnés
- [ ] Le doc est lisible comme guide de migration autonome

**Verification :** Relecture + `markdownlint` (optionnel)

**Dependencies :** Checkpoint 3

**Files :** `docs/comparison/airflow-vs-prefect.md`, `docs/adr/0001-*.md`,
`docs/adr/0002-*.md`, `docs/adr/0003-*.md`

**Size :** M

---

### Checkpoint Final — Repo prêt

- [ ] `pytest -m "not integration"` : vert, ≥80% coverage
- [ ] CI GitHub Actions : 3 jobs verts
- [ ] `docker compose up -d && prefect deploy --all` : UI opérationnelle
- [ ] 4 flows déployés + run end-to-end vert dans l'UI
- [ ] `docs/comparison/airflow-vs-prefect.md` : ≥5 différences documentées

---

## Risks and Mitigations

| Risque | Impact | Mitigation |
|---|---|---|
| `prefect-dbt` API incompatible DuckDB | Élevé | Task 9 = early spike — fallback subprocess si nécessaire, documenté |
| Breaking changes Prefect 3.x minor | Moyen | Pin exact de la version dans `pyproject.toml` |
| Docker worker lent en local | Faible | Acceptable pour montée en compétence, noter dans docs |
| `prefect.yaml` syntax change | Moyen | Valider contre la doc Prefect 3 officielle lors de Task 13 |

## Open Questions (résiduelles)

- `DbtCoreOperation` vs `DbtCoreOperationModel` : à clarifier Task 9 selon la version installée
- `Variable` vs `LocalFileSystem` Block pour DuckDB path : trancher Task 2
