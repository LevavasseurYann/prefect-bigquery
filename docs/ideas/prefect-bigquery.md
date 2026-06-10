# prefect-bigquery

> Idea one-pager — généré via /agent-skills:idea-refine (2026-06-10)

## Problem Statement

Comment maîtriser Prefect 3 en conditions réelles sur un pipeline de données RH complet,
en exploitant ses idiomes natifs plutôt qu'en portant bêtement le repo Airflow ?

## Recommended Direction

**Prefect 3 natif, Prefect Server self-hosted, réécriture complète.**

Quatre flows (`ingest_hr`, `transform_hr`, `quality_hr`, `maintenance`) orchestrés via
Prefect Deployments + Automations. Dynamic mapping pour le parallélisme EU/US/APAC.
prefect-dbt pour l'intégration dbt. Artifacts pour le reporting qualité. Blocks pour
toute la config. `src/hr_pipeline/` réécrit avec des fonctions décorées `@task`.
Même dual-warehouse DuckDB/BigQuery.

Les divergences structurelles avec `airflow-bigquery` sont documentées dans
`docs/comparison/` et des ADRs dédiés.

## Key Assumptions to Validate

- [ ] `prefect-dbt` + DuckDB fonctionne en local (tester dès le premier sprint)
- [ ] Prefect Server Docker stable avec Deployments + Workers (valider avant d'aller plus loin)
- [ ] Dynamic mapping couvre bien le cas EU/US/APAC sans workaround

## MVP Scope

- Prefect Server via Docker Compose + 1 Worker
- Flow `ingest_hr` avec dynamic mapping sur les 3 sources CSV
- Flow `transform_hr` via prefect-dbt (DuckDB)
- Flow `quality_hr` avec Artifacts
- Blocks pour config DuckDB/BigQuery
- CI : lint + unit-tests + un flow end-to-end
- `docs/comparison/airflow-vs-prefect.md` en construction progressive

## Not Doing (et pourquoi)

- **Automations event-driven dès le début** — complexité infra, à ajouter après avoir le core qui tourne
- **BigQuery en CI** — coûts GCP, DuckDB suffit pour valider la logique
- **MkDocs / GitHub Pages** — pas dans le scope d'apprentissage Prefect
- **Port direct du `DataQualityCheckOperator`** — Prefect Artifacts le remplace nativement

## Open Questions

- Prefect Automations ou cron Deployments comme équivalent des Assets Airflow 3 ?
  (à décider lors de l'implémentation du scheduling inter-flows)
- `prefect-dbt` `DbtCoreOperation` vs flow custom avec subprocess — lequel choisir
  pour exposer le plus de features ?

## Mapping Airflow → Prefect (référence rapide)

| Airflow | Prefect | Notes |
|---|---|---|
| DAG | Flow (`@flow`) | |
| Operator / Task | Task (`@task`) | |
| Asset-driven schedule | Automation + Event | Plus verbeux, mais plus flexible |
| Cosmos DbtDag | prefect-dbt `DbtCoreOperation` | Moins de granularité UI |
| CeleryExecutor | Prefect Worker (Process/Docker) | Beaucoup plus simple |
| Connections / Variables | Blocks | Pattern unifié secrets + config |
| XCom | Return values natifs | Transparent, pas de sérialisation manuelle |
| on_failure_callback | State hooks (`on_failure`) | Même concept |
| `DEFAULT_ARGS` | Paramètres de flow | |
