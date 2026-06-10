"""Schema and table name constants.

In airflow-bigquery, this module defined Airflow Asset objects for asset-driven
scheduling. In prefect-bigquery, scheduling is handled by Prefect Deployments
and Automations — no equivalent of Airflow Assets exists at the module level.
This module retains the schema/table constants for use in flows and tests.
"""

RAW_SCHEMA = "raw_hr"
RAW_EMPLOYEES_TABLE = "employees"
MARTS_SCHEMA = "marts"
STAGING_SCHEMA = "staging"
SEED_SCHEMA = "seed"
