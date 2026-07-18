# Airflow Sandbox ETL + dbt Pipeline

This workspace contains a small end-to-end analytics pipeline built around:

- Airflow for orchestration
- DLT for API extraction into Postgres
- dbt for staging and mart transformations
- Postgres as the warehouse target

## Run flow

1. Start the stack.

   ```bash
   docker compose up -d
   ```

2. Open the Airflow UI in the browser.

   ```text
   http://localhost:8080
   ```

3. Trigger the DAG from the Airflow container or test it locally.

   ```bash
   docker compose exec -T airflow-webserver bash -lc 'export AIRFLOW_HOME=/opt/airflow; airflow dags test single_extract_load_transform_pipeline 2026-07-18T20:55:00+00:00'
   ```

## What the DAG does

The DAG `single_extract_load_transform_pipeline` performs the following steps:

1. Extract users from the DummyJSON API.
2. Load the raw payload into Postgres under the `raw_api.users` table.
3. Validate that rows were loaded.
4. Run the dbt transformation chain.
5. Materialize the reporting-ready mart tables.

## Project layout

- `dags/` — Airflow DAG definitions
- `dbt_project/` — dbt project and model files
- `logs/` — Airflow runtime logs
- `docker-compose.yml` — local services wiring

## Warehouse connection

The local warehouse is exposed on:

- Host: `localhost`
- Port: `5432`
- Database: `airflow_metadata`
- User: `airflow`
- Password: `airflow_password`

## dbt model flow

The dbt project currently includes:

- `staging_users` as a staging view
- `dim_users`
- `dim_company`
- `dim_location`
- `fact_user_profile_summary`

You can validate the model layer with:

```bash
cd /opt/airflow/dbt_project
/home/airflow/.local/bin/dbt parse --profiles-dir /opt/airflow/dbt_project --profile default --target dev
/home/airflow/.local/bin/dbt run --profiles-dir /opt/airflow/dbt_project --profile default --target dev --select my_pipeline_transformations.staging_users my_pipeline_transformations.marts.dim_users my_pipeline_transformations.marts.dim_company my_pipeline_transformations.marts.dim_location my_pipeline_transformations.marts.fact_user_profile_summary
```

## Optional downstream quality/test layer

A good next extension would be to add dbt tests and data-quality checks for:

- null key enforcement
- referential integrity between dimensions and fact tables
- freshness and row-count expectations

That can be layered in after the current mart build without changing the orchestration pattern.
