# Single DAG Airflow + dbt Analytics Pipeline

This repository contains one production-style orchestration flow for an API-driven analytics pipeline:

- Airflow schedules and orchestrates the DAG
- DLT extracts user payloads from the DummyJSON API into Postgres
- dbt transforms the raw API records into a star schema
- Postgres is used as the warehouse layer

## Architecture overview

```mermaid
flowchart LR
    A[DummyJSON API] --> B[Airflow DAG
    single_extract_load_transform_pipeline]
    B --> C[DLT Extract + Load]
    C --> D[raw_api.users]
    D --> E[dbt staging_users]
    E --> F[dim_users]
    E --> G[dim_company]
    E --> H[dim_location]
    F --> I[fact_user_profile_summary]
    G --> I
    H --> I

    I --> J[dbt tests]
    J --> K[Quality validation]
```

## DAG focus

The main DAG in this repo is:

- `single_extract_load_transform_pipeline`

This DAG performs the following steps:

1. Call the DummyJSON users API.
2. Load the payload into the warehouse table `raw_api.users`.
3. Validate that records were loaded.
4. Run the dbt chain for staging and marts.
5. Materialize the reporting-ready star-schema tables.

## Project layout

- `dags/single_extract_load_transform_pipeline.py` — the single DAG definition for this workflow
- `dbt_project/models/` — dbt staging and mart SQL models
- `dbt_project/models/schema.yml` — dbt data-quality and relationship checks
- `dbt_project/tests/star_schema_integration.sql` — star-schema integrity test
- `docker-compose.yml` — local service orchestration

## Local run flow

1. Start the stack:

   ```bash
   docker compose up -d
   ```

2. Open the Airflow UI:

   ```text
   http://localhost:8080
   ```

3. Trigger or test the DAG from the Airflow container:

   ```bash
   docker compose exec -T airflow-webserver bash -lc 'export AIRFLOW_HOME=/opt/airflow; airflow dags test single_extract_load_transform_pipeline 2026-07-18T20:55:00+00:00'
   ```

## Warehouse connection

The warehouse used by this DAG is:

- Host: `localhost`
- Port: `5432`
- Database: `airflow_metadata`
- User: `airflow`
- Password: `airflow_password`

## dbt model flow

The dbt flow for this pipeline is:

- `staging_users` — normalized staging view
- `dim_users` — user dimension
- `dim_company` — company dimension
- `dim_location` — location dimension
- `fact_user_profile_summary` — fact table for the star schema

## Test and quality coverage

This repo now includes dbt tests for the single DAG workflow:

- `not_null` checks on core business keys and required fields
- `unique` checks on key columns
- `accepted_values` validation for known categorical dimensions
- `relationships` validation to enforce fact-to-dimension integrity
- `star_schema_integration.sql` to confirm all fact rows resolve back to dimension keys

### Validate the dbt test layer

```bash
cd /home/prudvi/projects/airflow-sandbox

docker compose exec -T airflow-webserver bash -lc 'cd /opt/airflow/dbt_project && dbt parse --profiles-dir /opt/airflow/dbt_project --profile default --target dev && dbt test --profiles-dir /opt/airflow/dbt_project --profile default --target dev --select my_pipeline_transformations.staging_users my_pipeline_transformations.marts.dim_users my_pipeline_transformations.marts.dim_company my_pipeline_transformations.marts.dim_location my_pipeline_transformations.marts.fact_user_profile_summary'
```

### Expected test result

A successful run should return:

- `PASS=27`
- `WARN=0`
- `ERROR=0`
- `SKIP=0`

## Git publish guidance

If you want to publish only the files for this DAG and avoid unrelated DAG content:

```bash
git status
git add dags/single_extract_load_transform_pipeline.py dbt_project/models/schema.yml dbt_project/tests/star_schema_integration.sql dbt_project/models/staging_users.sql dbt_project/models/marts/dim_users.sql dbt_project/models/marts/dim_company.sql dbt_project/models/marts/dim_location.sql dbt_project/models/marts/fact_user_profile_summary.sql README.md
git commit -m "Add single DAG pipeline with dbt star-schema tests"
git push origin <your-branch>
```

If you already have unrelated files staged from other DAGs, remove them from the index first:

```bash
git restore --staged <unwanted-file>
```

For a clean selective publish, only stage the files listed above and leave all other DAG artifacts unstaged or untracked.
