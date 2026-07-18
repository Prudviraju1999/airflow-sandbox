from datetime import datetime, timedelta
import os

import dlt
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule
from sqlalchemy import create_engine, text

from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig, ExecutionConfig
from cosmos.constants import LoadMode, ExecutionMode, InvocationMode
from cosmos.profiles import PostgresUserPasswordProfileMapping

API_URL = "https://dummyjson.com/users?limit=100"
RAW_SCHEMA = "raw_api"
RAW_TABLE = "users"
TARGET_SCHEMA = "analytics_marts"
WAREHOUSE_CONN = "postgresql://airflow:airflow_password@postgres:5432/airflow_metadata"
WAREHOUSE_CONN_SQLALCHEMY = "postgresql+psycopg2://airflow:airflow_password@postgres:5432/airflow_metadata"


def extract_and_load_users_with_dlt():
    response = requests.get(API_URL, timeout=30)
    response.raise_for_status()

    payload = response.json().get("users", [])
    if not payload:
        raise ValueError("The API returned no users to load.")

    pipe = dlt.pipeline(
        pipeline_name="dummyjson_users_prod",
        destination="postgres",
        dataset_name=RAW_SCHEMA,
        progress="log",
    )

    load_info = pipe.run(
        payload,
        credentials=WAREHOUSE_CONN,
        table_name=RAW_TABLE,
        write_disposition="replace",
    )
    print(load_info)


def validate_raw_user_volume():
    engine = create_engine(WAREHOUSE_CONN_SQLALCHEMY)
    with engine.connect() as conn:
        row_count = conn.execute(
            text(f"SELECT COUNT(*) FROM {RAW_SCHEMA}.{RAW_TABLE}")
        ).scalar_one()

    print(f"Validated raw table row count: {row_count}")
    if row_count > 0:
        return "dbt_transform.staging_users_run"
    return "notify_quality_issue"


def notify_quality_issue():
    print("Quality gate failed: no rows were loaded into the raw API layer.")


def finalize_pipeline():
    print("Production-style user analytics pipeline completed successfully.")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="single_extract_load_transform_pipeline",
    default_args=default_args,
    description="Production-style single DAG for API extract, Postgres load, and dbt transformation",
    schedule_interval=None,
    catchup=False,
) as dag:

    extract_users_from_api = PythonOperator(
        task_id="extract_users_from_api",
        python_callable=extract_and_load_users_with_dlt,
        retries=2,
        retry_delay=timedelta(minutes=1),
    )

    validate_raw_data = BranchPythonOperator(
        task_id="validate_raw_user_volume",
        python_callable=validate_raw_user_volume,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    run_dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=ProjectConfig("/opt/airflow/dbt_project"),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="airflow_db",
                profile_args={"schema": TARGET_SCHEMA},
            ),
        ),
        render_config=RenderConfig(load_method=LoadMode.CUSTOM),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path="/home/airflow/.local/bin/dbt",
        ),
        operator_args={
            "dbt_executable_path": "/home/airflow/.local/bin/dbt",
            "extra_flags": [
                "--no-write-json",
                "--select",
                "my_pipeline_transformations.staging_users,my_pipeline_transformations.marts.dim_users,my_pipeline_transformations.marts.dim_company,my_pipeline_transformations.marts.dim_location,my_pipeline_transformations.marts.fact_user_profile_summary",
            ],
        },
    )

    notify_quality_issue_task = PythonOperator(
        task_id="notify_quality_issue",
        python_callable=notify_quality_issue,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    finalize_pipeline_task = PythonOperator(
        task_id="finalize_pipeline",
        python_callable=finalize_pipeline,
        trigger_rule=TriggerRule.ONE_SUCCESS,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    extract_users_from_api >> validate_raw_data
    validate_raw_data >> run_dbt_transform
    validate_raw_data >> notify_quality_issue_task
    run_dbt_transform >> finalize_pipeline_task
    notify_quality_issue_task >> finalize_pipeline_task
