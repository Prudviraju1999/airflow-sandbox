import os
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig, ExecutionConfig
from cosmos.constants import LoadMode, ExecutionMode, InvocationMode
from cosmos.profiles import PostgresUserPasswordProfileMapping

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 1, 1),
}

def extract_load():
    print("Running DLT Extract and Load...")
    pass

with DAG(
    dag_id='end_to_end_elt_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:

    dlt_extract_load = PythonOperator(
        task_id='dlt_extract_load',
        python_callable=extract_load
    )

    dbt_transform = DbtTaskGroup(
        group_id="dbt_transformation",
        project_config=ProjectConfig("/opt/airflow/dbt_project"),
        profile_config=ProfileConfig(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="airflow_db", 
                profile_args={"schema": "analytics_marts"},
            )
        ),
        render_config=RenderConfig(
            load_method=LoadMode.CUSTOM
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path="/home/airflow/.local/bin/dbt"
        ),
        operator_args={
            "dbt_executable_path": "/home/airflow/.local/bin/dbt",
            "extra_flags": ["--no-write-json"]
        }
    )

    dlt_extract_load >> dbt_transform
