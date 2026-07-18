from datetime import datetime, timedelta
import json
import os
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator  # type: ignore
from airflow.utils.trigger_rule import TriggerRule # type: ignore

DATA_DIR = "/opt/airflow/dags"
INPUT_FILE = os.path.join(DATA_DIR, "raw_sales.json")
OUTPUT_FILE = os.path.join(DATA_DIR, "cleaned_sales_summary.csv")

# REVENUE THRESHOLD FOR BRANCHING
REVENUE_THRESHOLD = 5000.0

# 1. EXTRACT
def extract_sales_data():
    sample_data = [
        {"order_id": 101, "product": "Laptop", "price": 1200, "quantity": 1, "status": "completed"},
        {"order_id": 102, "product": "Mouse", "price": 30, "quantity": 3, "status": "completed"}, 
        {"order_id": 104, "product": "Monitor", "price": 300, "quantity": 2, "status": "completed"},
        {"order_id": 105, "product": "Headphones", "price": 150, "quantity": 2, "status": "completed"},
        {"order_id": 106, "product": "Tablet", "price": 1000, "quantity": 5, "status": "completed"},
        {"order_id": 107, "product": "Pen", "price": 80, "quantity": 4, "status": "completed"}
    ]
    with open(INPUT_FILE, "w") as f:
        json.dump(sample_data, f)
    print(f"Successfully extracted data to {INPUT_FILE}")

# 2. TRANSFORM
def transform_sales_data():
    with open(INPUT_FILE, "r") as f:
        data = json.load(f)
    df = pd.DataFrame(data)
    df_clean = df[df["status"] == "completed"].copy()
    df_clean["total_revenue"] = df_clean["price"] * df_clean["quantity"]
    df_clean["processed_at"] = datetime.now()
    df_clean.to_csv(OUTPUT_FILE, index=False)
    print(f"Data transformed and saved to {OUTPUT_FILE}")

# 3. DATA QUALITY VALIDATION GATE
def validate_data_quality():
    if not os.path.exists(OUTPUT_FILE):
        raise FileNotFoundError("Cleaned file missing.")
    df = pd.read_csv(OUTPUT_FILE)
    if df[['order_id', 'product', 'total_revenue']].isnull().values.any():
        raise ValueError("Null values found!")
    if (df['price'] <= 0).any() or (df['quantity'] <= 0).any():
        raise ValueError("Negative or zero metrics found!")
    print("Success: Data quality check passed.")

# 4. ADVANCED: DYNAMIC BRANCHING DECISION
def evaluate_revenue_performance():
    df = pd.read_csv(OUTPUT_FILE)
    total_batch_revenue = df['total_revenue'].sum()
    print(f"Auditing total batch value: ${total_batch_revenue:.2f}")
    
    # Return the exact task_id that Airflow should execute next
    if total_batch_revenue >= REVENUE_THRESHOLD:
        print(f"Revenue meets target (${REVENUE_THRESHOLD}). Routing to Warehouse.")
        return "load_to_warehouse"
    else:
        print(f"Low performance batch caught. Routing to Alert system.")
        return "trigger_low_revenue_alert"

# 5. BRANCH PATH A: LOAD
def load_sales_incremental_to_postgres():
    df = pd.read_csv(OUTPUT_FILE)
    df["processed_at"] = pd.to_datetime(df["processed_at"])
    from sqlalchemy import create_engine, text
    engine = create_engine("postgresql://airflow:airflow@postgres:5432/airflow")
    
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS public.ecommerce_sales_summary (
        order_id INT PRIMARY KEY,
        product VARCHAR(100),
        price DECIMAL(10,2),
        quantity INT,
        status VARCHAR(50),
        total_revenue DECIMAL(10,2),
        created_at TIMESTAMP DEFAULT NOW(),
        updated_at TIMESTAMP DEFAULT NOW()
    );
    """
    upsert_sql = """
    INSERT INTO public.ecommerce_sales_summary (order_id, product, price, quantity, status, total_revenue, created_at, updated_at)
    VALUES (:order_id, :product, :price, :quantity, :status, :total_revenue, :run_time, :run_time)
    ON CONFLICT (order_id) DO UPDATE SET 
        product = EXCLUDED.product, price = EXCLUDED.price, quantity = EXCLUDED.quantity,
        status = EXCLUDED.status, total_revenue = EXCLUDED.total_revenue, updated_at = EXCLUDED.updated_at;
    """
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            conn.execute(text(create_table_sql))
            for _, row in df.iterrows():
                conn.execute(text(upsert_sql), {
                    "order_id": int(row["order_id"]), "product": str(row["product"]),
                    "price": float(row["price"]), "quantity": int(row["quantity"]),
                    "status": str(row["status"]), "total_revenue": float(row["total_revenue"]),
                    "run_time": row["processed_at"].to_pydatetime()
                })
            trans.commit()
            print("Warehouse transaction complete.")
        except Exception as e:
            trans.rollback()
            raise e

# 6. BRANCH PATH B: ALERT
def low_revenue_alert():
    print("⚠️ ALERT: Ingestion batch flagged for low revenue performance. Operational teams notified.")

# 7. FINAL TASK (TRIGGER RULE DEMO)
def log_pipeline_summary():
    print("🏁 Pipeline run complete. Telemetry logs updated successfully.")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 7, 18),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="simple_ecommerce_pipeline",
    default_args=default_args,
    description="Complex orchestration pipeline using branching and dynamic trigger rules",
    schedule_interval=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(task_id="extract_raw_data", python_callable=extract_sales_data)
    transform_task = PythonOperator(task_id="transform_data", python_callable=transform_sales_data)
    validate_task = PythonOperator(task_id="validate_data_quality", python_callable=validate_data_quality)
    
    # Branch Operator acting as our operational dispatcher
    branch_task = BranchPythonOperator(task_id="evaluate_revenue", python_callable=evaluate_revenue_performance)
    
    load_task = PythonOperator(task_id="load_to_warehouse", python_callable=load_sales_incremental_to_postgres)
    alert_task = PythonOperator(task_id="trigger_low_revenue_alert", python_callable=low_revenue_alert)
    
    # End node using ONE_SUCCESS trigger rule so it runs if either path completes successfully
    post_execution_summary = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
        trigger_rule=TriggerRule.ONE_SUCCESS
    )

    # Building the split-and-merge dependency tree topology
    extract_task >> transform_task >> validate_task >> branch_task
    branch_task >> load_task >> post_execution_summary
    branch_task >> alert_task >> post_execution_summary