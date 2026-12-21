
# ============================================================
# STUDENT API TO BIGQUERY - AIRFLOW DAG
# ============================================================

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Import the existing ETL pipeline
from student_etl import run_pipeline


# Default settings for task execution
default_args = {
    "owner": "student-data-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# Define the Airflow DAG
with DAG(
    dag_id="student_api_to_bigquery",

    description="Extract API data and load it into BigQuery",

    default_args=default_args,

    # Run every day at 02:30 UTC (08:00 AM IST)
    schedule="30 2 * * *",

    start_date=datetime(2026, 12, 21),

    catchup=False,

    tags=["student", "api", "bigquery", "etl"],

) as dag:

    # Task: Execute the complete Python ETL pipeline
    run_student_etl = PythonOperator(
        task_id="run_student_etl",
        python_callable=run_pipeline,
    )
