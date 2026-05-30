"""Airflow DAG for the data pipeline. Runs daily at 6am."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys, os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data_ingest import ingest
from data_transform import transform
from data_validate import validate
from load_to_target import load

with DAG(
    dag_id="data_exchange_pipeline",
    default_args={
        "owner": "Jayesh",
        "depends_on_past": False,
        "email_on_failure": True,
        "email": ["jayeshkumavat42@gmail.com"],
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
    },
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="ingest", python_callable=ingest)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="validate", python_callable=validate)
    t4 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3 >> t4
