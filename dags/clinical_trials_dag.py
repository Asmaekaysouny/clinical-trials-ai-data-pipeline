from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from kafka.scripts.producer import main as extraire_et_produire

with DAG(
    dag_id="clinical_trials_ia",
    start_date=datetime(2026, 12, 1),
    schedule="0 12 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["clinicaltrials"],
) as dag:

    extract_and_produce = PythonOperator(
        task_id="extract_and_produce",
        python_callable=extraire_et_produire,
    )