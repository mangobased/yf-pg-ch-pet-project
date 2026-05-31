from datetime import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from yf_load.manager import manage_api_to_pg, manage_pg_to_ch

with DAG(
    dag_id="yfinance_aapl_dag",
    schedule_interval="@daily",
    start_date=datetime(2026, 4, 1),
    catchup=True,
    max_active_runs=1,
    description="Загрузка данных AAPL из yfinance в PostgreSQL с последующей загрузкой в Clickhouse (Рефакторинг)",
) as dag:

    task_1 = PythonOperator(
        task_id="task_1",
        python_callable=manage_api_to_pg,
        op_kwargs={
            "ticker": "AAPL"
        }
    )

    task_2 = PythonOperator(
        task_id="task_2",
        python_callable=manage_pg_to_ch
    )

    task_1 >> task_2