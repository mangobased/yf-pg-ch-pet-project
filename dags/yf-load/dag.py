from airflow.operators.python_operator import PythonOperator
from datetime import datetime
import yfinance as yf
from airflow.exceptions import AirflowSkipException
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook

def fetch_api_data(ticker, **context):
    data_interval_start = context['data_interval_start'] 
    data_interval_end = context['data_interval_end']

    data = yf.download(ticker, start=data_interval_start, end=data_interval_end)

    data.columns = data.columns.get_level_values(0)

    if data.empty:
        raise AirflowSkipException("No data from source")

    hook = PostgresHook(postgres_conn_id="pg_conn")
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Т.к. колонка с датой в датафрейме приходит в формате индекса, переводим ее в обычную колонку
    df_fixed = data.reset_index()

    # Добавляем в датафрейм тикер на будущее
    df_fixed['ticker'] = ticker

    df_final = df_fixed[['Date', 'ticker', 'Open', 'High', 'Low', 'Close', 'Volume']]

    list_of_rows = df_final.values.tolist()

    insert_query = """
    INSERT into yfdata (dt, ticker, open, high, low, close, volume)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    """

    cursor.executemany(insert_query, list_of_rows)
    conn.commit()

    cursor.close()
    conn.close()

def pg_to_ch(**context):
    current_date = context['ds']
    print(f"Currently uploading date {current_date}")

    hook = PostgresHook(postgres_conn_id="pg_conn")

    # Перед загрузкой данных в клик нужно перевести их в датафрейм
    sql = f"SELECT dt, ticker, open, high, low, close, volume FROM yfdata WHERE dt = '{current_date}'"
    pg_df = hook.get_pandas_df(sql)

    if pg_df.empty:
        print(f"No data found in Postgres for {current_date}. Skipping task.")
        return

    ch_hook = ClickHouseHook(clickhouse_conn_id="ch_conn")
    
    # Переводим данные обратно в кортеж
    data = list(pg_df.itertuples(index=False, name=None))

    ch_hook.execute("INSERT INTO pet_project.yfdata_ch VALUES", data)

with DAG(
    dag_id="yfinance_aapl_dag",
    schedule_interval="@daily",
    start_date=datetime(2026, 4, 1),
    catchup=True,
    max_active_runs=1,
    description="Загрузка данных AAPL из yfinance в PostgreSQL с последующей загрузкой в Clickhouse",
) as dag:

    task_1 = PythonOperator(
        task_id="task_1",
        python_callable=fetch_api_data,
        op_kwargs={
            "ticker":"AAPL"
        }
    )

    task_2 = PythonOperator(
        task_id="task_2",
        python_callable=pg_to_ch
    )

    task_1 >> task_2