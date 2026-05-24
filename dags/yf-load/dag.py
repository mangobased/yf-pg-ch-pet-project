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
    start_time = context['data_interval_start'].strftime('%Y-%m-%d')
    end_time = context['data_interval_end'].strftime('%Y-%m-%d')
    
    ch_hook = ClickHouseHook(clickhouse_conn_id="ch_conn")
    
    drop_pg_bridge_query = "DROP TABLE IF EXISTS pet_project.pg_yfdata_bridge;"
    
    create_pg_bridge_query = """
    CREATE TABLE IF NOT EXISTS pet_project.pg_yfdata_bridge 
    (
        dt Date,
        ticker String,
        open Float64,
        high Float64,
        low Float64,
        close Float64,
        volume Int64
    )
    ENGINE = PostgreSQL('postgres_pet_project:5432', 'airflow', 'yfdata', 'airflow', 'airflow', 'public');
    """
    
    create_ch_table_query = """
    CREATE TABLE IF NOT EXISTS pet_project.yfdata_ch 
    (
        dt DateTime,
        ticker String,
        open Float64,
        high Float64,
        low Float64,
        close Float64,
        volume Int64
    )
    ENGINE = MergeTree()
    PARTITION BY toYYYYMM(dt)
    ORDER BY (ticker, dt);
    """
    
    insert_data_query = f"""
    INSERT INTO pet_project.yfdata_ch
    SELECT dt, ticker, open, high, low, close, volume 
    FROM pet_project.pg_yfdata_bridge 
    WHERE dt >= '{start_time}' AND dt < '{end_time}'
    """
    
    print("Dropping old Postgres bridge if exists...")
    ch_hook.execute(drop_pg_bridge_query)
    
    print("Checking/Creating Postgres bridge table...")
    ch_hook.execute(create_pg_bridge_query)
    
    print("Checking/Creating ClickHouse target table...")
    ch_hook.execute(create_ch_table_query)
    
    print(f"Pulling data between {start_time} and {end_time}...")
    ch_hook.execute(insert_data_query)
    
    print("Successfully processed data interval!")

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