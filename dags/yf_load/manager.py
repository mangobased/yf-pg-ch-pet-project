from yf_load.api import fetch_api_data
from yf_load.utils import write_to_pg, execute_ch_query
from airflow.exceptions import AirflowSkipException

def manage_api_to_pg(ticker, **context):
    start_time = context['data_interval_start'].strftime('%Y-%m-%d')
    end_time = context['data_interval_end'].strftime('%Y-%m-%d')
    data = fetch_api_data(ticker, start_time, end_time)

    if data.empty:
        raise AirflowSkipException("No data from source")
    
    df_fixed = data.reset_index()

    # Добавляем в датафрейм тикер на будущее
    df_fixed['ticker'] = ticker

    df_final = df_fixed[['Date', 'ticker', 'Open', 'High', 'Low', 'Close', 'Volume']]

    list_of_rows = df_final.values.tolist()

    write_to_pg(list_of_rows, "yfdata")

def manage_pg_to_ch(**context):
    start_time = context['data_interval_start'].strftime('%Y-%m-%d')
    end_time = context['data_interval_end'].strftime('%Y-%m-%d')
    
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
    execute_ch_query(drop_pg_bridge_query)
    
    print("Checking/Creating Postgres bridge table...")
    execute_ch_query(create_pg_bridge_query)
    
    print("Checking/Creating ClickHouse target table...")
    execute_ch_query(create_ch_table_query)
    
    print(f"Pulling data between {start_time} and {end_time}...")
    execute_ch_query(insert_data_query)
    
    print("Successfully processed data interval!")