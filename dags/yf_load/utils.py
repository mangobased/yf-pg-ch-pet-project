from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook

def write_to_pg(list_of_rows, table_name, conn_id = "pg_conn"):
    """
    Универсальная утилита для записи списка строк в PostgreSQL.
    """
    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    insert_query = f"""
    INSERT into {table_name} (dt, ticker, open, high, low, close, volume)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    """

    cursor.executemany(insert_query, list_of_rows)
    conn.commit()

    cursor.close()
    conn.close()

def execute_ch_query(query, conn_id="ch_conn"):
    """Универсальная утилита для выполнения ЛЮБОГО запроса в ClickHouse."""
    ch_hook = ClickHouseHook(clickhouse_conn_id=conn_id)
    ch_hook.execute(query)