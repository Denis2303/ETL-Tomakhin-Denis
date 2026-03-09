from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

POSTGRES_CONN_ID = 'postgres_default'

def create_mart1():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    hook.run("CREATE SCHEMA IF NOT EXISTS marts;")
    
    hook.run("""
        DROP TABLE IF EXISTS marts.user_activity;
        
        CREATE TABLE marts.user_activity AS
        SELECT 
            user_id,
            COUNT(*) as session_count,
            COALESCE(AVG(EXTRACT(EPOCH FROM (end_time - start_time)) / 60), 0) as avg_session_minutes,
            COUNT(DISTINCT pages_visited) as unique_pages,
            MODE() WITHIN GROUP (ORDER BY device) as favorite_device,
            MAX(start_time) as last_activity
        FROM raw_data.user_sessions
        GROUP BY user_id;
    """)
    
    records = hook.get_records("SELECT COUNT(*) FROM marts.user_activity")
    count = records[0][0] if records else 0
    print(f"User activity mart created, rows: {count}")

def create_mart2():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    hook.run("CREATE SCHEMA IF NOT EXISTS marts;")
    
    hook.run("""
        DROP TABLE IF EXISTS marts.support_stats;
        
        CREATE TABLE marts.support_stats AS
        SELECT 
            COALESCE(issue_type, 'unknown') as issue_type,
            COUNT(*) as total_tickets,
            COUNT(CASE WHEN status IN ('open', 'in_progress') THEN 1 END) as open_tickets,
            COUNT(CASE WHEN status = 'resolved' THEN 1 END) as resolved_tickets,
            COALESCE(AVG(EXTRACT(EPOCH FROM (updated_at - created_at)) / 3600), 0) as avg_resolution_hours,
            COUNT(DISTINCT user_id) as unique_users
        FROM raw_data.support_tickets
        GROUP BY issue_type;
    """)
    
    records = hook.get_records("SELECT COUNT(*) FROM marts.support_stats")
    count = records[0][0] if records else 0
    print(f"Support stats mart created, rows: {count}")

with DAG(
    '03_analytics',
    start_date=datetime(2024, 1, 1),
    schedule_interval='0 3 * * *',
    catchup=False
) as dag:
    
    mart1 = PythonOperator(
        task_id='create_user_activity', 
        python_callable=create_mart1
    )
    
    mart2 = PythonOperator(
        task_id='create_support_stats', 
        python_callable=create_mart2
    )
    
    [mart1, mart2]