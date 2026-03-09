from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
from pymongo import MongoClient
import json

MONGO_URI = 'mongodb://mongo:27017/'
POSTGRES_CONN_ID = 'postgres_default'

def create_tables():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    hook.run("""
        CREATE SCHEMA IF NOT EXISTS raw_data;
        
        CREATE TABLE IF NOT EXISTS raw_data.user_sessions (
            session_id VARCHAR(50) PRIMARY KEY,
            user_id VARCHAR(50),
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            pages_visited JSONB,
            device VARCHAR(20),
            actions JSONB
        );
        
        CREATE TABLE IF NOT EXISTS raw_data.support_tickets (
            ticket_id VARCHAR(50) PRIMARY KEY,
            user_id VARCHAR(50),
            status VARCHAR(20),
            issue_type VARCHAR(50),
            messages JSONB,
            created_at TIMESTAMP,
            updated_at TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS raw_data.moderation_queue (
            review_id VARCHAR(50) PRIMARY KEY,
            user_id VARCHAR(50),
            product_id VARCHAR(50),
            review_text TEXT,
            rating INTEGER,
            moderation_status VARCHAR(20),
            flags JSONB,
            submitted_at TIMESTAMP
        );
    """)
    print("Tables created")

def replicate_sessions():
    mongo_client = MongoClient(MONGO_URI)
    sessions = list(mongo_client.source_db.user_sessions.find({}))
    mongo_client.close()
    
    for s in sessions:
        s.pop('_id', None)
        s['pages_visited'] = json.dumps(s.get('pages_visited', []))
        s['actions'] = json.dumps(s.get('actions', []))
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cur = conn.cursor()
    
    for s in sessions:
        cur.execute("""
            INSERT INTO raw_data.user_sessions 
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (session_id) DO NOTHING
        """, (
            s['session_id'], s['user_id'], 
            s['start_time'], s['end_time'],
            s['pages_visited'], s['device'], s['actions']
        ))
    
    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(sessions)} sessions")

def replicate_tickets():
    mongo_client = MongoClient(MONGO_URI)
    tickets = list(mongo_client.source_db.support_tickets.find({}))
    mongo_client.close()
    
    for t in tickets:
        t.pop('_id', None)
        t['messages'] = json.dumps(t.get('messages', []))
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cur = conn.cursor()
    
    for t in tickets:
        cur.execute("""
            INSERT INTO raw_data.support_tickets 
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticket_id) DO NOTHING
        """, (
            t['ticket_id'], t['user_id'], t['status'],
            t['issue_type'], t['messages'], t['created_at'], t['updated_at']
        ))
    
    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(tickets)} tickets")

def replicate_reviews():
    mongo_client = MongoClient(MONGO_URI)
    reviews = list(mongo_client.source_db.moderation_queue.find({}))
    mongo_client.close()
    
    for r in reviews:
        r.pop('_id', None)
        r['flags'] = json.dumps(r.get('flags', []))
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cur = conn.cursor()
    
    for r in reviews:
        cur.execute("""
            INSERT INTO raw_data.moderation_queue 
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (review_id) DO NOTHING
        """, (
            r['review_id'], r['user_id'], r['product_id'],
            r['review_text'], r['rating'], r['moderation_status'],
            r['flags'], r['submitted_at']
        ))
    
    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(reviews)} reviews")

with DAG(
    '02_replication',
    start_date=datetime(2024, 1, 1),
    schedule_interval='*/30 * * * *',
    catchup=False
) as dag:
    
    create = PythonOperator(task_id='create_tables', python_callable=create_tables)
    sessions = PythonOperator(task_id='replicate_sessions', python_callable=replicate_sessions)
    tickets = PythonOperator(task_id='replicate_tickets', python_callable=replicate_tickets)
    reviews = PythonOperator(task_id='replicate_reviews', python_callable=replicate_reviews)
    
    create >> [sessions, tickets, reviews]