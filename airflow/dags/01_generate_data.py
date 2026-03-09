from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random
from pymongo import MongoClient
import uuid

MONGO_URI = 'mongodb://mongo:27017/'
DB_NAME = 'source_db'

def generate_data():
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    
    db.user_sessions.delete_many({})
    db.support_tickets.delete_many({})
    db.moderation_queue.delete_many({})
    
    sessions = []
    devices = ['mobile', 'desktop', 'tablet']
    pages = ['/home', '/products', '/cart', '/profile', '/support']
    actions_pool = ['login', 'logout', 'view', 'add_to_cart', 'search']
    
    for i in range(50):
        session = {
            "session_id": f"sess_{i:03d}",
            "user_id": f"user_{random.randint(1, 20):03d}",
            "start_time": (datetime.now() - timedelta(days=random.randint(0, 30))).isoformat(),
            "end_time": (datetime.now() - timedelta(days=random.randint(0, 30), hours=random.randint(1, 5))).isoformat(),
            "pages_visited": random.sample(pages, random.randint(2, 4)),
            "device": random.choice(devices),
            "actions": random.sample(actions_pool, random.randint(1, 3))
        }
        sessions.append(session)
    
    db.user_sessions.insert_many(sessions)
    print(f"Loaded {len(sessions)} sessions")
    
    tickets = []
    statuses = ['open', 'in_progress', 'resolved', 'closed']
    issue_types = ['payment', 'technical', 'account', 'product']
    
    for i in range(20):
        created = datetime.now() - timedelta(days=random.randint(0, 20))
        updated = created + timedelta(days=random.randint(0, 5))
        
        ticket = {
            "ticket_id": f"ticket_{i:03d}",
            "user_id": f"user_{random.randint(1, 20):03d}",
            "status": random.choice(statuses),
            "issue_type": random.choice(issue_types),
            "messages": [
                {"sender": "user", "message": "Problem with order", "timestamp": created.isoformat()},
                {"sender": "support", "message": "Helping to solve", "timestamp": updated.isoformat()}
            ],
            "created_at": created.isoformat(),
            "updated_at": updated.isoformat()
        }
        tickets.append(ticket)
    
    db.support_tickets.insert_many(tickets)
    print(f"Loaded {len(tickets)} tickets")
    
    reviews = []
    statuses = ['pending', 'approved', 'rejected']
    
    for i in range(30):
        review = {
            "review_id": f"rev_{i:03d}",
            "user_id": f"user_{random.randint(1, 20):03d}",
            "product_id": f"prod_{random.randint(100, 999)}",
            "review_text": random.choice(["Great!", "Normal", "Bad", "Awesome!"]),
            "rating": random.randint(1, 5),
            "moderation_status": random.choice(statuses),
            "flags": random.sample(['spam', 'offensive'], random.randint(0, 1)),
            "submitted_at": (datetime.now() - timedelta(days=random.randint(0, 15))).isoformat()
        }
        reviews.append(review)
    
    db.moderation_queue.insert_many(reviews)
    print(f"Loaded {len(reviews)} reviews")
    
    client.close()
    print("Done!")

with DAG(
    '01_generate_data',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@once',
    catchup=False
) as dag:
    
    task = PythonOperator(
        task_id='generate_mongo_data',
        python_callable=generate_data
    )