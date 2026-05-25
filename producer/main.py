import time
import os
import json
import random
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Values required for evaluation
TEST_USER_ID = "user_123"
TEST_CONTENT_ID = "content_456"

def create_topics():
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, client_id='init-client')
        existing_topics = admin_client.list_topics()
        
        topics_to_create = []
        if 'user-events' not in existing_topics:
            topics_to_create.append(NewTopic(name='user-events', num_partitions=3, replication_factor=1))
        
        if 'content-metadata' not in existing_topics:
            topics_to_create.append(NewTopic(name='content-metadata', num_partitions=1, replication_factor=1, topic_configs={'cleanup.policy': 'compact'}))
            
        if 'feature-store' not in existing_topics:
            topics_to_create.append(NewTopic(name='feature-store', num_partitions=1, replication_factor=1, topic_configs={'cleanup.policy': 'compact'}))
            
        if topics_to_create:
            admin_client.create_topics(new_topics=topics_to_create, validate_only=False)
            print(f"Created topics: {[t.name for t in topics_to_create]}")
    except Exception as e:
        print(f"Error creating topics: {e}")

def populate_metadata(producer):
    base_time = datetime.now(timezone.utc)
    metadata = [
        {
            "content_id": TEST_CONTENT_ID,
            "category": "sci-fi",
            "creator_id": "creator_1",
            "publish_timestamp": (base_time - timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
        },
        {
            "content_id": "content_1",
            "category": "news",
            "creator_id": "creator_2",
            "publish_timestamp": (base_time - timedelta(hours=2)).strftime('%Y-%m-%dT%H:%M:%SZ')
        },
        {
            "content_id": "content_2",
            "category": "comedy",
            "creator_id": "creator_1",
            "publish_timestamp": (base_time - timedelta(days=5)).strftime('%Y-%m-%dT%H:%M:%SZ')
        },
    ]
    for m in metadata:
        producer.send('content-metadata', key=m['content_id'].encode('utf-8'), value=m)
    producer.flush()
    print("Metadata populated")

def generate_event(sim_time):
    # Requirement: 5% of user-events must be between 35 and 90 seconds in the past
    is_late = random.random() < 0.05
    if is_late:
        event_time = sim_time - timedelta(seconds=random.randint(35, 90))
    else:
        event_time = sim_time
        
    user_id = random.choice([TEST_USER_ID, "user_001", "user_002", "user_003"])
    content_id = random.choice([TEST_CONTENT_ID, "content_1", "content_2"])
    
    # Simple logic to skew event types
    event_type = random.choices(["view", "click", "like", "share"], weights=[60, 25, 10, 5])[0]
    
    return {
        "user_id": user_id,
        "content_id": content_id,
        "event_type": event_type,
        "dwell_time_ms": random.randint(1000, 120000),
        "timestamp": event_time.strftime('%Y-%m-%dT%H:%M:%SZ')
    }

def main():
    print(f"Waiting for Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    # Add a retry loop for Kafka initialization
    max_retries = 10
    for i in range(max_retries):
        try:
            create_topics()
            break
        except Exception:
            print(f"Attempt {i+1}/{max_retries} failed to connect to Kafka. Retrying in 5s...")
            time.sleep(5)
            
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    populate_metadata(producer)
    
    sim_time = datetime.now(timezone.utc)
    print(f"Simulation started at event time: {sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')}")
    
    try:
        while True:
            # Generate 2-8 events per iteration
            for _ in range(random.randint(2, 8)):
                event = generate_event(sim_time)
                producer.send('user-events', value=event)
            
            producer.flush()
            
            # Accelerated time: advance simulation time by 5 seconds
            # while only sleeping 0.1 seconds real time.
            # This means 1 real second = 50 simulated seconds.
            # 1 hour simulated time = 72 seconds real time.
            sim_time += timedelta(seconds=5)
            time.sleep(0.1)
            
    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()

if __name__ == '__main__':
    main()
