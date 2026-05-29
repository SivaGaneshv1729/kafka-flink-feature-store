import time
import os
import json
import random
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
USER_EVENTS_TOPIC = os.environ.get('KAFKA_TOPIC_USER_EVENTS', 'user-events')
CONTENT_METADATA_TOPIC = os.environ.get('KAFKA_TOPIC_CONTENT_METADATA', 'content-metadata')
FEATURE_STORE_TOPIC = os.environ.get('KAFKA_TOPIC_FEATURE_STORE', 'feature-store')
PIPELINE_METRICS_TOPIC = os.environ.get('KAFKA_TOPIC_PIPELINE_METRICS', 'pipeline-metrics')
TEST_USER_ID = os.environ.get('TEST_USER_ID', 'user_123')
TEST_CONTENT_ID = os.environ.get('TEST_CONTENT_ID', 'content_456')

def create_topics():
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, client_id='init-client')
    existing_topics = admin_client.list_topics()
    
    topics_to_create = []
    if USER_EVENTS_TOPIC not in existing_topics:
        topics_to_create.append(NewTopic(name=USER_EVENTS_TOPIC, num_partitions=3, replication_factor=1))

    if CONTENT_METADATA_TOPIC not in existing_topics:
        topics_to_create.append(NewTopic(name=CONTENT_METADATA_TOPIC, num_partitions=1, replication_factor=1, topic_configs={'cleanup.policy': 'compact'}))

    if FEATURE_STORE_TOPIC not in existing_topics:
        topics_to_create.append(NewTopic(name=FEATURE_STORE_TOPIC, num_partitions=1, replication_factor=1, topic_configs={'cleanup.policy': 'compact'}))

    if PIPELINE_METRICS_TOPIC not in existing_topics:
        topics_to_create.append(NewTopic(name=PIPELINE_METRICS_TOPIC, num_partitions=1, replication_factor=1))

    if topics_to_create:
        admin_client.create_topics(new_topics=topics_to_create, validate_only=False)
        print(f"Created topics: {[t.name for t in topics_to_create]}")

def populate_metadata(producer, sim_time):
    metadata = [
        {
            "content_id": TEST_CONTENT_ID,
            "category": "sci-fi",
            "creator_id": "creator_1",
            "publish_timestamp": (sim_time - timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ'),
            "timestamp": sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')
        },
        {
            "content_id": "content_1",
            "category": "news",
            "creator_id": "creator_2",
            "publish_timestamp": (sim_time - timedelta(hours=2)).strftime('%Y-%m-%dT%H:%M:%SZ'),
            "timestamp": sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')
        },
        {
            "content_id": "content_2",
            "category": "comedy",
            "creator_id": "creator_1",
            "publish_timestamp": (sim_time - timedelta(days=5)).strftime('%Y-%m-%dT%H:%M:%SZ'),
            "timestamp": sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')
        },
    ]
    for m in metadata:
        producer.send(CONTENT_METADATA_TOPIC, key=m['content_id'], value=m, timestamp_ms=int(sim_time.timestamp() * 1000))
    producer.flush()
    print("Metadata populated")

# Get user and content pools from environment or use defaults
USER_POOL = os.environ.get('USER_POOL', f"{TEST_USER_ID},user_001,user_002,user_003").split(',')
CONTENT_POOL = os.environ.get('CONTENT_POOL', f"{TEST_CONTENT_ID},content_1,content_2").split(',')

def generate_event(sim_time):
    # Requirement: 5% of user-events must be between 35 and 90 seconds in the past
    is_late = random.random() < 0.05
    if is_late:
        event_time = sim_time - timedelta(seconds=random.randint(35, 90))
    else:
        event_time = sim_time
        
    user_id = random.choice(USER_POOL)
    content_id = random.choice(CONTENT_POOL)
    
    # Simple logic to skew event types
    event_type = random.choices(["view", "click", "like", "share"], weights=[60, 25, 10, 5])[0]
    
    return {
        "user_id": user_id,
        "content_id": content_id,
        "event_type": event_type,
        "dwell_time_ms": random.randint(1000, 120000),
        "timestamp": event_time.strftime('%Y-%m-%dT%H:%M:%SZ')
    }, event_time

def main():
    print(f"Waiting for Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    # Add a retry loop for Kafka initialization
    max_retries = 10
    for i in range(max_retries):
        try:
            create_topics()
            break
        except Exception as e:
            print(f"Attempt {i+1}/{max_retries} failed to connect to Kafka: {e}. Retrying in 5s...")
            time.sleep(5)
            
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode('utf-8') if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    sim_time = datetime.now(timezone.utc)
    populate_metadata(producer, sim_time)
    
    print(f"Simulation started at event time: {sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')}")
    
    loop_count = 0
    try:
        while True:
            for _ in range(random.randint(5, 15)):
                event, event_time = generate_event(sim_time)
                producer.send(USER_EVENTS_TOPIC, key=event['user_id'], value=event, timestamp_ms=int(event_time.timestamp() * 1000))

            # Send heartbeat to metadata topic every 10 loops to advance its watermark
            if loop_count % 10 == 0:
                heartbeat = {
                    "content_id": "heartbeat",
                    "category": "internal",
                    "timestamp": sim_time.strftime('%Y-%m-%dT%H:%M:%SZ')
                }
                producer.send(CONTENT_METADATA_TOPIC, key=heartbeat['content_id'], value=heartbeat, timestamp_ms=int(sim_time.timestamp() * 1000))
                producer.flush() # Flush heartbeats to ensure watermark advances

            # Accelerated time: advance simulation time by 10 seconds per loop
            sim_time += timedelta(seconds=10)
            loop_count += 1
            time.sleep(0.05) # Twice as fast loop
            
    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()

if __name__ == '__main__':
    main()
