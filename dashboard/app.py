import streamlit as st
import threading
import json
import time
from datetime import datetime, timezone
import pandas as pd
from kafka import KafkaConsumer
import os

st.set_page_config(page_title="Feature Store Dashboard", layout="wide")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
FEATURE_STORE_TOPIC = os.environ.get('KAFKA_TOPIC_FEATURE_STORE', 'feature-store')
PIPELINE_METRICS_TOPIC = os.environ.get('KAFKA_TOPIC_PIPELINE_METRICS', 'pipeline-metrics')

@st.cache_resource
def get_global_store():
    return {
        "store": {},
        "metrics": {
            "messages_received": 0,
            "late_events_dropped": None,
            "watermark_lag_seconds": None,
            "last_metric_update": None,
        }
    }

global_data = get_global_store()

def kafka_consumer_thread():
    while True:
        try:
            consumer = KafkaConsumer(
                FEATURE_STORE_TOPIC,
                PIPELINE_METRICS_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                auto_offset_reset='earliest',
                group_id='dashboard-group'
            )
            print("Dashboard connected to Kafka.")
            break
        except Exception:
            time.sleep(5)

    for message in consumer:
        if message.value:
            if message.topic == FEATURE_STORE_TOPIC:
                global_data["metrics"]["messages_received"] += 1
                val = message.value
                entity_id = val.get('entity_id')
                feature_name = val.get('feature_name')
                if entity_id and feature_name:
                    if entity_id not in global_data["store"]:
                        global_data["store"][entity_id] = {}
                    global_data["store"][entity_id][feature_name] = {
                        'value': val.get('feature_value'),
                        'computed_at': val.get('computed_at'),
                        'received_at': datetime.now(timezone.utc).isoformat()
                    }
            elif message.topic == PIPELINE_METRICS_TOPIC:
                val = message.value
                metric_name = val.get('metric_name')
                if metric_name:
                    global_data["metrics"][metric_name] = val.get('metric_value')
                    global_data["metrics"]["last_metric_update"] = val.get('computed_at')

@st.cache_resource
def start_thread():
    thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    thread.start()
    return thread

start_thread()

st.title("Real-Time ML Feature Pipeline Dashboard")
st.header("Entity Viewer")
entity_id_input = st.text_input("Enter Entity ID (e.g., user_123 or content_456):", "user_123")

col1, col2 = st.columns(2)
with col1:
    st.subheader("Entity Features")
    features_placeholder = st.empty()

with col2:
    st.subheader("Pipeline Metrics")
    metrics_placeholder = st.empty()

auto_refresh = st.checkbox("Auto-refresh every 2 seconds", value=True)

def update_ui():
    store = global_data["store"]
    matching_keys = [key for key in store.keys() if entity_id_input in key] if entity_id_input else []
    if matching_keys:
        rows = []
        for key in matching_keys:
            for feature, f_data in store[key].items():
                rows.append({
                    "entity_id": key,
                    "feature_name": feature,
                    "feature_value": f_data.get('value'),
                    "computed_at": f_data.get('computed_at')
                })
        features_placeholder.dataframe(pd.DataFrame(rows))
    else:
        features_placeholder.info("No data found for this entity yet. Wait for Flink to compute and publish.")

    with metrics_placeholder.container():
        st.write(f"**Total Feature Updates Received:** {global_data['metrics']['messages_received']}")
        st.write(f"**Events Processed (last min):** {global_data['metrics'].get('events_processed', 'N/A')}")
        st.write(f"**Last Event Timestamp:** {global_data['metrics'].get('last_event_timestamp', 'N/A')}")
        st.write(f"**Last Metric Update:** {global_data['metrics'].get('last_metric_update', 'N/A')}")

        now = datetime.now(timezone.utc)
        freshness_data = []
        for eid, feats in store.items():
            for fname, f_data in feats.items():
                if 'received_at' in f_data:
                    dt_str = f_data['received_at'].replace('Z', '+00:00')
                    try:
                        received_dt = datetime.fromisoformat(dt_str)
                        age_seconds = (now - received_dt).total_seconds()
                        freshness_data.append({
                            "Entity": eid,
                            "Feature": fname,
                            "Freshness (seconds ago)": round(age_seconds, 1)
                        })
                    except Exception:
                        pass

        if freshness_data:
            freshness_df = pd.DataFrame(freshness_data).sort_values("Freshness (seconds ago)").head(10)
            st.write("**Recent Feature Freshness (Top 10):**")
            st.dataframe(freshness_df)
        else:
            st.write("No freshness data yet.")

update_ui()

if auto_refresh:
    time.sleep(2)
    st.rerun()
