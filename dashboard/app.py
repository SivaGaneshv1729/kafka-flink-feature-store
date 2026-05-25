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

@st.cache_resource
def get_global_store():
    return {"store": {}, "metrics": {"messages_received": 0}}

global_data = get_global_store()

def kafka_consumer_thread():
    while True:
        try:
            consumer = KafkaConsumer(
                'feature-store',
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
    if entity_id_input in store:
        df = pd.DataFrame.from_dict(store[entity_id_input], orient='index')
        features_placeholder.dataframe(df)
    else:
        features_placeholder.info("No data found for this entity yet. Wait for Flink to compute and publish.")
        
    with metrics_placeholder.container():
        st.write(f"**Total Feature Updates Received:** {global_data['metrics']['messages_received']}")
        
        now = datetime.now(timezone.utc)
        freshness_data = []
        for eid, feats in store.items():
            for fname, f_data in feats.items():
                if 'received_at' in f_data:
                    # Clean up 'Z' if present for parsing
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
