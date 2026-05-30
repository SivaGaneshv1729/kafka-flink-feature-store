# Real-Time ML Feature Engineering Pipeline

![Architecture](https://img.shields.io/badge/Architecture-Streaming-blue)
![Python](https://img.shields.io/badge/Python-3.10-blue)
![Flink](https://img.shields.io/badge/Apache%20Flink-1.17-orange)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.4.0-black)

A complete end-to-end real-time feature engineering pipeline designed for low-latency ML model serving and observability. This system leverages **Apache Flink** for stream processing, **Apache Kafka** as the backbone, and **Streamlit** for real-time monitoring.

---

## 🏗️ System Architecture

The following diagram illustrates the end-to-end flow of data from simulation to visualization:

```mermaid
graph TD
    subgraph "Data Generation"
        P[Python Producer]
    end

    subgraph "Messaging Backbone (Kafka)"
        UE[user-events topic]
        CM[content-metadata topic]
        FS[feature-store topic]
        PM[pipeline-metrics topic]
    end

    subgraph "Stream Processing (Apache Flink)"
        FJ[PyFlink Job]
    end

    subgraph "Observability"
        D[Streamlit Dashboard]
    end

    P -->|Simulation + Late Events| UE
    P -->|Lookup Data| CM
    UE -->|Event Time Stream| FJ
    CM -->|Temporal Table| FJ
    FJ -->|Windowed Aggregates| FS
    FJ -->|Health & Lag| PM
    FS -->|Consume Features| D
    PM -->|Consume Metrics| D
    UE -->|Raw Feed| D
```

---

## 🌊 Data Processing Pipeline

The PyFlink job implements complex event-time processing, including temporal joins and multiple windowing strategies:

```mermaid
flowchart LR
    subgraph Sources
        S1[user-events]
        S2[content-metadata]
    end

    subgraph Transformations
        direction TB
        T1[Watermark Assignment]
        T2[Temporal Join]
        T3[Tumbling Window - 1h]
        T4[Sliding Window - 15m/5m]
    end

    subgraph Sinks
        K1[feature-store]
        K2[pipeline-metrics]
    end

    S1 --> T1
    T1 --> T3
    T1 --> T4
    T1 --> T2
    S2 --> T2
    
    T3 -->|click_rate| K1
    T3 -->|avg_dwell_time| K1
    T4 -->|engagement_rate| K1
    T2 -->|category_affinity| K1
    
    T1 -->|events_processed| K2
```

---

## 🚀 Key Features

### 1. Real-Time Feature Computation
- **Click Rate**: Percentage of 'click' events relative to total events per user in a 1-hour tumbling window.
- **Average Dwell Time**: Mean time spent (ms) per user in a 1-hour tumbling window.
- **Engagement Rate**: Ratio of (likes + shares) to views per content ID in a 15-minute sliding window (updated every 5 minutes).
- **Category Affinity**: Multi-dimensional score joining user events with content metadata categories in a 1-hour tumbling window.

### 2. Robust Stream Handling
- **Event-Time Processing**: All calculations use the `timestamp` field embedded in the event, not the ingestion time.
- **Watermarking**: Handles out-of-order events using a 30-second bounded out-of-orderness strategy.
- **Late Event Handling**: Deliberately simulates late data (35-90s delay) to test pipeline resilience. Late events falling outside the watermark are identified and dropped to maintain window integrity.
- **Temporal Joins**: Uses Flink's Temporal Table Join to enrich user events with the latest available content metadata.

### 3. Observability Dashboard
- **Entity Lookup**: Inspect feature values for specific users or content items in real-time.
- **Pipeline Health**: Monitor "Events Processed", "Last Event Seen", and "Watermark Lag".
- **Late Event Detection**: Real-time counters for dropped events.

---

## 🛠️ Components

### [Producer](./producer/)
A Python service that simulates realistic user behavior.
- Generates `view`, `click`, `like`, and `share` events.
- Simulates 5% "late" data to stress-test the watermarking logic.
- Maintains a simulation clock that can run faster than real-time.

### [Flink Job](./flink_job/)
The heart of the pipeline using **PyFlink (Table API)**.
- Defined as a SQL-like declaration of streams and tables.
- Uses `upsert-kafka` connectors for stateful sinks (ensures exactly-once-like semantics for feature updates).
- Runs on a TaskManager with configured slots for parallel execution.

### [Dashboard](./dashboard/)
A **Streamlit** application for human-in-the-loop monitoring.
- Connects directly to Kafka topics.
- Provides a live view of the `feature-store` and `pipeline-metrics`.

---

## 🏁 Getting Started

### Prerequisites
- Docker and Docker Compose
- 4GB+ RAM allocated to Docker

### Run the Pipeline
1. **Clone the repository** and navigate to the root.
2. **Start all services**:
   ```bash
   docker compose up --build -d
   ```
3. **Verify Startup**:
   Wait ~30 seconds for Flink to initialize the job.
   ```bash
   docker compose ps
   ```
4. **Access the Dashboard**:
   - Streamlit Dashboard: [http://localhost:8501](http://localhost:8501)
   - Flink JobManager UI: [http://localhost:8081](http://localhost:8081)

---

## 📊 Environment Configuration

The following variables in `docker-compose.yml` control the simulation:
| Variable | Description | Default |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka connection string | `kafka:29092` |
| `TEST_USER_ID` | Primary user for dashboard tracking | `user_123` |
| `TEST_CONTENT_ID` | Primary content for dashboard tracking | `content_456` |

---

## 📝 Analysis & Design
For a deep dive into the engineering decisions, including:
- Batch vs. Streaming divergence
- Watermark strategy details
- Late data handling evidence

See the [ANALYSIS.md](./ANALYSIS.md) file.
