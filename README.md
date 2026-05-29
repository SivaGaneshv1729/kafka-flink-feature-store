# Real-Time ML Feature Engineering Pipeline

This repository implements a real-time feature engineering pipeline using Apache Kafka, Apache Flink, Docker Compose, and a Streamlit observability dashboard.

## Components

- `producer/`: Simulates user interactions and publishes events to Kafka.
- `flink_job/`: Contains the PyFlink job that computes real-time features and emits metrics.
- `dashboard/`: Streamlit dashboard that consumes feature output and pipeline metrics.
- `docker-compose.yml`: Orchestrates Zookeeper, Kafka, Flink, producer, and dashboard services.
- `ANALYSIS.md`: Contains the required report sections on streaming behavior and late event handling.
- `submission.json`: Provides the test user and content IDs used for evaluation.

## Run the pipeline

1. Open a terminal in the project root.
2. Build and start all services:

```bash
docker compose up --build -d
```

3. Monitor startup health:

```bash
docker compose ps
```

4. Open the dashboard at:

```text
http://localhost:8501
```

5. Enter the test user ID from `submission.json` (default: `user_123`) to inspect feature values.

## Evaluation details

- Kafka topics are created automatically on producer startup.
- `content-metadata` and `feature-store` are configured for compaction.
- `user-events` events include ISO 8601 timestamps and late events.
- Flink uses event time with a 30-second bounded out-of-orderness watermark.
- The pipeline computes:
  - `click_rate` and `avg_dwell_time` in 1-hour tumbling windows
  - `engagement_rate` in 15-minute sliding windows every 5 minutes
  - `category_affinity_score` via a stream-table join with content metadata
- The dashboard displays entity feature values, freshness metrics, and pipeline metrics.

## Notes

- If the dashboard or producer fails to connect at first, wait a few seconds and refresh.
- Use `docker compose logs -f <service>` to inspect runtime logs.
