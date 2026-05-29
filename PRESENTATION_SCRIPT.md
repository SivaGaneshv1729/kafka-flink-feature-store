# Video Presentation Script: Real-Time ML Feature Engineering Pipeline

## Scene 1: Introduction (0:00 - 0:30)
**Visual:** Screen recording of the Streamlit dashboard showing real-time feature updates.
**Audio (Speaker):** 
"In modern machine learning, features like engagement rates or user affinity can't afford to be hours old. They need to be calculated as events happen. Today, I'm presenting a robust, real-time feature engineering pipeline built with Apache Kafka, Apache Flink, and Streamlit. This system processes high-velocity user event streams to generate ML-ready features with millisecond latency."

## Scene 2: The Architecture (0:30 - 1:15)
**Visual:** Diagram showing User Events -> Kafka -> Flink Job -> Feature Store (Kafka) -> Dashboard.
**Audio (Speaker):** 
"Our architecture is built for scale and reliability. 
- First, we have a **Python Producer** that simulates thousands of user interactions, including views, clicks, and likes.
- These events are ingested into **Apache Kafka**, acting as our resilient message backbone.
- The heart of the pipeline is our **Apache Flink Job**. It performs complex event-time processing, including sliding and tumbling windows, and even joins events with slowly changing content metadata using Temporal Joins.
- Finally, the computed features are sinked back into a Kafka-based **Feature Store**, where they are served to a **Streamlit Dashboard** for real-time observability."

## Scene 3: Handling Event Time and Simulations (1:15 - 2:00)
**Visual:** Code snippet of the Flink SQL `WATERMARK` definition and the accelerated time logic in `producer/main.py`.
**Audio (Speaker):** 
"One of the unique challenges we solved was handling **Accelerated Event Time**. To test the system effectively, we run a 100x speed simulation. This requires precise synchronization of watermarks across multiple streams. We implemented a heartbeat mechanism and custom watermark strategies in Flink SQL to ensure that even with late-arriving events—which we deliberately inject—the pipeline remains accurate and windows close reliably. This ensures our `engagement_rate` and `avg_dwell_time` metrics are always consistent with the actual simulation time."

## Scene 4: Advanced Features & Robustness (2:00 - 2:45)
**Visual:** Screen recording of the Flink Web UI showing the running job graph.
**Audio (Speaker):** 
"We didn't just build a prototype; we built a robust system. 
- We unified our Flink infrastructure using a custom Docker image that bundles all Python dependencies and Kafka connectors.
- We eliminated hardcoded configurations, making the entire stack deployable via environment variables.
- And we implemented advanced Flink SQL features like **Temporal Tables** to enrich user events with the latest content category metadata, enabling features like `category_affinity_score`."

## Scene 5: Demonstration (2:45 - 3:30)
**Visual:** Live demo of the dashboard. Toggling between `user_123` and `content_456`.
**Audio (Speaker):** 
"As you can see on the dashboard, we are receiving real-time updates. We can track the freshness of our features—how many seconds ago they were computed. We also have operational metrics monitoring the pipeline's health, showing exactly how many events have been processed and the timestamp of the last seen event. This level of transparency is critical for maintaining ML model performance in production."

## Scene 6: Conclusion (3:30 - 4:00)
**Visual:** GitHub repository page or a 'Thank You' slide.
**Audio (Speaker):** 
"This pipeline demonstrates how to bridge the gap between raw data streams and actionable ML features. By leveraging Flink's powerful event-time processing and Kafka's scalability, we've created a foundation for high-performance, real-time machine learning applications. Thanks for watching!"
