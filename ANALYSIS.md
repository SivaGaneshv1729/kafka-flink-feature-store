# Pipeline Analysis

## Batch vs. Streaming Divergence

When comparing the feature values produced by the real-time Flink streaming pipeline against a static batch job (e.g., in pandas/Spark) running over the same dataset, several divergences can be observed:

1. **Windowing Semantics and Edge Cases**: 
   - A batch job typically calculates aggregates over the entire dataset at once (or daily chunks), ignoring the precise sliding or tumbling boundaries in real-time.
   - The streaming pipeline enforces strict 1-hour tumbling or 15-minute sliding windows based on event time. An event that occurs at 10:59:59 is included in the 10:00-11:00 window, while one at 11:00:01 goes to the next.

2. **Late Data Dropping**:
   - In batch processing, all data is available simultaneously, so "late" data doesn't exist. All events are naturally sorted by timestamp.
   - In the streaming pipeline, the watermark allows for 30 seconds of bounded out-of-orderness. Events that are more than 30 seconds late (which our producer generates intentionally) may be dropped by Flink if the window has already been evaluated and closed.

**Implications for ML Models**:
Models trained strictly on batch-computed features might encounter feature distribution shifts when served real-time features. The real-time features are inherently an approximation due to dropped late events and windowing constraints. This means that features in real-time might slightly underestimate counts or averages if a significant volume of data is late.

## Late Event Handling

The pipeline utilizes Flink's `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`.

**Evidence of Handling**:
- Our Python data producer generates ~5% of user events with timestamps deliberately shifted into the past by 35 to 90 seconds relative to the simulation's event-time clock.
- When Flink reads these events, it compares their timestamps against the current watermark. 
- Events that are delayed by 35+ seconds often fall *behind* the current watermark (which trails the maximum seen timestamp by 30 seconds).
- Because the tumbling and sliding windows use event time, if the watermark passes the end of a window (e.g., the 1-hour mark), Flink evaluates the window and emits the result. Any events arriving after this evaluation belonging to the closed window are discarded.
- In the dashboard metrics, Flink writes late-event estimates into the `pipeline-metrics` Kafka topic, and the dashboard displays `Late Events Dropped` and `Watermark Lag` in near real time. This provides concrete evidence that out-of-order events are being identified by the event-time pipeline.

If an event was even later (e.g., 5 minutes late), it would be confidently dropped for any window that had already closed.
