# Design Document: Real-Time Fraud Detection System

## 1. Problem Statement
Traditional batch-based fraud detection systems suffer from "staleness"—they take hours or days to retrain on new fraud patterns. In a fast-moving adversarial environment, we need a system that learns *instantly* from every confirmed fraud case.

## 2. Architecture Decisions

### Why Online Learning (River)?
- **Latency**: No need to wait for batch retraining. The model updates immediately after labeling.
- **Resource Efficiency**: Online models processing one event at a time have constant memory footprint, unlike batch models that need all data in RAM/Disk.
- **Adaptability**: Ideally suited for non-stationary data where fraud patterns shift (Concept Drift).

### Why DuckDB?
- **Speed**: In-process OLAP database, extremely fast for appending analytical data.
- **Simplicity**: No separate database server required; single file `fraud.db`.
- **SQL Support**: Allows complex offline queries on the stored JSON features.

### Why Kafka?
- **Decoupling**: Separates the high-throughput generator from the compute-intensive processor.
- **Backpressure**: Allows the processor to lag slightly without losing data during spikes.
- **Persistence**: Replayability of the transaction stream for debugging.

## 3. Data Flow
1. **Event**: `{"user_id": "u1", "amount": 500, "timestamp": "..."}`
2. **Feature Engineering**:
    - Fetch state for `u1`.
    - Update sliding windows (remove old events).
    - Calculate `velocity`, `avg_amount`.
    - *Crucial*: Do not use current event in aggregation until AFTER features are generated to prevent leakage.
3. **Inference**: `Model.predict_one(features) -> 0.85`
4. **Learning**:
    - `Model.learn_one(features, label)`
    - This architecture assumes the label is available immediately (simulated). In prod, we would join labels from a separate topic.
5. **Drift Detection**:
    - `ADWIN` monitors the binary error stream.
    - If error rate significantly increases, it flags drift.

## 4. Trade-offs & Limitations
- **State Management**: Currently calculating features in-memory. If the process crashes, window state is lost. *Solution for Scale*: Use Redis or Flink Managed State.
- **Label Delay**: We simulate immediate labels. Real fraud labels come days later (chargebacks). *Mitigation*: Use "delayed feedback" models or semi-supervised learning.
- **Single Threaded**: The consumer runs in a single process. *Scaling*: Partition Kafka topic and run multiple consumer instances (consumer group).

## 5. Drift Handling Strategy
When drift is detected:
1. **Logged**: A counter `drift_events_total` is incremented.
2. **Alerting**: Prometheus would trigger a PagerDuty alert.
3. **Adaptation**: The online model inherently adapts as it sees new samples. A hard reset is optional but often risky; gradual adaptation is preferred for "sudden" drift in fraud.
