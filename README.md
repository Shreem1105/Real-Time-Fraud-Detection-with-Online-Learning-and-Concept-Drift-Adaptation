# Local Streaming Fraud Detection System

A production-grade, local-only streaming fraud detection system built with Python, Kafka, and River.

## Overview

This system processes credit card transactions in real-time to detect fraudulent activity. It uses online machine learning to adapt to new fraud patterns on the fly and includes concept drift detection to alert when the underlying data distribution changes.

### Key Features
- **Real-time Ingestion**: Kafka-based streaming pipeline.
- **Online Learning**: Updates the model with every single transaction (River).
- **Concept Drift**: Detects changes in fraud patterns using ADWIN.
- **Stateful Features**: Computes sliding window aggregations (e.g., velocity, average amount).
- **Monitoring**: Exposes Prometheus metrics for latency, drift, and accuracy.
- **Storage**: Persists all predictions and features to DuckDB for offline analysis.

## Architecture

![Architecture](https://mermaid.ink/img/pako:eNptkU1vwyAMhv8K8mnVqg_bbZdNut122m3KwQkhCQuBIiZVqvz3OaF006ocJPj5eX2Mj8BFKwEDfqzt4Wp0B3_cKmh2--OB_GqNVWjAtYXGwl9_A8Jat4a9M16j9Q46a1E5_65WqK1F74y1qJ3BqH_oHMZqjXpnUP_QOozVGu2dQX_QOozVGvXOYLzQOozVGvXO4J3QOozVGvXO4J3QOozVGvXOYP7QOozVGvXOQG5yDiM5n5H8yTmcynk_lPM5_k_O4XQu55Nyzuf0PzmHy7mcL8o5X9L_5Bwu53K-Kud8Tf-Tc7icy3mknPMjfc85XM7lfFW_q19x_7u7_wD_26j9)

1. **Producer**: Generates synthetic transactions with injectable drift.
2. **Kafka**: Buffers events.
3. **Consumer**:
    - Engineers features (e.g., `amount_last_1h`).
    - Predicts fraud score (0-1).
    - Updates online model (Logistic Regression).
    - Checks for drift (ADWIN).
4. **DuckDB**: Stores history.
5. **Prometheus**: Scrapes metrics.

## Setup & Running

### Prerequisites
1. **Python 3.10+**
2. **Docker Desktop** (running)

### Installation
```bash
cd fraud_detection
pip install -r requirements.txt
```

### Running the System
1. **Start Kafka (Redpanda)**:
   ```bash
   docker-compose up -d
   ```
   Wait a few seconds for it to start.

2. **Run the Application**:
   ```bash
   python -m fraud_detection.scripts.run_all
   ```

   *Note: To run in "Local Mock Mode" (no Docker required), use `python -m fraud_detection.scripts.run_all --local`*

- **Metrics**: Visit `http://localhost:8000/metrics`
- **Drift**: Watch console output.

## Directory Structure
- `event_generator/`: Synthetic data producer.
- `streaming/`: Kafka consumer and main processing loop.
- `features/`: Stateful feature engineering logic.
- `model/`: River online model wrapper.
- `drift/`: Concept drift detection logic.
- `metrics/`: Prometheus instrumentation.
- `storage/`: DuckDB persistence.
- `scripts/`: Implementation of `run_all.py`.
