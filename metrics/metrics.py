import time
from prometheus_client import start_http_server, Summary, Counter, Gauge

# --- Metrics Definitions ---

# Latency
END_TO_END_LATENCY = Summary('end_to_end_latency_seconds', 'Time taken from event generation to prediction')
PROCESSING_LATENCY = Summary('processing_latency_seconds', 'Time taken for feature engineering + prediction')

# Throughput
EVENTS_PROCESSED = Counter('events_processed_total', 'Total number of events processed')

# Model Performance
FRAUD_DETECTED = Counter('fraud_detected_total', 'Total number of transactions predicted as fraud')
TRUE_POSITIVES = Counter('true_positives_total', 'Correctly identified fraud')
FALSE_POSITIVES = Counter('false_positives_total', 'Normal transaction flagged as fraud')
FALSE_NEGATIVES = Counter('false_negatives_total', 'Fraud transaction missed')
TRUE_NEGATIVES = Counter('true_negatives_total', 'Correctly identified normal')

# Drift
DRIFT_EVENTS = Counter('drift_events_total', 'Number of concept drift events detected')
MODEL_UPDATES = Counter('model_updates_total', 'Number of times the online model was updated')

# Current Model State
CURRENT_ACCURACY = Gauge('current_rolling_accuracy', 'Current accuracy of the model (windowed)')
PREDICTION_CONFIDENCE = Summary('prediction_confidence', 'Confidence score of predictions')

def start_metrics_server(port=8000):
    """Starts the Prometheus metrics server."""
    start_http_server(port)
    print(f"Metrics server started on port {port}")
