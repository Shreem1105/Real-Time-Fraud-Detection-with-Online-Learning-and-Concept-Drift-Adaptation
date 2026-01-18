import json
import time
import logging
from fraud_detection.streaming.stream_connector import StreamConsumer
from fraud_detection.features.feature_engineering import FeatureEngineer
from fraud_detection.model.online_model import OnlineFraudModel
from fraud_detection.drift.drift_detector import DriftDetector
from fraud_detection.storage.storage import StorageAgent
from fraud_detection.metrics import metrics

# Configure Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class TransactionProcessor:
    def __init__(self, mode='kafka', topic='transactions', bootstrap_servers=None, local_queue=None):
        if bootstrap_servers is None:
             import os
             bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.consumer = StreamConsumer(mode, topic, bootstrap_servers, local_queue)
        self.feature_engineer = FeatureEngineer()
        self.model = OnlineFraudModel()
        self.drift_detector = DriftDetector()
        self.storage = StorageAgent()
        
    def process_stream(self):
        logger.info(f"Starting Stream Processor (Mode: {self.consumer.mode})...")
        
        try:
            for message in self.consumer:
                start_time = time.time()
                event = message.value
                
                # 1. Feature Engineering
                features = self.feature_engineer.process_event(event)
                
                # 2. Prediction (Before Label)
                prob_fraud = self.model.predict_one(features)
                prediction = 1 if prob_fraud > 0.5 else 0
                
                # 3. Reveal Label (Simulation of Ground Truth arrival)
                # In real-time systems, this might come minutes or days later.
                # Here we simulate immediate feedback for online learning.
                label = event.get('label')
                
                # 4. Update Model
                self.model.learn_one(features, label)
                
                # 5. Drift Detection
                # Error: 0 if correct, 1 if wrong
                error = abs(label - prediction)
                is_drift = self.drift_detector.update(error)
                
                if is_drift:
                    metrics.DRIFT_EVENTS.inc()
                    # Optional: Reset model on drift
                    # self.model.reset_model() 
                    # For this demo, we just log it and maybe decay weights (River handles this internally often)
                    
                # 6. Metrics Update
                processing_time = (time.time() - start_time) * 1000 # ms
                
                metrics.EVENTS_PROCESSED.inc()
                metrics.PROCESSING_LATENCY.observe(processing_time / 1000) # seconds
                metrics.PREDICTION_CONFIDENCE.observe(prob_fraud)
                
                if prediction == 1:
                    metrics.FRAUD_DETECTED.inc()
                    
                # Confusion Matrix
                if prediction == 1 and label == 1:
                    metrics.TRUE_POSITIVES.inc()
                elif prediction == 1 and label == 0:
                    metrics.FALSE_POSITIVES.inc()
                elif prediction == 0 and label == 1:
                    metrics.FALSE_NEGATIVES.inc()
                else:
                    metrics.TRUE_NEGATIVES.inc()

                # 7. Storage
                self.storage.save_prediction(
                    event, prediction, prob_fraud, is_drift, features, processing_time
                )
                
                if metrics.EVENTS_PROCESSED._value.get() % 100 == 0:
                     logger.info(f"Processed 100 events. Current AUC: {self.model.get_current_metric():.4f}")

        except KeyboardInterrupt:
            logger.info("Stopping processor.")
        finally:
            self.storage.close()
            self.consumer.close()

if __name__ == "__main__":
    processor = TransactionProcessor()
    processor.process_stream()
