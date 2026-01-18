import duckdb
import json
import logging
from datetime import datetime

import os

logger = logging.getLogger(__name__)

class StorageAgent:
    def __init__(self, db_path=None):
        self.db_path = db_path or os.getenv('DB_PATH', 'fraud.db')
        # Explicitly allow automatic access mode (READ_WRITE by default if possible)
        self.con = duckdb.connect(self.db_path, config={'access_mode': 'AUTOMATIC'})
        self._initialize_db()

    def _initialize_db(self):
        """Creates the predictions table if it doesn't exist."""
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS predictions (
                transaction_id VARCHAR,
                user_id VARCHAR,
                timestamp TIMESTAMP,
                amount DOUBLE,
                prediction DOUBLE,
                is_fraud BOOLEAN,
                confidence DOUBLE,
                drift_detected BOOLEAN,
                processing_time_ms DOUBLE,
                features JSON,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        logger.info(f"Connected to DuckDB at {self.db_path} and initialized table.")

    def save_prediction(self, event, prediction, confidence, is_drift, features, processing_time):
        """
        Saves the prediction details to DuckDB.
        
        Args:
            event (dict): The original event data.
            prediction (int): 0 or 1 (Fraud).
            confidence (float): Model confidence.
            is_drift (bool): Whether drift was detected.
            features (dict): The engineered features used for prediction.
            processing_time (float): Processing latency in ms.
        """
        query = """
            INSERT INTO predictions 
            (transaction_id, user_id, timestamp, amount, prediction, is_fraud, confidence, drift_detected, processing_time_ms, features)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        # Convert timestamp string to object if needed, or let DuckDB handle ISO strings
        try:
            self.con.execute(query, (
                event.get('transaction_id'),
                event.get('user_id'),
                event.get('timestamp'), # Assumes ISO string which DuckDB handles well
                event.get('amount'),
                prediction,
                bool(event.get('label')), # True label from event (for offline analysis)
                confidence,
                is_drift,
                processing_time,
                json.dumps(features)
            ))
        except Exception as e:
            logger.error(f"Failed to save prediction to DuckDB: {e}")

    def close(self):
        self.con.close()

if __name__ == "__main__":
    # Test
    storage = StorageAgent("test_fraud.db")
    storage.save_prediction(
        {"transaction_id": "1", "user_id": "u1", "timestamp": "2023-01-01T12:00:00", "amount": 100.0, "label": 0},
        0, 0.95, False, {"v": 1}, 10.5
    )
    print(storage.con.sql("SELECT * FROM predictions").show())
    storage.close()
    import os
    os.remove("test_fraud.db")
