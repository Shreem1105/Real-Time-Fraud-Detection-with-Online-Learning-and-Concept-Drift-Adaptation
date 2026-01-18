import multiprocessing
import time
import os
import signal
import sys
import argparse
from fraud_detection.metrics.metrics import start_metrics_server
from fraud_detection.event_generator.generate_events import FraudEventGenerator
from fraud_detection.streaming.consumer import TransactionProcessor

def run_metrics():
    print(f"Starting Metrics Server on process {os.getpid()}")
    start_metrics_server(8000)
    while True:
        time.sleep(1)

def run_generator(mode, queue_obj):
    print(f"Starting Event Generator on process {os.getpid()}")
    time.sleep(2)
    # If mode is local, queue_obj is the Multiprocessing Queue
    gen = FraudEventGenerator(mode=mode, local_queue=queue_obj)
    gen.run(delay=0.1, drift_after=500)

def run_processor(mode, queue_obj):
    print(f"Starting Stream Processor on process {os.getpid()}")
    proc = TransactionProcessor(mode=mode, local_queue=queue_obj)
    proc.process_stream()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--local', action='store_true', help='Run in local mode without Kafka (uses in-memory queue)')
    args = parser.parse_args()

    mode = 'local' if args.local else 'kafka'
    print(f"=== Starting Fraud Detection System (Mode: {mode.upper()}) ===")
    
    msg_queue = None
    if mode == 'local':
        msg_queue = multiprocessing.Queue()
        msg_queue = multiprocessing.Queue()
        print("Initialized in-memory event queue.")

    # Clean up stale WAL file to prevent locking issues on startup/restart
    db_path = os.getenv('DB_PATH', 'fraud.db')
    wal_path = f"{db_path}.wal"
    if os.path.exists(wal_path):
        print(f"Removing stale WAL file: {wal_path}")
        try:
            os.remove(wal_path)
        except OSError as e:
            print(f"Warning: Could not remove WAL file: {e}")

    # Create processes
    p_metrics = multiprocessing.Process(target=run_metrics)
    p_processor = multiprocessing.Process(target=run_processor, args=(mode, msg_queue))
    p_generator = multiprocessing.Process(target=run_generator, args=(mode, msg_queue))
    
    processes = [p_metrics, p_processor, p_generator]
    
    try:
        p_metrics.start()
        p_processor.start()
        p_generator.start()
        
        # Monitor Loop
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n=== Shutting down system ===")
        for p in processes:
            p.terminate()
            p.join()
        print("System stopped cleanly.")
