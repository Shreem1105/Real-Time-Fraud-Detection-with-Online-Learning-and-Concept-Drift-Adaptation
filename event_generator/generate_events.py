import argparse
import time
import random
import sys
from datetime import datetime
import numpy as np
from faker import Faker
from fraud_detection.streaming.stream_connector import StreamProducer

# Initialize Faker
fake = Faker()

class FraudEventGenerator:
    def __init__(self, mode='kafka', topic='transactions', bootstrap_servers=None, local_queue=None):
        if bootstrap_servers is None:
             import os
             bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = StreamProducer(mode, topic, bootstrap_servers, local_queue)
        self.running = True
        self.event_count = 0
        self.drift_active = False
        self.flash_attack_active = False

    def generate_event(self):
        """
        Generates a single synthetic transaction event.
        Simulates normal patterns vs drift patterns.
        """
        user_id = f"user_{random.randint(1, 100)}"
        txn_time = datetime.now().isoformat()
        
        # Base logic:
        # Normal: amounts ~ $50, low fraud chance
        # Drift: amounts ~ $500, high fraud chance OR different merchant category
        
        # Simulate Label (Ground Truth)
        if self.flash_attack_active:
            # FLASH ATTACK: High frequency, high value, 100% fraud
            is_fraud = True
            amount = np.random.uniform(2000, 5000)
            
        elif self.drift_active:
            # Shifted distribution: Higher amounts, more fraud
            is_fraud = random.random() < 0.30  # 30% fraud rate during drift
            amount = abs(np.random.normal(500, 100)) if is_fraud else abs(np.random.normal(100, 50))
        else:
            # Normal distribution
            is_fraud = random.random() < 0.05  # 5% fraud rate
            amount = abs(np.random.normal(200, 50)) if is_fraud else abs(np.random.normal(50, 20))

        event = {
            'transaction_id': fake.uuid4(),
            'user_id': user_id,
            'merchant_id': f"merch_{random.randint(1, 20)}",
            'amount': round(amount, 2),
            'currency': 'USD',
            'timestamp': txn_time,
            'label': 1 if is_fraud else 0
        }
        return event

    def run(self, delay=0.1, drift_after=1000):
        print(f"Starting Generator (Mode: {self.producer.mode})...")
        print(f"Drift will occur after {drift_after} events.")
        
        try:
            while self.running:
                # Check for Drift Trigger
                if self.event_count == drift_after and not self.drift_active:
                    print("\n!!! TRIGGERING CONCEPT DRIFT !!!\n")
                    self.drift_active = True

                # Check for Flash Attack Trigger (e.g. 300 events after drift)
                flash_attack_start = drift_after + 300
                if self.event_count == flash_attack_start and not self.flash_attack_active:
                    print("\n!!! FLASH ATTACK STARTED !!!\n")
                    self.flash_attack_active = True
                    delay = 0.01 # Speed up for flash attack
                
                event = self.generate_event()
                
                # Send
                self.producer.send(event)
                
                self.event_count += 1
                if self.event_count % 100 == 0:
                     sys.stdout.write(f"\rGenerated {self.event_count} events... (Drift: {self.drift_active}, Flash: {self.flash_attack_active})")
                     sys.stdout.flush()
                
                time.sleep(delay)
                
        except KeyboardInterrupt:
            print("\nStopping generator...")
        finally:
            self.producer.flush()
            self.producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--topic', default='transactions')
    parser.add_argument('--delay', type=float, default=0.05)
    parser.add_argument('--drift_after', type=int, default=500)
    args = parser.parse_args()

    # Standalone run defaults to kafka
    generator = FraudEventGenerator(mode='kafka', topic=args.topic)
    generator.run(delay=args.delay, drift_after=args.drift_after)
