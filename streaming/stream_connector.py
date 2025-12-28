import json
import time
from typing import Optional, Any
import multiprocessing
import queue

class StreamProducer:
    """Abstracts Kafka vs Local Queue production."""
    def __init__(self, mode='kafka', topic='transactions', bootstrap_servers='localhost:9092', local_queue: Optional[multiprocessing.Queue] = None):
        self.mode = mode
        self.encoder = lambda v: json.dumps(v).encode('utf-8')
        
        if self.mode == 'kafka':
            from kafka import KafkaProducer
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=self.encoder
            )
            self.topic = topic
        elif self.mode == 'local':
            self.queue = local_queue
            
    def send(self, data: dict):
        if self.mode == 'kafka':
            self.producer.send(self.topic, data)
        else:
            # Emulate network delay slightly? No, fast is fine.
            # We encode/decode to strictly simulate serialization cost if we wanted, 
            # but for now passing dict is fine for local simulation.
            # To be strictly realistic, let's behave like Kafka and serialize.
            self.queue.put(self.encoder(data))

    def flush(self):
        if self.mode == 'kafka':
            self.producer.flush()

    def close(self):
        if self.mode == 'kafka':
            self.producer.close()

class StreamConsumer:
    """Abstracts Kafka vs Local Queue consumption."""
    def __init__(self, mode='kafka', topic='transactions', bootstrap_servers='localhost:9092', local_queue: Optional[multiprocessing.Queue] = None):
        self.mode = mode
        self.decoder = lambda x: json.loads(x.decode('utf-8'))
        
        if self.mode == 'kafka':
            from kafka import KafkaConsumer
            self.consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                value_deserializer=self.decoder,
                auto_offset_reset='latest'
            )
        else:
            self.queue = local_queue

    def __iter__(self):
        if self.mode == 'kafka':
            yield from self.consumer
        else:
            # Yield from queue
            while True:
                try:
                    # Blocking get with timeout to allow checking for exit signals
                    msg = self.queue.get(timeout=1.0) 
                    # Mocking a Kafka Message object structure to minimize code change in processor
                    yield MockKafkaMessage(self.decoder(msg))
                except queue.Empty:
                    continue

    def close(self):
        if self.mode == 'kafka':
            self.consumer.close()

class MockKafkaMessage:
    def __init__(self, value):
        self.value = value
