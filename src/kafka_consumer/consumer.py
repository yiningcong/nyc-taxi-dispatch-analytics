import json
from confluent_kafka import Consumer
from typing import Callable, Dict
import logging

logger = logging.getLogger(__name__)

class KafkaConsumer:
    def __init__(self, broke_url:str, group_id:str, handlers:Dict[str, Callable]):
        self.config = {
            'bootstrap.servers': broke_url,
            'group.id': group_id,
            'auto.offset.reset': 'earliest'
        }
        self.consumer = Consumer(self.config)
        self.handlers = handlers #{"building": handle_building, "address": handle_address}
        
    def start(self, topics:list):
        """Subscribe to topics"""
        self.consumer.subscribe(topics)
        logger.info(f"Subscribed to topics: {topics}")
        
        while True:
            msg = self.consumer.poll(timeout=1.0)
            if msg is None:
                continue
            
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            
            try:
                payload = json.loads(msg.value().decode('utf-8'))
                event_type = payload.get("event_type")
                
                handler = self.handlers.get(event_type)
                if handler:
                    handler(payload)
                    logger.info(f"Processed {event_type}: {payload['id']}")
                else:
                    logger.warning(f"No handler for event_type: {event_type}")
            
            except Exception as e:
                logger.error(f"Failed to process message: {e}")
