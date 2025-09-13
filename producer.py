#!/usr/bin/env python3
"""
Kafka Producer Example
This script demonstrates how to send messages to a Kafka topic
"""

import json
import time
from datetime import datetime
from confluent_kafka import Producer
from confluent_kafka.error import KafkaError
import logging

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaMessageProducer:
    def __init__(self, bootstrap_servers=['localhost:9092'], topic='test-topic'):
        """
        Initialize Kafka Producer
        
        Args:
            bootstrap_servers: List of Kafka bootstrap servers
            topic: Kafka topic to send messages to
        """
        self.topic = topic
        
        # Convert list to string if needed
        if isinstance(bootstrap_servers, list):
            bootstrap_servers = ','.join(bootstrap_servers)
            
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
            'retries': 3,
            'batch.size': 16384,
            'linger.ms': 10,
        })
        logger.info(f"Producer initialized for topic: {topic}")

    def delivery_report(self, err, msg):
        """Called once for each message produced to indicate delivery result."""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.info(f'Message delivered to topic: {msg.topic()}, partition: {msg.partition()}, offset: {msg.offset()}')

    def send_message(self, message, key=None):
        """
        Send a single message to Kafka topic
        
        Args:
            message: Message content (dict or any JSON-serializable object)
            key: Optional message key for partitioning
        """
        try:
            # Add timestamp to message
            if isinstance(message, dict):
                message['timestamp'] = datetime.now().isoformat()
            
            # Convert message to JSON string
            message_json = json.dumps(message)
            
            # Send message
            self.producer.produce(
                topic=self.topic,
                value=message_json.encode('utf-8'),
                key=key.encode('utf-8') if key else None,
                callback=self.delivery_report
            )
            
            # Wait for any outstanding messages to be delivered
            self.producer.flush(timeout=10)
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to send message: {e}")
            return False

    def send_batch_messages(self, messages, delay=1):
        """
        Send multiple messages with delay between each
        
        Args:
            messages: List of messages to send
            delay: Delay in seconds between messages
        """
        for i, message in enumerate(messages):
            key = f"msg-{i}"
            self.send_message(message, key=key)
            if delay and i < len(messages) - 1:
                time.sleep(delay)

    def close(self):
        """Close the producer and flush any pending messages"""
        self.producer.flush(timeout=10)
        logger.info("Producer closed")

def main():
    """Main function to demonstrate producer usage"""
    
    # Create producer instance
    producer = KafkaMessageProducer(topic='user-events')
    
    try:
        # Example 1: Send a single message
        user_data = {
            'user_id': 12345,
            'action': 'login',
            'ip_address': '192.168.1.100',
            'user_agent': 'Mozilla/5.0...'
        }
        producer.send_message(user_data, key='user-12345')
        
        # Example 2: Send multiple messages
        sample_events = [
            {'user_id': 12346, 'action': 'page_view', 'page': '/home'},
            {'user_id': 12347, 'action': 'purchase', 'amount': 99.99, 'product_id': 'ABC123'},
            {'user_id': 12348, 'action': 'logout'},
            {'user_id': 12349, 'action': 'signup', 'email': 'newuser@example.com'},
            {'user_id': 12350, 'action': 'search', 'query': 'kafka tutorial'}
        ]
        
        logger.info("Sending batch of sample events...")
        producer.send_batch_messages(sample_events, delay=2)
        
        # Example 3: Continuous message sending (uncomment to test)
        # logger.info("Starting continuous message sending (Ctrl+C to stop)...")
        # counter = 0
        # while True:
        #     message = {
        #         'counter': counter,
        #         'message': f'Automated message number {counter}',
        #         'status': 'active'
        #     }
        #     producer.send_message(message, key=f'auto-{counter}')
        #     counter += 1
        #     time.sleep(5)
            
    except KeyboardInterrupt:
        logger.info("Stopping producer...")
    finally:
        producer.close()

if __name__ == '__main__':
    main()
