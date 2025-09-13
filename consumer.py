#!/usr/bin/env python3
"""
Kafka Consumer Example
This script demonstrates how to consume messages from a Kafka topic
"""

import json
from confluent_kafka import Consumer
from confluent_kafka.error import KafkaError
import logging

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaMessageConsumer:
    def __init__(self, bootstrap_servers=['localhost:9092'], topics=['test-topic'], group_id='default-group'):
        """
        Initialize Kafka Consumer
        
        Args:
            bootstrap_servers: List of Kafka bootstrap servers
            topics: List of topics to subscribe to
            group_id: Consumer group ID for load balancing
        """
        self.topics = topics if isinstance(topics, list) else [topics]
        
        # Convert list to string if needed
        if isinstance(bootstrap_servers, list):
            bootstrap_servers = ','.join(bootstrap_servers)
        
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 1000,
            'session.timeout.ms': 30000,
            'heartbeat.interval.ms': 3000,
        })
        
        # Subscribe to topics
        self.consumer.subscribe(self.topics)
        
        logger.info(f"Consumer initialized for topics: {self.topics}")
        logger.info(f"Consumer group: {group_id}")

    def consume_messages(self, max_messages=None, timeout_ms=1000):
        """
        Consume messages from subscribed topics
        
        Args:
            max_messages: Maximum number of messages to consume (None for infinite)
            timeout_ms: Timeout for polling messages
        """
        message_count = 0
        
        try:
            logger.info("Starting to consume messages... (Ctrl+C to stop)")
            
            while True:
                message = self.consumer.poll(timeout=timeout_ms/1000.0)  # Convert to seconds
                
                if message is None:
                    continue
                    
                if message.error():
                    logger.error(f"Consumer error: {message.error()}")
                    continue
                
                # Process the message
                self.process_message(message)
                
                message_count += 1
                
                # Stop if we've reached the maximum number of messages
                if max_messages and message_count >= max_messages:
                    logger.info(f"Consumed maximum of {max_messages} messages")
                    break
                    
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as e:
            logger.error(f"Error consuming messages: {e}")
        finally:
            self.close()

    def process_message(self, message):
        """
        Process a single message
        
        Args:
            message: Kafka message object
        """
        # Deserialize message value from JSON
        try:
            message_value = json.loads(message.value().decode('utf-8')) if message.value() else None
        except (json.JSONDecodeError, UnicodeDecodeError):
            message_value = message.value().decode('utf-8', errors='replace') if message.value() else None
            
        message_key = message.key().decode('utf-8') if message.key() else None
        
        logger.info("=" * 50)
        logger.info("New message received:")
        logger.info(f"Topic: {message.topic()}")
        logger.info(f"Partition: {message.partition()}")
        logger.info(f"Offset: {message.offset()}")
        logger.info(f"Key: {message_key}")
        logger.info(f"Timestamp: {message.timestamp()}")
        logger.info(f"Value: {json.dumps(message_value, indent=2) if isinstance(message_value, dict) else message_value}")
        logger.info("=" * 50)
        
        # Add your custom message processing logic here
        self.handle_business_logic(message, message_value)

    def handle_business_logic(self, message, message_value):
        """
        Handle business logic based on message content
        
        Args:
            message: Kafka message object
            message_value: Deserialized message value
        """
        try:
            if message_value and isinstance(message_value, dict):
                # Example: Handle different types of user events
                action = message_value.get('action')
                user_id = message_value.get('user_id')
                
                if action == 'login':
                    logger.info(f"Processing login event for user {user_id}")
                    # Add login processing logic here
                    
                elif action == 'purchase':
                    amount = message_value.get('amount', 0)
                    logger.info(f"Processing purchase event: User {user_id} spent ${amount}")
                    # Add purchase processing logic here
                    
                elif action == 'logout':
                    logger.info(f"Processing logout event for user {user_id}")
                    # Add logout processing logic here
                    
                elif action == 'signup':
                    email = message_value.get('email')
                    logger.info(f"Processing signup event: New user {user_id} with email {email}")
                    # Add signup processing logic here
                    
                else:
                    logger.info(f"Processing generic event: {action} for user {user_id}")
                    
        except Exception as e:
            logger.error(f"Error in business logic processing: {e}")

    def close(self):
        """Close the consumer"""
        self.consumer.close()
        logger.info("Consumer closed")

def main():
    """Main function to demonstrate consumer usage"""
    
    # Example 1: Basic consumer
    consumer = KafkaMessageConsumer(
        topics=['user-events'],
        group_id='user-events-processor'
    )
    
    try:
        # Consume messages indefinitely
        consumer.consume_messages()
        
    except Exception as e:
        logger.error(f"Consumer error: {e}")

def demo_multiple_consumers():
    """
    Demonstrate multiple consumers in the same group
    (run this in separate terminal windows to see load balancing)
    """
    import sys
    
    consumer_id = sys.argv[1] if len(sys.argv) > 1 else "1"
    
    consumer = KafkaMessageConsumer(
        topics=['user-events'],
        group_id=f'demo-group-consumer-{consumer_id}'
    )
    
    logger.info(f"Starting consumer {consumer_id}")
    consumer.consume_messages()

if __name__ == '__main__':
    main()
    
    # Uncomment to run the multi-consumer demo:
    # demo_multiple_consumers()
