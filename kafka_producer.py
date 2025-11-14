"""
Kafka Producer for Fraud Detection System

This producer generates realistic transaction data and sends it to Kafka 
for consumption by the fraud detection ETL pipeline. It supports both 
normal and suspicious transaction patterns to test the fraud detection logic.

Expected message schema:
{
    "txn_id": "string",
    "card_id": "string", 
    "amount": "float",
    "is_foreign_txn": "boolean"
}
"""

import json
import time
import logging
import random
import uuid
import signal
import sys
import os
from datetime import datetime
from typing import Dict, Any, List
from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError

# --- CONFIGURATION ---
# Azure Event Hubs Configuration (matching your fraud detection ETL)
KAFKA_BOOTSTRAP_SERVERS = "my-kafka-instance.servicebus.windows.net:9093"
KAFKA_TRANSACTIONS_TOPIC = "raw_transactions"
AZURE_EVENT_HUBS_CONN_STRING = os.getenv("EVENT_HUBS_CONN_STRING")
if not AZURE_EVENT_HUBS_CONN_STRING:
    raise EnvironmentError(
        "EVENT_HUBS_CONN_STRING environment variable must be set before running the producer."
    )

# Azure Event Hubs Kafka Configuration
KAFKA_CONFIG = {
    "bootstrap_servers": [KAFKA_BOOTSTRAP_SERVERS],

    # --- Required for Event Hubs Kafka ---
    "security_protocol": "SASL_SSL",
    "sasl_mechanism": "PLAIN",
    "sasl_plain_username": "$ConnectionString",  # must literally be this string
    "sasl_plain_password": AZURE_EVENT_HUBS_CONN_STRING,  # full connection string
    "ssl_check_hostname": True,
    "ssl_cafile": None,  # use system CA certs
    "acks": "all",
    "retries": 3,
    "retry_backoff_ms": 1000,
    "request_timeout_ms": 60000,

    # --- Serializer settings ---
    "value_serializer": lambda x: json.dumps(x).encode("utf-8"),
    "key_serializer": lambda x: x.encode("utf-8") if x else None,

    # --- Important for Event Hubs Kafka handshake ---
    "api_version_auto_timeout_ms": 60000,  # allow extra time for version negotiation
    "api_version": (0, 10, 2),             # Event Hubs emulates Kafka 1.0−
}

# Transaction Generation Parameters
DEFAULT_CARDS = [
    "card_4532123456789012", "card_4532123456789013", "card_4532123456789014",
    "card_4532123456789015", "card_4532123456789016", "card_4532123456789017",
    "card_4532123456789018", "card_4532123456789019", "card_4532123456789020",
    "card_4532123456789021"
]

# Amount ranges for different transaction types
NORMAL_AMOUNT_RANGE = (10.0, 500.0)
SUSPICIOUS_AMOUNT_RANGE = (500.0, 5000.0)
HIGH_VELOCITY_CARDS = ["card_4532123456789012", "card_4532123456789013"]  # Cards for velocity testing

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class FraudTransactionGenerator:
    """Generates realistic transaction data for fraud detection testing"""
    
    def __init__(self, cards: List[str] = None):
        self.cards = cards or DEFAULT_CARDS
        self.transaction_counter = 0
        
    def generate_normal_transaction(self) -> Dict[str, Any]:
        """Generate a normal, low-risk transaction"""
        return {
            "txn_id": f"txn_{uuid.uuid4().hex[:12]}_{self.transaction_counter}",
            "card_id": random.choice(self.cards),
            "amount": round(random.uniform(*NORMAL_AMOUNT_RANGE), 2),
            "is_foreign_txn": random.choice([False, False, False, True])  # 25% foreign
        }
    
    def generate_suspicious_transaction(self) -> Dict[str, Any]:
        """Generate a suspicious, high-risk transaction"""
        return {
            "txn_id": f"txn_{uuid.uuid4().hex[:12]}_{self.transaction_counter}",
            "card_id": random.choice(self.cards),
            "amount": round(random.uniform(*SUSPICIOUS_AMOUNT_RANGE), 2),
            "is_foreign_txn": random.choice([True, True, False])  # 66% foreign
        }
    
    def generate_high_velocity_transaction(self) -> Dict[str, Any]:
        """Generate transactions for high-velocity testing"""
        return {
            "txn_id": f"txn_{uuid.uuid4().hex[:12]}_{self.transaction_counter}",
            "card_id": random.choice(HIGH_VELOCITY_CARDS),
            "amount": round(random.uniform(50.0, 200.0), 2),
            "is_foreign_txn": random.choice([True, False])
        }
    
    def generate_transaction(self, pattern: str = "mixed") -> Dict[str, Any]:
        """
        Generate a transaction based on the specified pattern
        
        Args:
            pattern: "normal", "suspicious", "high_velocity", or "mixed"
        """
        self.transaction_counter += 1
        
        if pattern == "normal":
            return self.generate_normal_transaction()
        elif pattern == "suspicious":
            return self.generate_suspicious_transaction()
        elif pattern == "high_velocity":
            return self.generate_high_velocity_transaction()
        else:  # mixed
            pattern_choice = random.choices(
                ["normal", "suspicious", "high_velocity"],
                weights=[70, 20, 10],  # 70% normal, 20% suspicious, 10% high velocity
                k=1
            )[0]
            
            if pattern_choice == "normal":
                return self.generate_normal_transaction()
            elif pattern_choice == "suspicious":
                return self.generate_suspicious_transaction()
            else:
                return self.generate_high_velocity_transaction()


class FraudKafkaProducer:
    """Azure Event Hubs Kafka producer for fraud detection transaction messages"""
    
    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or KAFKA_CONFIG
        self.producer = None
        self.generator = FraudTransactionGenerator()
        self.running = False
        self.messages_sent = 0
        self.messages_failed = 0
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        logger.info(f"Received signal {signum}. Shutting down gracefully...")
        self.running = False
    
    def connect(self) -> bool:
        """Initialize connection to Azure Event Hubs"""
        try:
            logger.info("Connecting to Azure Event Hubs...")
            bootstrap_servers = self.config.get('bootstrap_servers', ['unknown'])
            logger.info(f"Bootstrap servers: {bootstrap_servers}")
            logger.info("Make sure you have:")
            logger.info("  1. Created an Event Hubs namespace in Azure")
            logger.info("  2. Created an Event Hub named 'raw_transactions'")
            logger.info("  3. Updated connection string with real credentials")
            
            self.producer = KafkaProducer(**self.config)
            logger.info(f"Successfully connected to Azure Event Hubs at {bootstrap_servers[0] if bootstrap_servers else 'unknown'}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to connect to Azure Event Hubs: {e}")
            logger.error("Azure Event Hubs connection failed!")
            logger.info("Common issues:")
            logger.info("  • Invalid connection string (check Azure Portal)")
            logger.info("  • Event Hub 'raw_transactions' doesn't exist")
            logger.info("  • Network/firewall blocking port 9093")
            logger.info("  • Using mock/test credentials instead of real ones")
            logger.info("")
            logger.info("Solutions:")
            logger.info("  1. Create real Azure Event Hubs: see azure_setup_guide.md")
            logger.info("  2. Update connection string in the code with your real credentials")
            
            return False
    
    def send_message(self, message: Dict[str, Any], topic: str = KAFKA_TRANSACTIONS_TOPIC) -> bool:
        """
        Send a single message to Azure Event Hubs
        
        Args:
            message: Transaction message to send
            topic: Event Hub topic to send to
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            # Use transaction ID as the message key for proper partitioning
            key = message.get("txn_id")
            
            # Send message asynchronously
            future = self.producer.send(topic, value=message, key=key)
            
            # Add callback for delivery confirmation
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)
            
            return True
            
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            self.messages_failed += 1
            return False
    
    def _on_send_success(self, record_metadata):
        """Callback for successful message delivery"""
        self.messages_sent += 1
        logger.debug(f"Message sent successfully to topic {record_metadata.topic} "
                    f"partition {record_metadata.partition} offset {record_metadata.offset}")
    
    def _on_send_error(self, excp):
        """Callback for message delivery errors"""
        self.messages_failed += 1
        logger.error(f"Failed to deliver message: {excp}")
    
    def send_batch(self, messages: List[Dict[str, Any]], topic: str = KAFKA_TRANSACTIONS_TOPIC):
        """Send a batch of messages to Azure Event Hubs"""
        for message in messages:
            self.send_message(message, topic)
        
        # Flush to ensure all messages are sent
        if self.producer:
            self.producer.flush()
    
    def start_continuous_sending(self, 
                               rate_per_second: float = 1.0,
                               pattern: str = "mixed",
                               max_messages: int = None):
        """
        Start sending messages continuously
        
        Args:
            rate_per_second: Number of messages to send per second
            pattern: Transaction pattern ("normal", "suspicious", "high_velocity", "mixed")
            max_messages: Maximum number of messages to send (None for infinite)
        """
        if not self.producer:
            logger.error("Producer not connected. Call connect() first.")
            return
        
        self.running = True
        interval = 1.0 / rate_per_second
        
        logger.info(f"Starting continuous message sending at {rate_per_second} msgs/sec "
                   f"with pattern '{pattern}'")
        
        try:
            while self.running and (max_messages is None or self.messages_sent < max_messages):
                start_time = time.time()
                
                # Generate and send transaction
                transaction = self.generator.generate_transaction(pattern)
                self.send_message(transaction)
                
                # Log progress every 10 messages
                if self.messages_sent % 10 == 0:
                    logger.info(f"Sent {self.messages_sent} messages, "
                              f"Failed: {self.messages_failed}")
                
                # Wait for next interval
                elapsed = time.time() - start_time
                sleep_time = max(0, interval - elapsed)
                if sleep_time > 0:
                    time.sleep(sleep_time)
                    
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        except Exception as e:
            logger.error(f"Error during continuous sending: {e}")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the producer and close connections"""
        self.running = False
        
        if self.producer:
            logger.info("Flushing remaining messages...")
            self.producer.flush()
            self.producer.close()
            
        logger.info(f"Producer stopped. Total messages sent: {self.messages_sent}, "
                   f"Failed: {self.messages_failed}")


def main():
    """Main function with command-line interface"""
    import argparse
    
    parser = argparse.ArgumentParser(description="Azure Event Hubs Producer for Fraud Detection System")
    parser.add_argument("--rate", type=float, default=1.0, 
                       help="Messages per second (default: 1.0)")
    parser.add_argument("--pattern", choices=["normal", "suspicious", "high_velocity", "mixed"],
                       default="mixed", help="Transaction pattern (default: mixed)")
    parser.add_argument("--max-messages", type=int, default=None,
                       help="Maximum messages to send (default: unlimited)")
    parser.add_argument("--test", action="store_true",
                       help="Send a few test messages and exit")
    
    args = parser.parse_args()
    
    # Create producer
    producer = FraudKafkaProducer()
    
    if not producer.connect():
        logger.error("Failed to connect to Azure Event Hubs. Exiting.")
        sys.exit(1)
    
    try:
        if args.test:
            # Send test messages
            logger.info("Sending test messages...")
            test_messages = [
                producer.generator.generate_transaction("normal"),
                producer.generator.generate_transaction("suspicious"),
                producer.generator.generate_transaction("high_velocity")
            ]
            
            for msg in test_messages:
                producer.send_message(msg)
                logger.info(f"Test message: {msg}")
            
            producer.producer.flush()
            logger.info("Test messages sent successfully")
        else:
            # Start continuous sending
            producer.start_continuous_sending(
                rate_per_second=args.rate,
                pattern=args.pattern,
                max_messages=args.max_messages
            )
    
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
    finally:
        producer.stop()


if __name__ == "__main__":
    main()
