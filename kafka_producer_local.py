#!/usr/bin/env python3
"""
Local Kafka Producer for Fraud Detection Testing
Generates realistic transaction data for testing the fraud detection pipeline locally.
"""

import json
import time
import random
import logging
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.errors import KafkaError
import threading
import argparse

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

class LocalTransactionGenerator:
    """Generates realistic transaction data for fraud detection testing."""
    
    def __init__(self):
        self.card_ids = [f"CARD{i:04d}" for i in range(1, 101)]  # 100 cards
        self.transaction_counter = 0
        
    def generate_normal_transaction(self):
        """Generate a normal transaction."""
        return {
            "txn_id": f"TXN{self.transaction_counter:06d}",
            "card_id": random.choice(self.card_ids),
            "amount": round(random.uniform(5.0, 500.0), 2),
            "is_foreign_txn": random.choice([True, False]) if random.random() < 0.1 else False,
        }
    
    def generate_suspicious_transaction(self):
        """Generate a suspicious transaction (high amount or foreign)."""
        return {
            "txn_id": f"TXN{self.transaction_counter:06d}",
            "card_id": random.choice(self.card_ids),
            "amount": round(random.uniform(1000.0, 5000.0), 2),
            "is_foreign_txn": True if random.random() < 0.7 else False,
        }
    
    def generate_high_velocity_transactions(self, card_id, count=5):
        """Generate multiple transactions for the same card (velocity pattern)."""
        transactions = []
        for _ in range(count):
            transactions.append({
                "txn_id": f"TXN{self.transaction_counter:06d}",
                "card_id": card_id,
                "amount": round(random.uniform(50.0, 300.0), 2),
                "is_foreign_txn": random.choice([True, False]),
            })
            self.transaction_counter += 1
        return transactions
    
    def generate_fraud_pattern(self):
        """Generate a clear fraud pattern (high amount + foreign + velocity)."""
        card_id = random.choice(self.card_ids)
        return {
            "txn_id": f"TXN{self.transaction_counter:06d}",
            "card_id": card_id,
            "amount": round(random.uniform(5000.0, 15000.0), 2),
            "is_foreign_txn": True,
        }


class LocalKafkaProducer:
    """Local Kafka producer for sending transaction data."""
    
    def __init__(self, bootstrap_servers="localhost:9093", topic="raw_transactions"):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.generator = LocalTransactionGenerator()
        self.running = False
        
        # Initialize Kafka producer
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: v.encode('utf-8') if v else None,
                api_version=(2, 8, 0),
                retries=5,
                batch_size=16384,
                linger_ms=10,
                buffer_memory=33554432,
                request_timeout_ms=30000,
                connections_max_idle_ms=540000
            )
            logging.info(f"✅ Connected to Kafka at {bootstrap_servers}")
        except Exception as e:
            logging.error(f"❌ Failed to connect to Kafka: {e}")
            raise
    
    def send_transaction(self, transaction):
        """Send a single transaction to Kafka."""
        try:
            key = transaction["card_id"]
            future = self.producer.send(self.topic, key=key, value=transaction)
            record_metadata = future.get(timeout=10)
            
            logging.info(f"📤 Sent: {transaction['txn_id']} | "
                        f"Card: {transaction['card_id']} | "
                        f"Amount: ${transaction['amount']} | "
                        f"Foreign: {transaction['is_foreign_txn']} | "
                        f"Partition: {record_metadata.partition}")
            
            return True
            
        except KafkaError as e:
            logging.error(f"❌ Kafka error: {e}")
            return False
        except Exception as e:
            logging.error(f"❌ Unexpected error: {e}")
            return False
    
    def send_batch_transactions(self, transactions):
        """Send multiple transactions in batch."""
        success_count = 0
        for transaction in transactions:
            if self.send_transaction(transaction):
                success_count += 1
            time.sleep(0.1)  # Small delay between transactions
        
        logging.info(f"📊 Batch complete: {success_count}/{len(transactions)} sent successfully")
        return success_count
    
    def generate_test_data(self, duration_minutes=5, rate_per_minute=20):
        """Generate continuous test data for a specified duration."""
        logging.info(f"🚀 Starting test data generation for {duration_minutes} minutes")
        logging.info(f"📈 Rate: ~{rate_per_minute} transactions per minute")
        
        end_time = time.time() + (duration_minutes * 60)
        transaction_interval = 60.0 / rate_per_minute  # seconds between transactions
        
        self.running = True
        total_sent = 0
        
        try:
            while time.time() < end_time and self.running:
                # Determine transaction type (weighted random)
                rand = random.random()
                
                if rand < 0.7:  # 70% normal transactions
                    transaction = self.generator.generate_normal_transaction()
                    self.generator.transaction_counter += 1
                    
                    if self.send_transaction(transaction):
                        total_sent += 1
                
                elif rand < 0.85:  # 15% suspicious transactions
                    transaction = self.generator.generate_suspicious_transaction()
                    self.generator.transaction_counter += 1
                    
                    if self.send_transaction(transaction):
                        total_sent += 1
                
                elif rand < 0.95:  # 10% high velocity patterns
                    card_id = random.choice(self.generator.card_ids)
                    transactions = self.generator.generate_high_velocity_transactions(card_id, 3)
                    
                    for txn in transactions:
                        if self.send_transaction(txn):
                            total_sent += 1
                        time.sleep(0.5)  # Rapid succession
                
                else:  # 5% clear fraud patterns
                    transaction = self.generator.generate_fraud_pattern()
                    self.generator.transaction_counter += 1
                    
                    if self.send_transaction(transaction):
                        total_sent += 1
                
                time.sleep(transaction_interval)
        
        except KeyboardInterrupt:
            logging.info("🛑 Stopping data generation...")
            self.running = False
        
        finally:
            logging.info(f"📊 Generated {total_sent} transactions total")
            self.close()
    
    def send_test_batch(self, count=10):
        """Send a batch of test transactions."""
        logging.info(f"📦 Sending batch of {count} test transactions...")
        
        transactions = []
        for _ in range(count):
            if random.random() < 0.8:  # 80% normal
                transaction = self.generator.generate_normal_transaction()
            else:  # 20% suspicious
                transaction = self.generator.generate_suspicious_transaction()
            
            self.generator.transaction_counter += 1
            transactions.append(transaction)
        
        return self.send_batch_transactions(transactions)
    
    def send_fraud_scenario(self):
        """Send a pre-defined fraud scenario for testing."""
        logging.info("🚨 Sending fraud scenario...")
        
        # Scenario: Card CARD0001 gets compromised
        compromised_card = "CARD0001"
        
        scenarios = [
            # Normal transaction first
            {
                "txn_id": f"TXN{self.generator.transaction_counter:06d}",
                "card_id": compromised_card,
                "amount": 45.99,
                "is_foreign_txn": False,
            },
            # Then suspicious activity starts
            {
                "txn_id": f"TXN{self.generator.transaction_counter + 1:06d}",
                "card_id": compromised_card,
                "amount": 1250.00,
                "is_foreign_txn": True,
            },
            {
                "txn_id": f"TXN{self.generator.transaction_counter + 2:06d}",
                "card_id": compromised_card,
                "amount": 2000.00,
                "is_foreign_txn": True,
            },
            {
                "txn_id": f"TXN{self.generator.transaction_counter + 3:06d}",
                "card_id": compromised_card,
                "amount": 500.00,
                "is_foreign_txn": True,
            }
        ]
        
        for i, scenario in enumerate(scenarios):
            self.generator.transaction_counter += 1
            self.send_transaction(scenario)
            if i < len(scenarios) - 1:
                time.sleep(2)  # 2 second intervals
        
        logging.info("✅ Fraud scenario completed")
    
    def close(self):
        """Close the Kafka producer."""
        if hasattr(self, 'producer'):
            self.producer.flush()
            self.producer.close()
            logging.info("🔌 Kafka producer closed")


def main():
    """Main function with command line interface."""
    parser = argparse.ArgumentParser(description="Local Kafka Producer for Fraud Detection Testing")
    parser.add_argument("--servers", default="localhost:9093", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="raw_transactions", help="Kafka topic name")
    
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    # Test batch command
    batch_parser = subparsers.add_parser("batch", help="Send a batch of test transactions")
    batch_parser.add_argument("--count", type=int, default=10, help="Number of transactions to send")
    
    # Continuous generation command
    stream_parser = subparsers.add_parser("stream", help="Generate continuous transaction stream")
    stream_parser.add_argument("--duration", type=int, default=5, help="Duration in minutes")
    stream_parser.add_argument("--rate", type=int, default=20, help="Transactions per minute")
    
    # Fraud scenario command
    fraud_parser = subparsers.add_parser("fraud", help="Send fraud scenario")
    
    # Single transaction command
    single_parser = subparsers.add_parser("single", help="Send single transaction")
    single_parser.add_argument("--card", default="CARD0001", help="Card ID")
    single_parser.add_argument("--amount", type=float, default=100.0, help="Transaction amount")
    single_parser.add_argument("--foreign", action="store_true", help="Foreign transaction")
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    # Create producer
    try:
        producer = LocalKafkaProducer(args.servers, args.topic)
    except Exception as e:
        logging.error(f"❌ Failed to initialize producer: {e}")
        logging.error("💡 Make sure Kafka is running: docker-compose up -d kafka")
        return
    
    # Execute command
    try:
        if args.command == "batch":
            producer.send_test_batch(args.count)
        
        elif args.command == "stream":
            producer.generate_test_data(args.duration, args.rate)
        
        elif args.command == "fraud":
            producer.send_fraud_scenario()
        
        elif args.command == "single":
            transaction = {
                "txn_id": f"TXN{int(time.time()):06d}",
                "card_id": args.card,
                "amount": args.amount,
                "is_foreign_txn": args.foreign,
            }
            producer.send_transaction(transaction)
    
    except KeyboardInterrupt:
        logging.info("🛑 Interrupted by user")
    
    finally:
        producer.close()


if __name__ == "__main__":
    main()