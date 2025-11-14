#!/bin/bash

# Kafka Topic Management Script
# This script helps create, list, and manage Kafka topics for the fraud detection pipeline

KAFKA_CONTAINER="kafka-etl"
BOOTSTRAP_SERVERS="kafka:29092"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}=== Kafka Topic Management for Fraud Detection ===${NC}"

# Function to check if Kafka is running
check_kafka() {
    if ! docker ps | grep -q "$KAFKA_CONTAINER"; then
        echo -e "${RED}❌ Kafka container is not running!${NC}"
        echo -e "${YELLOW}💡 Run: docker-compose up -d kafka${NC}"
        exit 1
    fi
    echo -e "${GREEN}✅ Kafka is running${NC}"
}

# Function to create a topic
create_topic() {
    local topic_name=$1
    local partitions=${2:-4}
    local replication=${3:-1}
    
    echo -e "${BLUE}📝 Creating topic: $topic_name${NC}"
    
    docker exec $KAFKA_CONTAINER kafka-topics \
        --create \
        --topic $topic_name \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --partitions $partitions \
        --replication-factor $replication \
        --if-not-exists
    
    if [ $? -eq 0 ]; then
        echo -e "${GREEN}✅ Topic '$topic_name' created successfully${NC}"
    else
        echo -e "${RED}❌ Failed to create topic '$topic_name'${NC}"
    fi
}

# Function to list all topics
list_topics() {
    echo -e "${BLUE}📋 Listing all Kafka topics:${NC}"
    docker exec $KAFKA_CONTAINER kafka-topics \
        --list \
        --bootstrap-server $BOOTSTRAP_SERVERS
}

# Function to describe a topic
describe_topic() {
    local topic_name=$1
    echo -e "${BLUE}🔍 Describing topic: $topic_name${NC}"
    docker exec $KAFKA_CONTAINER kafka-topics \
        --describe \
        --topic $topic_name \
        --bootstrap-server $BOOTSTRAP_SERVERS
}

# Function to delete a topic
delete_topic() {
    local topic_name=$1
    echo -e "${YELLOW}⚠️  Deleting topic: $topic_name${NC}"
    read -p "Are you sure? (y/N): " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        docker exec $KAFKA_CONTAINER kafka-topics \
            --delete \
            --topic $topic_name \
            --bootstrap-server $BOOTSTRAP_SERVERS
        echo -e "${GREEN}✅ Topic '$topic_name' deleted${NC}"
    else
        echo -e "${BLUE}🚫 Deletion cancelled${NC}"
    fi
}

# Function to setup fraud detection topics
setup_fraud_topics() {
    echo -e "${BLUE}🚀 Setting up fraud detection topics...${NC}"
    
    # Create raw transactions topic
    create_topic "raw_transactions" 4 1
    
    # Create fraud alerts topic  
    create_topic "fraud_alerts" 2 1
    
    # Create additional topics for development
    create_topic "test_transactions" 2 1
    create_topic "audit_log" 2 1
    
    echo -e "${GREEN}🎉 All fraud detection topics created!${NC}"
    
    # Show the created topics
    echo
    list_topics
}

# Function to show topic info
show_topic_info() {
    echo -e "${BLUE}📊 Topic Information:${NC}"
    echo
    describe_topic "raw_transactions"
    echo
    describe_topic "fraud_alerts"
}

# Function to produce test messages
produce_test_data() {
    echo -e "${BLUE}📤 Producing test data to raw_transactions topic...${NC}"
    
    # Create test messages
    test_messages='{"txn_id":"TEST001","card_id":"CARD1234","amount":150.50,"is_foreign_txn":false}
{"txn_id":"TEST002","card_id":"CARD5678","amount":2500.00,"is_foreign_txn":true}
{"txn_id":"TEST003","card_id":"CARD1234","amount":75.25,"is_foreign_txn":false}
{"txn_id":"TEST004","card_id":"CARD9999","amount":5000.00,"is_foreign_txn":true}
{"txn_id":"TEST005","card_id":"CARD1234","amount":200.00,"is_foreign_txn":false}'

    echo "$test_messages" | docker exec -i $KAFKA_CONTAINER kafka-console-producer \
        --topic raw_transactions \
        --bootstrap-server $BOOTSTRAP_SERVERS
    
    echo -e "${GREEN}✅ Test data sent to raw_transactions topic${NC}"
}

# Function to consume messages
consume_messages() {
    local topic_name=${1:-"raw_transactions"}
    echo -e "${BLUE}📥 Consuming messages from $topic_name topic...${NC}"
    echo -e "${YELLOW}💡 Press Ctrl+C to stop${NC}"
    
    docker exec -it $KAFKA_CONTAINER kafka-console-consumer \
        --topic $topic_name \
        --bootstrap-server $BOOTSTRAP_SERVERS \
        --from-beginning \
        --property print.key=true \
        --property key.separator=" : "
}

# Main script logic
case "${1:-help}" in
    "setup")
        check_kafka
        setup_fraud_topics
        ;;
    "list")
        check_kafka
        list_topics
        ;;
    "create")
        check_kafka
        if [ -z "$2" ]; then
            echo -e "${RED}❌ Please provide topic name${NC}"
            echo -e "${YELLOW}Usage: $0 create <topic_name> [partitions] [replication]${NC}"
            exit 1
        fi
        create_topic "$2" "$3" "$4"
        ;;
    "describe")
        check_kafka
        if [ -z "$2" ]; then
            echo -e "${RED}❌ Please provide topic name${NC}"
            echo -e "${YELLOW}Usage: $0 describe <topic_name>${NC}"
            exit 1
        fi
        describe_topic "$2"
        ;;
    "delete")
        check_kafka
        if [ -z "$2" ]; then
            echo -e "${RED}❌ Please provide topic name${NC}"
            echo -e "${YELLOW}Usage: $0 delete <topic_name>${NC}"
            exit 1
        fi
        delete_topic "$2"
        ;;
    "info")
        check_kafka
        show_topic_info
        ;;
    "test-produce")
        check_kafka
        produce_test_data
        ;;
    "consume")
        check_kafka
        consume_messages "$2"
        ;;
    "help"|*)
        echo -e "${BLUE}Kafka Topic Management Commands:${NC}"
        echo
        echo -e "${GREEN}  setup${NC}         - Create all fraud detection topics"
        echo -e "${GREEN}  list${NC}          - List all topics"
        echo -e "${GREEN}  create${NC}        - Create a new topic"
        echo -e "${GREEN}  describe${NC}      - Describe a topic"
        echo -e "${GREEN}  delete${NC}        - Delete a topic"
        echo -e "${GREEN}  info${NC}          - Show fraud detection topic info"
        echo -e "${GREEN}  test-produce${NC}  - Send test messages to raw_transactions"
        echo -e "${GREEN}  consume${NC}       - Consume messages from a topic"
        echo
        echo -e "${YELLOW}Examples:${NC}"
        echo -e "  $0 setup"
        echo -e "  $0 create my_topic 3 1"
        echo -e "  $0 describe raw_transactions"
        echo -e "  $0 consume fraud_alerts"
        echo
        ;;
esac
