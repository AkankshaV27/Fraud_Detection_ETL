#!/bin/bash

# Local Development Environment Startup Script
# This script starts all components needed for fraud detection development

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
NC='\033[0m' # No Color

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo -e "${BLUE}🚀 Starting Local Fraud Detection Development Environment${NC}"
echo -e "${BLUE}Project: $PROJECT_DIR${NC}"
echo

# Function to check if command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Function to check if Docker is running
check_docker() {
    echo -e "${BLUE}🐳 Checking Docker...${NC}"
    if ! command_exists docker; then
        echo -e "${RED}❌ Docker not found! Please install Docker.${NC}"
        exit 1
    fi
    
    if ! docker info >/dev/null 2>&1; then
        echo -e "${RED}❌ Docker is not running! Please start Docker.${NC}"
        exit 1
    fi
    
    echo -e "${GREEN}✅ Docker is running${NC}"
}

# Function to start Kafka stack
start_kafka() {
    echo -e "${BLUE}📡 Starting Kafka stack...${NC}"
    
    cd "$PROJECT_DIR"
    
    # Check if already running
    if docker compose ps | grep -q "kafka.*Up"; then
        echo -e "${YELLOW}⚠️  Kafka stack is already running${NC}"
        return 0
    fi
    
    # Start the services
    docker compose up -d zookeeper
    sleep 10  # Wait for Zookeeper
    
    docker compose up -d kafka
    sleep 15  # Wait for Kafka
    
    docker compose up -d kafka-ui schema-registry
    
    echo -e "${GREEN}✅ Kafka stack started${NC}"
    
    # Wait for Kafka to be ready
    echo -e "${BLUE}⏳ Waiting for Kafka to be ready...${NC}"
    local max_attempts=30
    local attempt=0
    
    local bootstrap_server="kafka:29092"
    while [ $attempt -lt $max_attempts ]; do
        if docker exec kafka-etl kafka-topics --bootstrap-server "$bootstrap_server" --list >/dev/null 2>&1; then
            echo -e "${GREEN}✅ Kafka is ready${NC}"
            return 0
        fi
        echo -e "${YELLOW}⏳ Waiting... (attempt $((attempt + 1))/$max_attempts)${NC}"
        sleep 2
        attempt=$((attempt + 1))
    done
    
    echo -e "${RED}❌ Kafka failed to start properly${NC}"
    return 1
}

# Function to create Kafka topics
setup_topics() {
    echo -e "${BLUE}📝 Setting up Kafka topics...${NC}"
    
    if [ -x "./kafka-topics.sh" ]; then
        ./kafka-topics.sh setup
    else
        echo -e "${YELLOW}⚠️  kafka-topics.sh not found or not executable${NC}"
        return 1
    fi
}

# Function to setup Spark environment
setup_spark_env() {
    echo -e "${BLUE}⚡ Setting up Spark environment...${NC}"
    
    if [ -f "./setup-env.sh" ]; then
        source "./setup-env.sh"
        echo -e "${GREEN}✅ Spark environment configured${NC}"
    else
        echo -e "${YELLOW}⚠️  setup-env.sh not found. Run ./setup-spark.sh first.${NC}"
        return 1
    fi
}

# Function to install Python dependencies
install_python_deps() {
    echo -e "${BLUE}🐍 Checking Python dependencies...${NC}"
    
    if [ -f "requirements.txt" ]; then
        echo -e "${BLUE}📦 Installing Python packages...${NC}"
        pip3 install -r requirements.txt >/dev/null 2>&1 || {
            echo -e "${YELLOW}⚠️  Some packages may have failed to install${NC}"
        }
        echo -e "${GREEN}✅ Python dependencies checked${NC}"
    else
        echo -e "${YELLOW}⚠️  requirements.txt not found${NC}"
    fi
}

# Function to show status
show_status() {
    echo
    echo -e "${PURPLE}=== 📊 Environment Status ===${NC}"
    
    # Docker containers
    echo -e "${BLUE}🐳 Docker Containers:${NC}"
    docker compose ps
    echo
    
    # Kafka topics
    local bootstrap_server="kafka:29092"
    if docker exec kafka-etl kafka-topics --bootstrap-server "$bootstrap_server" --list >/dev/null 2>&1; then
        echo -e "${BLUE}📝 Kafka Topics:${NC}"
        docker exec kafka-etl kafka-topics --bootstrap-server "$bootstrap_server" --list
        echo
    fi
    
    # URLs
    echo -e "${BLUE}🌐 Available Services:${NC}"
    echo -e "  ${GREEN}Kafka UI:${NC} http://localhost:8080"
    echo -e "  ${GREEN}Schema Registry:${NC} http://localhost:8081"
    echo -e "  ${GREEN}Spark UI:${NC} http://localhost:4040 (when Spark job is running)"
    echo
}

# Function to test the setup
test_setup() {
    echo -e "${BLUE}🧪 Testing the setup...${NC}"
    
    # Test Kafka connection
    echo -e "${BLUE}📡 Testing Kafka connection...${NC}"
    if python3 -c "
from kafka import KafkaProducer
import json
try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9093',
        value_serializer=lambda v: json.dumps(v).encode(),
        api_version=(2, 8, 0),
        retries=3,
        request_timeout_ms=30000,
        connections_max_idle_ms=540000
    )
    producer.send('raw_transactions', {'test': 'connection'})
    producer.flush()
    producer.close()
    print('✅ Kafka connection successful')
except Exception as e:
    print(f'❌ Kafka connection failed: {e}')
    exit(1)
"; then
        echo -e "${GREEN}✅ Kafka test passed${NC}"
    else
        echo -e "${RED}❌ Kafka test failed${NC}"
        return 1
    fi
    
    # Test Spark (basic check)
    if command_exists pyspark; then
        echo -e "${GREEN}✅ Spark installation found${NC}"
    else
        echo -e "${YELLOW}⚠️  Spark not in PATH. Run source ./setup-env.sh${NC}"
    fi
}

# Function to run demo
run_demo() {
    echo -e "${PURPLE}=== 🎬 Running Demo ===${NC}"
    
    echo -e "${BLUE}1. Starting producer in background...${NC}"
    python3 kafka_producer_local.py stream --duration 2 --rate 30 &
    PRODUCER_PID=$!
    
    echo -e "${BLUE}2. Starting Spark streaming job...${NC}"
    sleep 5  # Give producer time to start
    
    if [ -f "./run-fraud-detection.sh" ]; then
        timeout 60 ./run-fraud-detection.sh || echo -e "${YELLOW}Demo completed${NC}"
    else
        echo -e "${YELLOW}run-fraud-detection.sh not found, running manually...${NC}"
        timeout 60 spark-submit \
            --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
            fraud_detection_etl_local.py || echo -e "${YELLOW}Demo completed${NC}"
    fi
    
    # Clean up
    kill $PRODUCER_PID 2>/dev/null || true
    echo -e "${GREEN}✅ Demo completed${NC}"
}

# Function to stop all services
stop_services() {
    echo -e "${BLUE}🛑 Stopping all services...${NC}"
    
    # Stop Spark jobs
    pkill -f "spark-submit" 2>/dev/null || true
    pkill -f "pyspark" 2>/dev/null || true
    
    # Stop Docker services
    docker compose down
    
    echo -e "${GREEN}✅ All services stopped${NC}"
}

# Function to clean everything
clean_all() {
    echo -e "${YELLOW}🧹 Cleaning up everything...${NC}"
    
    stop_services
    
    # Remove Docker volumes
    docker compose down -v
    
    # Clean Spark checkpoints
    rm -rf /tmp/fraud_detection_checkpoints
    rm -rf /tmp/fraud_detection_audit
    rm -rf /tmp/spark-checkpoints
    
    echo -e "${GREEN}✅ Cleanup completed${NC}"
}

# Function to show help
show_help() {
    echo -e "${BLUE}Local Fraud Detection Development Environment${NC}"
    echo
    echo -e "${GREEN}Commands:${NC}"
    echo -e "  ${YELLOW}start${NC}     - Start all services (Kafka, topics, etc.)"
    echo -e "  ${YELLOW}stop${NC}      - Stop all services"
    echo -e "  ${YELLOW}status${NC}    - Show status of all services"
    echo -e "  ${YELLOW}test${NC}      - Test the setup"
    echo -e "  ${YELLOW}demo${NC}      - Run a quick demo"
    echo -e "  ${YELLOW}clean${NC}     - Clean up everything"
    echo -e "  ${YELLOW}logs${NC}      - Show Kafka logs"
    echo -e "  ${YELLOW}help${NC}      - Show this help"
    echo
    echo -e "${GREEN}Quick Start:${NC}"
    echo -e "  1. ${BLUE}./start-local.sh start${NC}"
    echo -e "  2. ${BLUE}./start-local.sh test${NC}"
    echo -e "  3. ${BLUE}./start-local.sh demo${NC}"
    echo
}

# Function to show logs
show_logs() {
    echo -e "${BLUE}📜 Showing Kafka logs...${NC}"
    docker compose logs -f kafka
}

# Main script logic
case "${1:-help}" in
    "start")
        check_docker
        start_kafka
        setup_topics
        setup_spark_env
        install_python_deps
        show_status
        echo -e "${GREEN}🎉 Environment is ready!${NC}"
        echo -e "${BLUE}💡 Run './start-local.sh demo' to test everything${NC}"
        ;;
        
    "stop")
        stop_services
        ;;
        
    "status")
        show_status
        ;;
        
    "test")
        test_setup
        ;;
        
    "demo")
        run_demo
        ;;
        
    "clean")
        clean_all
        ;;
        
    "logs")
        show_logs
        ;;
        
    "help"|*)
        show_help
        ;;
esac
