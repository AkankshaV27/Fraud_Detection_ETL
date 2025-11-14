# 🕵️‍♂️ Fraud Detection ETL - Local Development Setup

A real-time fraud detection system using Apache Spark and Apache Kafka, designed for local development and testing.

## 🚀 Quick Start

```bash
# 1. Setup Spark environment (one-time setup)
./setup-spark.sh

# 2. Start all services (Kafka, topics, etc.)
./start-local.sh start

# 3. Test the setup
./start-local.sh test

# 4. Run a demo
./start-local.sh demo
```

## 📋 Prerequisites

- **Docker & Docker Compose**: For running Kafka locally
- **Java 11 or 17**: Required for Spark
- **Python 3.8+**: For running the ETL pipeline
- **macOS/Linux**: Bash scripts are designed for Unix-like systems

### Installing Prerequisites on macOS

```bash
# Install Docker Desktop from https://docker.com/products/docker-desktop

# Install Java
brew install openjdk@11

# Install Python (if not already installed)
brew install python@3.11
```

## 🏗️ Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Kafka         │    │   Spark         │    │   Output        │
│   Producer      │───▶│   Streaming     │───▶│   Sinks         │
│                 │    │   ETL           │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
│                 │    │                 │    │                 │
│ • Transaction   │    │ • JSON Parsing  │    │ • Console       │
│   Generator     │    │ • Velocity      │    │ • Kafka Alerts │
│ • Multiple      │    │   Calculation   │    │ • File Audit   │
│   Patterns      │    │ • ML Scoring    │    │                 │
│ • Configurable │    │ • Watermarking  │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## 📁 Project Structure

```
fraud-detection-etl/
├── 📊 Core Components
│   ├── fraud_detection_etl_local.py    # Main Spark streaming job
│   ├── kafka_producer_local.py         # Transaction data generator
│   └── requirements.txt                # Python dependencies
│
├── 🐳 Infrastructure
│   ├── docker-compose.yml              # Kafka stack definition
│   ├── setup-spark.sh                  # Spark installation script
│   └── start-local.sh                  # Main startup script
│
├── 🔧 Utilities
│   ├── kafka-topics.sh                 # Topic management
│   └── setup-env.sh                    # Environment configuration
│
├── 🏃‍♂️ Runtime Scripts
│   ├── start-pyspark.sh               # Interactive PySpark session
│   └── run-fraud-detection.sh         # Run the ETL pipeline
│
└── 📚 Documentation
    └── README.md                       # This file
```

## 🛠️ Setup Instructions

### 1. Initial Setup (One-time)

```bash
# Clone or navigate to the project directory
cd fraud-detection-etl

# Make scripts executable
chmod +x *.sh

# Setup Spark environment
./setup-spark.sh
```

This will:
- Download and install Apache Spark 3.5.0
- Configure Kafka integration JARs
- Create environment setup scripts
- Install Python dependencies

### 2. Start Development Environment

```bash
# Start all services
./start-local.sh start
```

This will:
- Start Kafka, Zookeeper, and Kafka UI
- Create required topics (`raw_transactions`, `fraud_alerts`)
- Configure Spark environment
- Install Python dependencies

### 3. Verify Setup

```bash
# Test the setup
./start-local.sh test

# Check status
./start-local.sh status
```

## 🎮 Usage Examples

### Running the Full Pipeline

```bash
# Terminal 1: Start the fraud detection pipeline
./run-fraud-detection.sh

# Terminal 2: Generate test data
python3 kafka_producer_local.py stream --duration 5 --rate 30
```

### Interactive Development

```bash
# Start PySpark with Kafka integration
./start-pyspark.sh

# In PySpark shell:
# >>> df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9093").load()
```

### Producer Commands

```bash
# Send a batch of test transactions
python3 kafka_producer_local.py batch --count 20

# Generate continuous stream
python3 kafka_producer_local.py stream --duration 10 --rate 25

# Send fraud scenario
python3 kafka_producer_local.py fraud

# Send single transaction
python3 kafka_producer_local.py single --card CARD0001 --amount 5000 --foreign
```

### Topic Management

```bash
# List all topics
./kafka-topics.sh list

# Describe a topic
./kafka-topics.sh describe raw_transactions

# Send test data
./kafka-topics.sh test-produce

# Consume messages
./kafka-topics.sh consume fraud_alerts
```

## 📊 Monitoring & Debugging

### Web UIs

- **Kafka UI**: http://localhost:8080
  - View topics, partitions, messages
  - Monitor consumer groups
  - Browse message content

- **Spark UI**: http://localhost:4040 (when Spark job is running)
  - Monitor streaming queries
  - View job execution details
  - Check resource utilization

- **Schema Registry**: http://localhost:8081
  - Manage Avro schemas (if using)

### Logs and Output

```bash
# View Kafka logs
./start-local.sh logs

# View Spark streaming output (console sink)
# Output appears in the terminal running the ETL job

# View audit files
ls -la /tmp/fraud_detection_audit/

# View checkpoint information
ls -la /tmp/fraud_detection_checkpoints/
```

### Debugging Commands

```bash
# Check Docker containers
docker-compose ps

# Kafka broker logs
docker-compose logs kafka

# Test Kafka connection
docker exec kafka-etl kafka-topics --bootstrap-server localhost:9093 --list

# Manual message consumption
docker exec -it kafka-etl kafka-console-consumer \
    --topic raw_transactions \
    --bootstrap-server localhost:9093 \
    --from-beginning
```

## 🧪 Testing Scenarios

### Scenario 1: Normal Operations
```bash
# Generate normal transaction patterns
python3 kafka_producer_local.py stream --duration 3 --rate 15
```

### Scenario 2: Fraud Detection
```bash
# Generate high-risk patterns
python3 kafka_producer_local.py fraud
```

### Scenario 3: High Velocity
```bash
# Generate rapid transactions from same card
python3 kafka_producer_local.py stream --duration 2 --rate 60
```

### Scenario 4: Mixed Patterns
```bash
# Long-running mixed scenario
python3 kafka_producer_local.py stream --duration 10 --rate 25
```

## 🔧 Configuration

### Kafka Configuration
- **Bootstrap Servers**: `localhost:9093`
- **Topics**: 
  - `raw_transactions` (4 partitions)
  - `fraud_alerts` (2 partitions)

### Spark Configuration
- **Master**: `local[*]` (all CPU cores)
- **Driver Memory**: 2GB
- **Executor Memory**: 2GB
- **Checkpoint Location**: `/tmp/fraud_detection_checkpoints`

### ML Model Configuration
- **Alert Threshold**: 85.0 (fraud score)
- **Velocity Window**: 60 seconds
- **Watermark Delay**: 30 seconds

## 🚨 Fraud Detection Logic

The system implements a multi-factor fraud scoring algorithm:

1. **Base Score**: 30 points
2. **Velocity Score**: 
   - 10+ transactions/minute: +40 points
   - 5-9 transactions/minute: +25 points  
   - 3-4 transactions/minute: +15 points
3. **Amount Score**:
   - >$10,000: +35 points
   - >$5,000: +25 points
   - >$1,000: +15 points
   - >$500: +10 points
4. **Foreign Transaction**: +20 points

**Alert Threshold**: 85+ points triggers fraud alert

## 🛑 Shutdown and Cleanup

```bash
# Stop all services
./start-local.sh stop

# Clean up everything (removes volumes, checkpoints)
./start-local.sh clean
```

## 🐛 Troubleshooting

### Common Issues

**"Kafka not running"**
```bash
# Check Docker
docker ps

# Restart Kafka stack
docker-compose down && docker-compose up -d
```

**"Topics don't exist"**
```bash
# Recreate topics
./kafka-topics.sh setup
```

**"Spark connection refused"**
```bash
# Source environment
source ./setup-env.sh

# Check Java installation
java -version
```

**"Python module not found"**
```bash
# Install dependencies
pip3 install -r requirements.txt
```

### Performance Tuning

For better performance with larger datasets:

```bash
# Increase Spark resources
export SPARK_DRIVER_MEMORY=4g
export SPARK_EXECUTOR_MEMORY=4g

# Increase Kafka throughput
# Edit docker-compose.yml:
# KAFKA_NUM_PARTITIONS: 8
# KAFKA_DEFAULT_REPLICATION_FACTOR: 1
```

## 📚 Additional Resources

- [Apache Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Kafka Python Client Documentation](https://kafka-python.readthedocs.io/)
- [Fraud Detection Patterns](https://www.confluent.io/blog/fraud-detection-and-prevention-with-apache-kafka-and-machine-learning/)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes and test locally
4. Submit a pull request

## 📄 License

This project is for educational and development purposes.