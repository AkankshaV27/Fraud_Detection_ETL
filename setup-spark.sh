#!/bin/bash

# Spark Local Setup Script for Fraud Detection Pipeline
# This script sets up a local Spark environment with Kafka integration

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

SPARK_VERSION="4.0.1"
HADOOP_VERSION="3"
SCALA_VERSION="2.13"
KAFKA_VERSION="2.8.2"
JAVA_VERSION="11"

SPARK_HOME="${HOME}/spark"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo -e "${BLUE}=== Setting up Local Spark Environment ===${NC}"
echo -e "${BLUE}Project directory: $PROJECT_DIR${NC}"

# Function to check if command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Function to check Java installation
check_java() {
    echo -e "${BLUE}🔍 Checking Java installation...${NC}"
    
    if command_exists java; then
        java_version=$(java -version 2>&1 | head -n1 | cut -d'"' -f2 | cut -d'.' -f1-2)
        echo -e "${GREEN}✅ Java found: $java_version${NC}"
        
        if [[ "$java_version" == "11"* ]] || [[ "$java_version" == "1.8"* ]] || [[ "$java_version" == "17"* ]]; then
            echo -e "${GREEN}✅ Java version is compatible${NC}"
            return 0
        else
            echo -e "${YELLOW}⚠️  Java version might not be optimal for Spark${NC}"
        fi
    else
        echo -e "${RED}❌ Java not found!${NC}"
        echo -e "${YELLOW}💡 Install Java 11 or 17:${NC}"
        echo -e "  macOS: brew install openjdk@11"
        echo -e "  Linux: sudo apt-get install openjdk-11-jdk"
        return 1
    fi
}

# Function to download and setup Spark
setup_spark() {
    echo -e "${BLUE}🚀 Setting up Apache Spark...${NC}"
    
    if [ -d "$SPARK_HOME" ]; then
        echo -e "${YELLOW}⚠️  Spark directory already exists at $SPARK_HOME${NC}"
        read -p "Remove and reinstall? (y/N): " -n 1 -r
        echo
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            rm -rf "$SPARK_HOME"
        else
            echo -e "${BLUE}🔄 Using existing Spark installation${NC}"
            return 0
        fi
    fi
    
    # Download Spark
    SPARK_TAR="spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz"
    SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_TAR}"
    
    echo -e "${BLUE}⬇️  Downloading Spark ${SPARK_VERSION}...${NC}"
    cd "${HOME}"
    
    if command_exists curl; then
        curl -L -O "$SPARK_URL"
    elif command_exists wget; then
        wget "$SPARK_URL"
    else
        echo -e "${RED}❌ Neither curl nor wget found!${NC}"
        return 1
    fi
    
    # Extract Spark
    echo -e "${BLUE}📦 Extracting Spark...${NC}"
    tar -xzf "$SPARK_TAR"
    mv "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" "spark"
    rm "$SPARK_TAR"
    
    echo -e "${GREEN}✅ Spark installed at $SPARK_HOME${NC}"
}

# Function to download required JAR files
download_jars() {
    echo -e "${BLUE}📚 Downloading required JAR files...${NC}"
    
    JARS_DIR="$SPARK_HOME/jars"
    
    # Kafka integration JARs
    KAFKA_JAR="spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"
    KAFKA_CLIENTS_JAR="kafka-clients-${KAFKA_VERSION}.jar"
    COMMONS_POOL2_JAR="commons-pool2-2.12.0.jar"
    SPARK_TOKEN_JAR="spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"
    
    echo -e "${BLUE}⬇️  Downloading Kafka integration JARs...${NC}"
    
    # Maven Central base URL
    MAVEN_BASE="https://repo1.maven.org/maven2"
    
    # Download Spark Kafka JAR
    if [ ! -f "$JARS_DIR/$KAFKA_JAR" ]; then
        curl -L -o "$JARS_DIR/$KAFKA_JAR" \
            "$MAVEN_BASE/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/$KAFKA_JAR"
    fi
    
    # Download Kafka Clients JAR
    if [ ! -f "$JARS_DIR/$KAFKA_CLIENTS_JAR" ]; then
        curl -L -o "$JARS_DIR/$KAFKA_CLIENTS_JAR" \
            "$MAVEN_BASE/org/apache/kafka/kafka-clients/${KAFKA_VERSION}/$KAFKA_CLIENTS_JAR"
    fi
    
    # Download Commons Pool2 JAR
    if [ ! -f "$JARS_DIR/$COMMONS_POOL2_JAR" ]; then
        curl -L -o "$JARS_DIR/$COMMONS_POOL2_JAR" \
            "$MAVEN_BASE/org/apache/commons/commons-pool2/2.12.0/$COMMONS_POOL2_JAR"
    fi
    
    # Download Spark Token Provider JAR
    if [ ! -f "$JARS_DIR/$SPARK_TOKEN_JAR" ]; then
        curl -L -o "$JARS_DIR/$SPARK_TOKEN_JAR" \
            "$MAVEN_BASE/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/$SPARK_TOKEN_JAR"
    fi
    
    echo -e "${GREEN}✅ JAR files downloaded${NC}"
}

# Function to create Spark configuration
create_spark_config() {
    echo -e "${BLUE}⚙️  Creating Spark configuration...${NC}"
    
    CONF_DIR="$SPARK_HOME/conf"
    
    # Create spark-defaults.conf
    cat > "$CONF_DIR/spark-defaults.conf" << EOF
# Spark Configuration for Fraud Detection Pipeline
spark.master                     local[*]
spark.app.name                   FraudDetectionPipeline
spark.driver.memory              2g
spark.executor.memory            2g
spark.sql.streaming.checkpointLocation    /tmp/spark-checkpoints
spark.sql.adaptive.enabled       true
spark.sql.adaptive.coalescePartitions.enabled    true
spark.serializer                 org.apache.spark.serializer.KryoSerializer

# Kafka Configuration
spark.jars.packages              org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION}

# Logging
spark.sql.streaming.ui.enabled   true
spark.sql.streaming.ui.retainedBatches    100

# Memory optimization for streaming
spark.sql.streaming.stateStore.maintenanceInterval    60s
spark.sql.streaming.stateStore.minDeltasForSnapshot   10
EOF

    # Create log4j2.properties to reduce verbose logging
    cat > "$CONF_DIR/log4j2.properties" << EOF
# Set everything to be logged to the console
rootLogger.level = WARN
rootLogger.appenderRef.stdout.ref = console

# Console appender configuration
appender.console.type = Console
appender.console.name = console
appender.console.target = SYSTEM_OUT
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n

# Set the default spark-shell log level to WARN
logger.repl.name = org.apache.spark.repl.Main
logger.repl.level = WARN

# Settings to quiet third party logs that are too verbose
logger.jetty1.name = org.sparkproject.jetty
logger.jetty1.level = WARN
logger.jetty2.name = org.sparkproject.jetty.util.component.AbstractLifeCycle
logger.jetty2.level = ERROR
logger.replexprTyper.name = org.apache.spark.repl.SparkIMain\$exprTyper
logger.replexprTyper.level = INFO
logger.replSparkILoopInterpreter.name = org.apache.spark.repl.SparkILoop\$SparkILoopInterpreter
logger.replSparkILoopInterpreter.level = INFO
logger.parquet1.name = org.apache.parquet
logger.parquet1.level = ERROR
logger.parquet2.name = parquet
logger.parquet2.level = ERROR

# Suppress Kafka client logs
logger.kafka.name = org.apache.kafka
logger.kafka.level = WARN
EOF

    echo -e "${GREEN}✅ Spark configuration created${NC}"
}

# Function to create environment setup script
create_env_script() {
    echo -e "${BLUE}📝 Creating environment setup script...${NC}"
    
    cat > "$PROJECT_DIR/setup-env.sh" << EOF
#!/bin/bash
# Environment setup for Fraud Detection Pipeline

export SPARK_HOME="$SPARK_HOME"
export PATH="\$SPARK_HOME/bin:\$SPARK_HOME/sbin:\$PATH"
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3

# Java settings
export JAVA_HOME=\$(java -XshowSettings:properties -version 2>&1 > /dev/null | grep 'java.home' | awk '{print \$3}')

# Spark settings for local development
export SPARK_LOCAL_IP=127.0.0.1

echo "🚀 Spark environment configured!"
echo "SPARK_HOME: \$SPARK_HOME"
echo "JAVA_HOME: \$JAVA_HOME"
echo "Python: \$(python3 --version)"

# Test Spark installation
echo "🧪 Testing Spark installation..."
\$SPARK_HOME/bin/spark-submit --version

echo "✅ Environment ready! You can now run Spark applications."
EOF

    chmod +x "$PROJECT_DIR/setup-env.sh"
    echo -e "${GREEN}✅ Environment script created at $PROJECT_DIR/setup-env.sh${NC}"
}

# Function to install Python dependencies
setup_python_deps() {
    echo -e "${BLUE}🐍 Setting up Python dependencies...${NC}"
    
    # Create requirements.txt if it doesn't exist
    if [ ! -f "$PROJECT_DIR/requirements.txt" ]; then
        cat > "$PROJECT_DIR/requirements.txt" << EOF
# Core Spark dependencies
pyspark==${SPARK_VERSION}

# Kafka integration
kafka-python==2.0.2

# Data processing
pandas==2.0.3
numpy==1.25.2

# Serialization
pyarrow==14.0.1

# Optional: Delta Lake
delta-spark==3.0.0

# Optional: Jupyter for interactive development
jupyter==1.0.0
notebook==7.0.6

# Logging and monitoring
py4j==0.10.9.7

# Testing
pytest==7.4.3
pytest-mock==3.12.0
EOF
    fi
    
    echo -e "${BLUE}📦 Installing Python packages...${NC}"
    if command_exists pip3; then
        pip3 install -r "$PROJECT_DIR/requirements.txt"
    elif command_exists pip; then
        pip install -r "$PROJECT_DIR/requirements.txt"
    else
        echo -e "${RED}❌ pip not found! Please install Python pip${NC}"
        return 1
    fi
    
    echo -e "${GREEN}✅ Python dependencies installed${NC}"
}

# Function to create a Spark startup script
create_spark_scripts() {
    echo -e "${BLUE}📝 Creating Spark utility scripts...${NC}"
    
    # Create PySpark startup script
    cat > "$PROJECT_DIR/start-pyspark.sh" << EOF
#!/bin/bash
# Start PySpark with Kafka integration

source "$PROJECT_DIR/setup-env.sh"

echo "🚀 Starting PySpark with Kafka integration..."

\$SPARK_HOME/bin/pyspark \\
    --packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION} \\
    --driver-memory 2g \\
    --executor-memory 2g \\
    --conf "spark.sql.streaming.checkpointLocation=/tmp/spark-checkpoints" \\
    --conf "spark.sql.adaptive.enabled=true"
EOF

    chmod +x "$PROJECT_DIR/start-pyspark.sh"

    # Create Spark Submit script for the fraud detection pipeline
    cat > "$PROJECT_DIR/run-fraud-detection.sh" << EOF
#!/bin/bash
# Run the fraud detection pipeline

source "$PROJECT_DIR/setup-env.sh"

echo "🕵️‍♂️ Starting Fraud Detection Pipeline..."

\$SPARK_HOME/bin/spark-submit \\
    --packages org.apache.spark:spark-sql-kafka-0-10_${SCALA_VERSION}:${SPARK_VERSION} \\
    --driver-memory 2g \\
    --executor-memory 2g \\
    --conf "spark.sql.streaming.checkpointLocation=/tmp/spark-checkpoints" \\
    --conf "spark.sql.adaptive.enabled=true" \\
    --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \\
    --py-files \$(ls -1 *.py | grep -v fraud_detection_etl.py | tr '\n' ',' | sed 's/,$//') \\
    fraud_detection_etl_local.py
EOF

    chmod +x "$PROJECT_DIR/run-fraud-detection.sh"
    
    echo -e "${GREEN}✅ Spark scripts created${NC}"
}

# Main installation function
main() {
    echo -e "${BLUE}Starting Spark setup process...${NC}"
    
    # Check prerequisites
    if ! check_java; then
        exit 1
    fi
    
    # Setup Spark
    setup_spark
    
    # Download required JARs
    download_jars
    
    # Create configuration
    create_spark_config
    
    # Setup Python dependencies
    setup_python_deps
    
    # Create utility scripts
    create_env_script
    create_spark_scripts
    
    echo
    echo -e "${GREEN}🎉 Spark setup completed successfully!${NC}"
    echo
    echo -e "${YELLOW}Next steps:${NC}"
    echo -e "1. Source the environment: ${BLUE}source setup-env.sh${NC}"
    echo -e "2. Start Kafka: ${BLUE}docker-compose up -d kafka${NC}"
    echo -e "3. Setup Kafka topics: ${BLUE}./kafka-topics.sh setup${NC}"
    echo -e "4. Start PySpark: ${BLUE}./start-pyspark.sh${NC}"
    echo -e "5. Run fraud detection: ${BLUE}./run-fraud-detection.sh${NC}"
    echo
    echo -e "${BLUE}Spark Home: $SPARK_HOME${NC}"
    echo -e "${BLUE}Spark UI will be available at: http://localhost:4040${NC}"
    echo -e "${BLUE}Kafka UI will be available at: http://localhost:8080${NC}"
}

# Run the main function
main "$@"
