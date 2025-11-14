#!/bin/bash
# Environment setup for Fraud Detection Pipeline

export SPARK_HOME="/Users/tejuvadlamannati/spark"
export PATH="$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3

command_exists() {
    command -v "$1" >/dev/null 2>&1
}

DEFAULT_JAVA_HOME="/Users/tejuvadlamannati/jdks/jdk-17.0.12+7/Contents/Home"
if [ -z "$JAVA_HOME" ] && [ -x "$DEFAULT_JAVA_HOME/bin/java" ]; then
    export JAVA_HOME="$DEFAULT_JAVA_HOME"
    export PATH="$JAVA_HOME/bin:$PATH"
fi

# Resolve JAVA_HOME or stop early so the caller sees a helpful message
if ! command_exists java; then
    echo "❌ Java not found on PATH. Install JDK 11/17 (e.g. 'brew install openjdk@11') and rerun."
    if [[ "${BASH_SOURCE[0]}" != "${0}" ]]; then
        return 1
    else
        exit 1
    fi
fi

if [ -z "$JAVA_HOME" ]; then
    java_home=$(java -XshowSettings:properties -version 2>&1 | awk -F'= ' '/java.home =/ {print $2; exit}')
    if [ -z "$java_home" ]; then
        echo "❌ Unable to determine JAVA_HOME from 'java -XshowSettings'."
        if [[ "${BASH_SOURCE[0]}" != "${0}" ]]; then
            return 1
        else
            exit 1
        fi
    fi
    export JAVA_HOME="$java_home"
fi

# Spark settings for local development
export SPARK_LOCAL_IP=127.0.0.1

echo "🚀 Spark environment configured!"
echo "SPARK_HOME: $SPARK_HOME"
echo "JAVA_HOME: $JAVA_HOME"
echo "Python: $(python3 --version)"

# Test Spark installation
echo "🧪 Testing Spark installation..."
$SPARK_HOME/bin/spark-submit --version

echo "✅ Environment ready! You can now run Spark applications."
