#!/bin/bash
# Start PySpark with Kafka integration

source "/Users/tejuvadlamannati/fraud-detection-etl/setup-env.sh"

echo "🚀 Starting PySpark with Kafka integration..."

$SPARK_HOME/bin/pyspark \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
    --driver-memory 2g \
    --executor-memory 2g \
    --conf "spark.sql.streaming.checkpointLocation=/tmp/spark-checkpoints" \
    --conf "spark.sql.adaptive.enabled=true"
