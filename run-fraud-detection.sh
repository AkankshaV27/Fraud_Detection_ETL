#!/bin/bash
# Run the fraud detection pipeline

source "/Users/tejuvadlamannati/fraud-detection-etl/setup-env.sh"

echo "🕵️‍♂️ Starting Fraud Detection Pipeline..."

$SPARK_HOME/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
    --driver-memory 2g \
    --executor-memory 2g \
    --conf "spark.sql.streaming.checkpointLocation=/tmp/spark-checkpoints" \
    --conf "spark.sql.adaptive.enabled=true" \
    --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
    --py-files $(ls -1 *.py | grep -v fraud_detection_etl.py | tr '\n' ',' | sed 's/,$//') \
    fraud_detection_etl_local.py
