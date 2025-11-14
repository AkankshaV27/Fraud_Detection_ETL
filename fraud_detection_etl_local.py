from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, sum, count, when, udf, window, from_json, struct, to_json, expr
from pyspark.sql.types import DoubleType, StructType, StructField, StringType, BooleanType, IntegerType 
import logging
import os
import pickle
import pandas as pd

# Set up logging for better tracking in the cluster logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- LOCAL CONFIGURATION ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9093"
KAFKA_TRANSACTIONS_TOPIC = "raw_transactions"
KAFKA_ALERTS_TOPIC = "fraud_alerts"
CHECKPOINT_LOCATION = "./fraud_detection_checkpoints"
MODEL_PATH = "./models/current_fraud_model.pkl"

# Default fallback threshold if the model or its configuration fails
ALERT_THRESHOLD = 85.0

# Initialize Spark Session with Kafka integration and conservative resource settings
spark = SparkSession.builder \
    .appName("LocalFraudDetection") \
    .config("spark.sql.adaptive.enabled", "false") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_LOCATION) \
    .config("spark.executor.memory", "1g") \
    .config("spark.driver.memory", "1g") \
    .config("spark.sql.streaming.stateStore.maintenanceInterval", "60s") \
    .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false") \
    .config("spark.sql.streaming.metricsEnabled", "false") \
    .getOrCreate()

# Suppress excessive informational logs from Spark/Kafka
spark.conf.set("spark.sql.shuffle.partitions", "2")  # Further reduced for stability
spark.sparkContext.setLogLevel("WARN")

logging.info("🚀 Spark session initialized for local fraud detection")

# --- 1. MODEL LOAD & SETUP ---
def load_ml_model(path):
    """
    Loads or creates a mock ML model for fraud detection.
    """
    logging.info(f"Attempting to load ML model from {path}...")
    try:
        # Create model directory if it doesn't exist
        os.makedirs(os.path.dirname(path), exist_ok=True)
        
        # Try to load existing model, or create a mock one
        if os.path.exists(path) and os.path.getsize(path) > 0:
            with open(path, 'rb') as f:
                model = pickle.load(f)
            logging.info("✅ Loaded existing ML model")
        else:
            # Create and save mock model
            class MockFraudModel:
                def predict(self, feature_vector):
                    """Enhanced mock fraud scoring with more realistic patterns."""
                    velocity_count, amount, is_foreign = feature_vector
                    
                    # Enhanced scoring logic
                    base_score = 30
                    
                    # Velocity scoring (high frequency = suspicious)
                    if velocity_count >= 10:
                        velocity_impact = 40
                    elif velocity_count >= 5:
                        velocity_impact = 25
                    elif velocity_count >= 3:
                        velocity_impact = 15
                    else:
                        velocity_impact = velocity_count * 3
                    
                    # Amount-based scoring
                    if amount > 10000:
                        amount_impact = 35
                    elif amount > 5000:
                        amount_impact = 25
                    elif amount > 1000:
                        amount_impact = 15
                    elif amount > 500:
                        amount_impact = 10
                    else:
                        amount_impact = 0
                    
                    # Foreign transaction impact
                    foreign_impact = 20 if is_foreign else 0
                    
                    # Combine factors
                    final_score = base_score + velocity_impact + amount_impact + foreign_impact
                    
                    # Add some randomness for realistic behavior
                    import random
                    final_score += random.randint(-5, 5)
                    
                    return min(max(final_score, 0), 100)
            
            model = MockFraudModel()
            
            # Save the model
            with open(path, 'wb') as f:
                pickle.dump(model, f)
            logging.info("✅ Created and saved new mock ML model")
        
        return model
    
    except Exception as e:
        logging.error(f"FATAL: Could not load/create ML model: {e}")
        return None

# Load the model - DISABLED to prevent Python worker crashes
# LOADED_MODEL = load_ml_model(MODEL_PATH)

# --- 2. FRAUD SCORING - Using built-in Spark functions instead of UDF ---
# Commenting out problematic Python UDF that was causing worker crashes
# def predict_fraud_score(velocity_count, amount, is_foreign):
#     """
#     UDF for real-time fraud scoring using the loaded ML model.
#     """
#     if LOADED_MODEL:
#         try:
#             features = (velocity_count or 0, amount or 0.0, is_foreign or False)
#             score = LOADED_MODEL.predict(features)
#             return float(score)
#         except Exception as e:
#             logging.warning(f"Error during model prediction: {e}")
#             return ALERT_THRESHOLD
#     else:
#         return 50.0

# Register the UDF - DISABLED
# fraud_score_udf = udf(predict_fraud_score, DoubleType())

# --- 3. KAFKA STREAM SETUP ---
def create_local_kafka_stream():
    """
    Create Kafka stream for local development with simplified configuration.
    """
    try:
        logging.info("🔌 Connecting to local Kafka...")
        
        df_raw = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TRANSACTIONS_TOPIC) \
            .option("startingOffsets", "earliest") \
            .option("failOnDataLoss", "false") \
            .option("maxOffsetsPerTrigger", "1000") \
            .load()
            
        logging.info("✅ Successfully connected to local Kafka stream")
        return df_raw
        
    except Exception as e:
        logging.error(f"❌ Error connecting to Kafka: {e}")
        logging.error("💡 Make sure Kafka is running: docker-compose up -d kafka")
        logging.error("💡 Make sure topics exist: ./kafka-topics.sh setup")
        raise e

# Create the stream
df_raw = create_local_kafka_stream()

# --- 4. DATA PARSING ---
# Parse JSON messages from Kafka
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_payload", "timestamp") \
    .select(
        col("timestamp").alias("kafka_ingestion_time"),
        col("json_payload")
    )

# Define the expected JSON schema
transaction_schema = StructType([
    StructField("txn_id", StringType(), True),
    StructField("card_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("is_foreign_txn", BooleanType(), True),
])

# Parse JSON and extract fields
df_events = df_parsed.withColumn("data", from_json(col("json_payload"), transaction_schema)) \
    .select(
        current_timestamp().alias("processing_time"),  # Use processing time instead of kafka time
        col("data.txn_id"),
        col("data.card_id"),
        col("data.amount"),
        col("data.is_foreign_txn")
    ).filter(col("txn_id").isNotNull())

logging.info("📊 Data parsing configured")

# --- 5. SIMPLIFIED PROCESSING (No complex joins or windows) ---
# For local development, use simple processing without stateful operations
df_enriched = df_events.select(
    col("txn_id"),
    col("card_id"),
    col("amount"),
    col("is_foreign_txn"),
    lit(1).cast(IntegerType()).alias("velocity_count"),  # Simple static value instead of complex calculation
    current_timestamp().alias("processing_time")
)

logging.info("📈 Simplified processing configured (no complex joins)")
logging.info("🔗 Event processing ready")

# --- 7. FRAUD SCORING ---
# Using Spark SQL expressions instead of Python UDF for stability
df_scored = df_enriched.withColumn(
    "fraud_score",
    # Simple rule-based scoring using built-in functions
    (col("velocity_count") * 15.0 +  # High velocity increases score
     when(col("amount") > 1000, col("amount") * 0.05).otherwise(col("amount") * 0.01) +  # Amount factor
     when(col("is_foreign_txn") == True, 30.0).otherwise(0.0))  # Foreign transaction penalty
    .alias("fraud_score")
).withColumn(
    "is_alert",
    when(col("fraud_score") >= lit(ALERT_THRESHOLD), lit(True)).otherwise(lit(False))
)

logging.info("🎯 Fraud scoring configured")

# --- 8. OUTPUT SINKS ---

# A. High-risk alerts to Kafka
df_alerts = df_scored.filter(col("is_alert") == True) \
    .select(
        col("txn_id").alias("key"),
        to_json(struct(
            col("txn_id"), 
            col("card_id"), 
            col("amount"),
            col("fraud_score"), 
            col("processing_time"),
            lit("FRAUD_ALERT").alias("alert_type")
        )).alias("value")
    )

# B. All transactions to console (for development)
df_console = df_scored.select(
    col("txn_id"),
    col("card_id"),
    col("amount"),
    col("velocity_count"),
    col("fraud_score"),
    col("is_alert"),
    col("processing_time")
)

# --- 9. START STREAMING QUERIES ---

logging.info("🚀 Starting streaming queries...")

# Console output for monitoring (development only)
console_query = df_console.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", "20") \
    .trigger(processingTime="10 seconds") \
    .start()

logging.info("📺 Console output started")

# Kafka alerts output
alerts_query = df_alerts.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", KAFKA_ALERTS_TOPIC) \
    .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/alerts") \
    .outputMode("append") \
    .trigger(processingTime="5 seconds") \
    .start()

logging.info("🚨 Fraud alerts output started")

# File output for audit trail
audit_query = df_scored.select("*") \
    .writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "./fraud_detection_audit") \
    .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/audit") \
    .trigger(processingTime="30 seconds") \
    .start()

logging.info("📁 Audit file output started")

# --- 10. MONITORING ---
def log_streaming_metrics():
    """Log streaming query metrics for monitoring."""
    import time
    
    while True:
        try:
            time.sleep(30)  # Log every 30 seconds
            
            for query in spark.streams.active:
                progress = query.lastProgress
                if progress:
                    logging.info(f"📊 Query {query.name}: "
                               f"inputRowsPerSecond={progress.get('inputRowsPerSecond', 0):.2f}, "
                               f"processedRowsPerSecond={progress.get('processedRowsPerSecond', 0):.2f}, "
                               f"batchDuration={progress.get('durationMs', {}).get('triggerExecution', 0)}ms")
        
        except Exception as e:
            logging.error(f"Error logging metrics: {e}")
            break

# Start metrics logging in background
import threading
metrics_thread = threading.Thread(target=log_streaming_metrics, daemon=True)
metrics_thread.start()

logging.info("📈 Metrics logging started")

# --- 11. MAIN EXECUTION ---
try:
    logging.info("🏁 Fraud detection pipeline is running!")
    logging.info("📺 Monitor console output above")
    logging.info("🌐 Spark UI: http://localhost:4040")
    logging.info("🔍 Kafka UI: http://localhost:8080")
    logging.info("🛑 Press Ctrl+C to stop")
    
    # Wait for all streams
    console_query.awaitTermination()
    
except KeyboardInterrupt:
    logging.info("🛑 Stopping fraud detection pipeline...")
    
    # Gracefully stop all queries
    for query in spark.streams.active:
        query.stop()
    
    logging.info("✅ Pipeline stopped successfully")
    
except Exception as e:
    logging.error(f"❌ Pipeline error: {e}")
    raise

finally:
    # Cleanup
    spark.stop()
    logging.info("🏁 Spark session closed")