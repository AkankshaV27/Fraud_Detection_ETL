from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, sum, count, when, udf, window, from_json, struct, to_json, expr
# NOTE: Added necessary types for the from_json parsing to be runnable
from pyspark.sql.types import DoubleType, StructType, StructField, StringType, BooleanType, IntegerType 
import logging
import os
import pickle # Used to load serialized models (e.g., scikit-learn, XGBoost)
import pandas as pd # Used for feature preparation before ML inference

# Set up logging for better tracking in the cluster logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURATION ---
# Updated for Azure Event Hubs compatibility (port 9093 with SASL_SSL)
KAFKA_BOOTSTRAP_SERVERS = "my-kafka-instance.servicebus.windows.net:9093" 
KAFKA_TRANSACTIONS_TOPIC = "raw_transactions"
KAFKA_ALERTS_TOPIC = "fraud_alerts"
SNOWFLAKE_TABLE = "STAGING.REALTIME_TXN_FRAUD_SCORES"
CHECKPOINT_LOCATION = "/Volumes/promates-test-data/default/checkpoint-test-data"
MODEL_PATH = "/dbfs/models/current_fraud_model.pkl"

# Azure Security Configuration (Using Databricks Secrets)
SECRET_SCOPE = "kafka-scope"
SECRET_KEY = "event-hubs-conn-string"

# Default fallback threshold if the model or its configuration fails
ALERT_THRESHOLD = 85.0 

# Initialize Spark Session (automatically handled by Databricks, but good practice)
spark = SparkSession.builder.appName("RealTimeFraudDetection").getOrCreate()

# Suppress excessive informational logs from Spark/Kafka
spark.conf.set("spark.sql.shuffle.partitions", "200")

# --- KAFKA SECURITY SETUP ---
# Databricks-compatible Event Hubs configuration
try:
    # In Databricks, use this to retrieve connection string securely:
    # EVENT_HUBS_CONN_STRING = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)

    # For development/testing, require the connection string via environment variable
    EVENT_HUBS_CONN_STRING = os.getenv("EVENT_HUBS_CONN_STRING")
    if not EVENT_HUBS_CONN_STRING:
        raise ValueError("EVENT_HUBS_CONN_STRING environment variable is not set.")
    
    # Construct JAAS config for Databricks - proper escaping is critical
    KAFKA_SASL_JAAS_CFG = f'org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="{EVENT_HUBS_CONN_STRING}";'
    
    logging.info("Kafka security configuration successfully generated.")

except Exception as e:
    logging.error(f"FATAL: Failed to retrieve Kafka credentials. Error: {e}")
    KAFKA_SASL_JAAS_CFG = None 
# --- END KAFKA SECURITY SETUP ---

# --- 1. MODEL LOAD & SETUP (EXECUTED ONCE PER CLUSTER/DRIVER) ---
def load_ml_model(path):
    """
    Mocks loading a serialized ML model object from DBFS.
    In production, this would use pickle/joblib/MLflow artifact functions.
    """
    logging.info(f"Attempting to load ML model from {path}...")
    try:
        # MOCK: Replace this with actual model loading from the path
        # with open(path, 'rb') as f:
        #     model = pickle.load(f)
        
        # Define a mock model class that provides the .predict() method
        class MockFraudModel:
            def predict(self, feature_vector):
                """Mocks the output of a real ML model."""
                # Note: feature_vector is a tuple/array of (velocity, amount, is_foreign)
                velocity_count, amount, is_foreign = feature_vector
                
                # Replicating the previous rule-based score for demonstration:
                base_score = 50
                velocity_impact = velocity_count * 10 
                
                amount_impact = 0
                if amount > 500:
                    amount_impact = 20
                elif amount > 2000:
                    amount_impact = 35

                foreign_impact = 0
                if is_foreign:
                    foreign_impact = 15

                final_score = base_score + velocity_impact + amount_impact + foreign_impact
                return min(final_score, 100) # Return the calculated score

        return MockFraudModel()
    
    except Exception as e:
        logging.error(f"FATAL: Could not load ML model from {path}. Error: {e}")
        return None 

# The actual model object loaded globally on the driver
LOADED_MODEL = load_ml_model(MODEL_PATH)


# --- 2. DEFINE FRAUD SCORING LOGIC (MOCK UDF) ---
# In a production pipeline, this UDF would call the loaded ML model for scoring.
# Note: For high performance, this should be a Pandas UDF (Vectorized UDF).
def predict_fraud_score(velocity_count, amount, is_foreign):
    """
    UDF that calls the loaded ML model for real-time inference on a single row.
    """
    if LOADED_MODEL:
        # In a real model, the input would be a Pandas Series/DataFrame row.
        # Here we pass the features as a tuple to the mock model's predict method.
        features = (velocity_count, amount, is_foreign)
        try:
            score = LOADED_MODEL.predict(features)
            return float(score)
        except Exception as e:
            logging.warning(f"Error during model prediction: {e}")
            return ALERT_THRESHOLD # Return a high score on error to trigger review
    else:
        # Fallback score if model failed to load
        return 50.0 
 
# Register the scoring function as a UDF
# Renamed UDF to reflect ML prediction
fraud_score_udf = udf(predict_fraud_score, DoubleType())


# --- 3. STREAM READ: INGESTION FROM KAFKA ---
try:
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TRANSACTIONS_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("kafka.security.protocol", "SASL_SSL") \
        .option("kafka.sasl.mechanism", "PLAIN") \
        .option("kafka.sasl.jaas.config", KAFKA_SASL_JAAS_CFG) \
        .option("kafka.ssl.endpoint.identification.algorithm", "https") \
        .option("kafka.request.timeout.ms", "60000") \
        .option("kafka.session.timeout.ms", "30000") \
        .option("kafka.api.version.request", "false") \
        .load()
    logging.info("Successfully connected to Kafka stream.")
except Exception as e:
    logging.error(f"Error reading from Kafka: {e}")
    # Exit gracefully if Kafka connection fails
    exit(1)

# Schema parsing and basic cleanup
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as json_payload", "timestamp") \
    .select(
        col("timestamp").alias("kafka_ingestion_time"),
        col("json_payload")
    )

# Assume the JSON payload contains: txn_id, card_id, amount, is_foreign_txn
# NOTE: Using the imported StructType/Fields here.
df_events = df_parsed.withColumn("data", from_json(col("json_payload"), 
    StructType([
        StructField("txn_id", StringType(), True),
        StructField("card_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("is_foreign_txn", BooleanType(), True),
    ])
)).select(
    "kafka_ingestion_time",
    col("data.txn_id"),
    col("data.card_id"),
    col("data.amount"),
    col("data.is_foreign_txn")
).withWatermark("kafka_ingestion_time", "1 minute")

# --- 4. STREAM TRANSFORM: FEATURE ENGINEERING (Velocity) ---

# 1. Apply watermark to the events stream. This allows the subsequent aggregation to clean its state.
df_events_with_watermark = df_events.withWatermark("kafka_ingestion_time", "1 minute")

# 2. Calculate real-time velocity (count of transactions per card in a 30-second window)
# This is a stateful aggregation.
df_velocity = df_events_with_watermark.groupBy(
    window(col("kafka_ingestion_time"), "30 seconds", "10 seconds").alias("velocity_window"),
    col("card_id")
).agg(
    count("txn_id").alias("velocity_count_30s")
)

# 3. Explicitly define the watermark on the velocity stream using the window's end time.
# This makes the watermarking key a clear timestamp column, which Spark prefers for managing the join state.
df_velocity_with_watermark = df_velocity \
    .withColumn("velocity_end_time", col("velocity_window.end")) \
    .withWatermark("velocity_end_time", "1 minute")


# 4. Perform the Left Outer Join: Event Stream (Left) to Velocity Stream (Right/Nullable)
# We must use a time-range condition that includes a watermarked column from the nullable side.

df_enriched = df_events_with_watermark.alias("events").join(
    df_velocity_with_watermark.alias("velocity"),
    expr("""
        events.card_id = velocity.card_id AND
        events.kafka_ingestion_time >= velocity.velocity_end_time - interval 30 seconds AND
        events.kafka_ingestion_time < velocity.velocity_end_time
    """),
    "leftOuter"
).select(
    col("events.txn_id"),
    col("events.card_id"),
    col("events.amount"),
    col("events.is_foreign_txn"),
    col("velocity.velocity_count_30s").cast(IntegerType()).alias("velocity_count_30s"),
    current_timestamp().alias("processing_time")
).na.fill(0, ["velocity_count_30s"])

# --- 5. SCORING ---
df_scored = df_enriched.withColumn(
    "fraud_score",
    fraud_score_udf(col("velocity_count_30s"), col("amount"), col("is_foreign_txn"))
).withColumn(
    "is_alert",
    when(col("fraud_score") >= lit(ALERT_THRESHOLD), lit(True)).otherwise(lit(False))
)

# --- 6. STREAM WRITE: DUAL SINKS ---

# A. High-Risk Sink (Kafka for Instant Alerts)
df_alerts = df_scored.filter(col("is_alert") == True) \
    .select(
        col("txn_id").alias("key"),
        to_json(struct(
            col("txn_id"), 
            col("card_id"), 
            col("fraud_score"), 
            col("processing_time")
        )).alias("value")
    )

query_alerts = df_alerts.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", KAFKA_ALERTS_TOPIC) \
    .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/alerts") \
    .outputMode("append") \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", KAFKA_SASL_JAAS_CFG) \
    .option("kafka.ssl.endpoint.identification.algorithm", "https") \
    .option("kafka.request.timeout.ms", "60000") \
    .option("kafka.session.timeout.ms", "30000") \
    .option("kafka.api.version.request", "false") \
    .start()
logging.info("Alert sink to Kafka started.")


# B. Audit Sink (Snowflake/Delta for Historical Data & ML Training)
# Use Delta Lake as an intermediate sink for optimized writing to Snowflake
df_audit = df_scored.select("txn_id", "card_id", "amount", "fraud_score", "velocity_count_30s", "is_alert", "processing_time")

query_audit = df_audit.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/audit") \
    .option("path", "/mnt/delta/fraud_audit_staging") \
    .start()
logging.info("Audit sink to Delta Lake staging started.")

# NOTE: A separate, slower batch job (managed by Airflow) would move data from 
# Delta Staging to the final Snowflake table for cost efficiency.

# Wait for the streams to terminate
query_alerts.awaitTermination()
query_audit.awaitTermination()
