import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

# --- Config ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")       # swap to abfss:// for Azure
TOPIC = "iot-sensor-events"

# --- Schema (all 14 AI4I columns + metadata) ---
schema = StructType([
    StructField("UDI", IntegerType()),
    StructField("Product_ID", StringType()),
    StructField("Type", StringType()),
    StructField("Air_temperature_K", DoubleType()),
    StructField("Process_temperature_K", DoubleType()),
    StructField("Rotational_speed_rpm", IntegerType()),
    StructField("Torque_Nm", DoubleType()),
    StructField("Tool_wear_min", IntegerType()),
    StructField("Machine_failure", IntegerType()),
    StructField("TWF", IntegerType()),
    StructField("HDF", IntegerType()),
    StructField("PWF", IntegerType()),
    StructField("OSF", IntegerType()),
    StructField("RNF", IntegerType()),
    StructField("event_ts", DoubleType()),
    StructField("event_id", StringType()),
])

# --- Spark Session ---
spark = SparkSession.builder \
    .appName("BronzeIngestion") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "io.delta:delta-core_2.12:2.4.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --- Read from Kafka ---
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# --- Parse JSON ---
df_parsed = df_raw.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp").alias("kafka_ts"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    current_timestamp().alias("ingestion_ts")
).select("data.*", "kafka_ts", "kafka_partition", "kafka_offset", "ingestion_ts")

# --- Write Bronze ---
query = df_parsed.writeStream \
    .format("delta") \
    .option("checkpointLocation", f"{DELTA_ROOT}/checkpoints/bronze") \
    .option("mergeSchema", "true") \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start(f"{DELTA_ROOT}/bronze/sensor_events")

query.awaitTermination()