import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, sum, count, stddev, hour
from delta import configure_spark_with_delta_pip

DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")

builder = SparkSession.builder \
    .appName("GoldAggregate") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df_silver = spark.read.format("delta").load(f"{DELTA_ROOT}/silver/sensor_clean")

# --- fact_sensor_readings ---
df_fact = df_silver.selectExpr(
    "UDI as reading_id",
    "Type as machine_type",
    "failure_type",
    "Air_temperature_K as air_temp_k",
    "Process_temperature_K as process_temp_k",
    "Rotational_speed_rpm as rotational_speed_rpm",
    "Torque_Nm as torque_nm",
    "Tool_wear_min as tool_wear_min",
    "event_hour",
    "Machine_failure as failure_flag",
    "temp_delta_K",
    "torque_per_rpm",
    "is_high_risk",
    "ingestion_ts"
)

df_fact.write.format("delta").mode("overwrite") \
    .save(f"{DELTA_ROOT}/gold/fact_sensor_readings")

# --- dim_machine ---
df_dim_machine = df_silver.selectExpr(
    "Type as machine_type",
    "Product_ID"
).dropDuplicates(["machine_type"])

df_dim_machine.write.format("delta").mode("overwrite") \
    .save(f"{DELTA_ROOT}/gold/dim_machine")

# --- dim_failure_type ---
failure_types = [
    ("1", "TWF", "Tool Wear Failure"),
    ("2", "HDF", "Heat Dissipation Failure"),
    ("3", "PWF", "Power Failure"),
    ("4", "OSF", "Overstrain Failure"),
    ("5", "RNF", "Random Failure"),
    ("0", "None", "No Failure"),
]
df_dim_failure = spark.createDataFrame(
    failure_types, ["failure_id", "failure_code", "failure_label"]
)
df_dim_failure.write.format("delta").mode("overwrite") \
    .save(f"{DELTA_ROOT}/gold/dim_failure_type")

# --- Hourly Aggregate (for Synapse/BI) ---
df_gold_agg = df_silver.groupBy(
    col("Type").alias("machine_type"),
    col("event_hour")
).agg(
    avg("Rotational_speed_rpm").alias("avg_rpm"),
    avg("Torque_Nm").alias("avg_torque"),
    max("Tool_wear_min").alias("max_tool_wear"),
    min("Air_temperature_K").alias("min_air_temp"),
    avg("temp_delta_K").alias("avg_temp_delta"),
    stddev("Torque_Nm").alias("stddev_torque"),
    sum("Machine_failure").alias("total_failures"),
    count("*").alias("total_readings"),
    avg("is_high_risk").alias("high_risk_ratio")
)

df_gold_agg.write.format("delta").mode("overwrite") \
    .save(f"{DELTA_ROOT}/gold/failure_analytics")

print("Gold layer written successfully.")