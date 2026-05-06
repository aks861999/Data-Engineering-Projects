import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, monotonically_increasing_id, lit, when,
    md5, concat_ws, current_timestamp
)
from delta import configure_spark_with_delta_pip

DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")

builder = SparkSession.builder \
    .appName("GoldStarSchema") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df_silver = spark.read.format("delta").load(f"{DELTA_ROOT}/silver/sensor_clean")

# ─── DIM: dim_machine ────────────────────────────────────────────
# Unique machine types derived from the dataset (L, M, H grades)
df_dim_machine = df_silver \
    .selectExpr("Type as machine_type", "Product_ID as product_id") \
    .dropDuplicates(["machine_type"]) \
    .withColumn("machine_id", monotonically_increasing_id()) \
    .withColumn("location", lit("Plant-A"))          # placeholder; extend with real data
    .withColumn("dim_created_ts", current_timestamp()) \
    .select("machine_id", "machine_type", "product_id", "location", "dim_created_ts")

df_dim_machine.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{DELTA_ROOT}/gold/dim_machine")

print(f"dim_machine rows: {df_dim_machine.count()}")

# ─── DIM: dim_failure_type ───────────────────────────────────────
failure_data = [
    (0, "NONE", "No Failure",              "operational"),
    (1, "TWF",  "Tool Wear Failure",        "mechanical"),
    (2, "HDF",  "Heat Dissipation Failure", "thermal"),
    (3, "PWF",  "Power Failure",            "electrical"),
    (4, "OSF",  "Overstrain Failure",       "mechanical"),
    (5, "RNF",  "Random Failure",           "unknown"),
]
df_dim_failure = spark.createDataFrame(
    failure_data,
    ["failure_id", "failure_code", "failure_label", "failure_category"]
).withColumn("dim_created_ts", current_timestamp())

df_dim_failure.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{DELTA_ROOT}/gold/dim_failure_type")

print(f"dim_failure_type rows: {df_dim_failure.count()}")

# ─── DIM: dim_date_hour ──────────────────────────────────────────
# Time dimension based on event_hour (0–23)
from pyspark.sql.functions import lpad
hours = [(h,) for h in range(24)]
df_dim_time = spark.createDataFrame(hours, ["event_hour"]) \
    .withColumn("hour_label", concat_ws(":", lpad(col("event_hour").cast("string"), 2, "0"), lit("00"))) \
    .withColumn("shift",
        when(col("event_hour").between(6, 13), lit("Morning"))
        .when(col("event_hour").between(14, 21), lit("Afternoon"))
        .otherwise(lit("Night"))) \
    .withColumn("is_peak_hour",
        when(col("event_hour").between(8, 17), lit(True)).otherwise(lit(False)))

df_dim_time.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{DELTA_ROOT}/gold/dim_date_hour")

print(f"dim_date_hour rows: {df_dim_time.count()}")

# ─── FACT: fact_sensor_readings ──────────────────────────────────
# Join silver with dims to resolve surrogate keys
df_fact = df_silver \
    .join(df_dim_machine.select("machine_id", "machine_type"),
          df_silver["Type"] == df_dim_machine["machine_type"], "left") \
    .join(
        df_dim_failure.select("failure_id", "failure_code"),
        df_silver["failure_type"] == df_dim_failure["failure_code"], "left"
    ) \
    .withColumn("reading_id", md5(concat_ws("_", col("event_id"), col("UDI").cast("string")))) \
    .selectExpr(
        "reading_id",
        "machine_id",
        "failure_id",
        "UDI as source_udi",
        "Air_temperature_K as air_temp_k",
        "Process_temperature_K as process_temp_k",
        "Rotational_speed_rpm as rotational_speed_rpm",
        "Torque_Nm as torque_nm",
        "Tool_wear_min as tool_wear_min",
        "temp_delta_K",
        "torque_per_rpm",
        "event_hour",
        "Machine_failure as failure_flag",
        "is_high_risk",
        "kafka_ts",
        "ingestion_ts"
    )

df_fact.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("event_hour") \
    .save(f"{DELTA_ROOT}/gold/fact_sensor_readings")

print(f"fact_sensor_readings rows: {df_fact.count()}")

# ─── Schema summary ──────────────────────────────────────────────
print("\n=== STAR SCHEMA SUMMARY ===")
for name, path in [
    ("dim_machine",          f"{DELTA_ROOT}/gold/dim_machine"),
    ("dim_failure_type",     f"{DELTA_ROOT}/gold/dim_failure_type"),
    ("dim_date_hour",        f"{DELTA_ROOT}/gold/dim_date_hour"),
    ("fact_sensor_readings", f"{DELTA_ROOT}/gold/fact_sensor_readings"),
]:
    df = spark.read.format("delta").load(path)
    print(f"\n{name} ({df.count()} rows):")
    df.printSchema()