import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, hour, to_timestamp
from delta import configure_spark_with_delta_pip

DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")

builder = SparkSession.builder \
    .appName("SilverTransform") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# --- Load Bronze ---
df_bronze = spark.read.format("delta").load(f"{DELTA_ROOT}/bronze/sensor_events")
print(f"Bronze row count: {df_bronze.count()}")

# --- Data Quality + Transformations ---
df_silver = df_bronze \
    .dropDuplicates(["UDI", "event_id"]) \
    .filter(col("Air_temperature_K").between(290, 320)) \
    .filter(col("Process_temperature_K").between(295, 325)) \
    .filter(col("Torque_Nm").isNotNull()) \
    .filter(col("Rotational_speed_rpm").between(0, 3000)) \
    .filter(col("Tool_wear_min").between(0, 300)) \
    .withColumn("temp_delta_K",
        col("Process_temperature_K") - col("Air_temperature_K")) \
    .withColumn("torque_per_rpm",
        when(col("Rotational_speed_rpm") > 0,
             col("Torque_Nm") / col("Rotational_speed_rpm"))
        .otherwise(lit(0.0))) \
    .withColumn("failure_type",
        when(col("TWF") == 1, lit("ToolWear"))
        .when(col("HDF") == 1, lit("HeatDissipation"))
        .when(col("PWF") == 1, lit("PowerFailure"))
        .when(col("OSF") == 1, lit("Overstrain"))
        .when(col("RNF") == 1, lit("Random"))
        .otherwise(lit("None"))) \
    .withColumn("event_hour", hour(col("ingestion_ts"))) \
    .withColumn("is_high_risk",
        when((col("Tool_wear_min") > 200) | (col("Torque_Nm") > 60), lit(1))
        .otherwise(lit(0)))

print(f"Silver row count after quality filter: {df_silver.count()}")

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{DELTA_ROOT}/silver/sensor_clean")

print("Silver layer written successfully.")