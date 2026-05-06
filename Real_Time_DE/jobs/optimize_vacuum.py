import os
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from delta import configure_spark_with_delta_pip

DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")

builder = SparkSession.builder \
    .appName("DeltaMaintenance") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

tables = {
    "bronze": f"{DELTA_ROOT}/bronze/sensor_events",
    "silver": f"{DELTA_ROOT}/silver/sensor_clean",
    "gold_fact": f"{DELTA_ROOT}/gold/fact_sensor_readings",
    "gold_agg": f"{DELTA_ROOT}/gold/failure_analytics",
}

for name, path in tables.items():
    dt = DeltaTable.forPath(spark, path)
    print(f"OPTIMIZE + Z-ORDER: {name}")
    spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY (Machine_failure)")
    print(f"VACUUM (7 days): {name}")
    dt.vacuum(retentionHours=168)
    print(f"History: {name}")
    dt.history(5).show(truncate=False)

print("Delta maintenance complete.")