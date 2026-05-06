import dlt
from pyspark.sql.functions import col, when, lit, hour, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

ADLS_ROOT = spark.conf.get("adls_root")   # Set in DLT pipeline config

sensor_schema = StructType([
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


@dlt.table(name="bronze_sensor_events", comment="Raw sensor events from Kafka via ADLS")
def bronze_sensor_events():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{ADLS_ROOT}/schemas/bronze")
        .load(f"{ADLS_ROOT}/bronze/sensor_events/")
    )


@dlt.table(name="silver_sensor_clean", comment="Validated, enriched sensor data")
@dlt.expect_or_drop("valid_air_temp", "Air_temperature_K BETWEEN 290 AND 320")
@dlt.expect_or_drop("valid_torque", "Torque_Nm IS NOT NULL AND Torque_Nm > 0")
@dlt.expect_or_drop("valid_speed", "Rotational_speed_rpm BETWEEN 0 AND 3000")
@dlt.expect_or_drop("no_duplicate_event", "event_id IS NOT NULL")
def silver_sensor_clean():
    return (
        dlt.read_stream("bronze_sensor_events")
        .dropDuplicates(["event_id"])
        .withColumn("temp_delta_K",
            col("Process_temperature_K") - col("Air_temperature_K"))
        .withColumn("torque_per_rpm",
            when(col("Rotational_speed_rpm") > 0,
                 col("Torque_Nm") / col("Rotational_speed_rpm"))
            .otherwise(lit(0.0)))
        .withColumn("failure_type",
            when(col("TWF") == 1, lit("ToolWear"))
            .when(col("HDF") == 1, lit("HeatDissipation"))
            .when(col("PWF") == 1, lit("PowerFailure"))
            .when(col("OSF") == 1, lit("Overstrain"))
            .when(col("RNF") == 1, lit("Random"))
            .otherwise(lit("None")))
        .withColumn("event_hour", hour(current_timestamp()))
        .withColumn("is_high_risk",
            when((col("Tool_wear_min") > 200) | (col("Torque_Nm") > 60), lit(1))
            .otherwise(lit(0)))
    )


@dlt.table(name="gold_failure_analytics", comment="Hourly aggregates by machine type")
def gold_failure_analytics():
    from pyspark.sql.functions import avg, max, min, sum, count, stddev
    return (
        dlt.read("silver_sensor_clean")
        .groupBy("Type", "event_hour")
        .agg(
            avg("Rotational_speed_rpm").alias("avg_rpm"),
            avg("Torque_Nm").alias("avg_torque"),
            max("Tool_wear_min").alias("max_tool_wear"),
            avg("temp_delta_K").alias("avg_temp_delta"),
            stddev("Torque_Nm").alias("stddev_torque"),
            sum("Machine_failure").alias("total_failures"),
            count("*").alias("total_readings"),
            avg("is_high_risk").alias("high_risk_ratio")
        )
    )