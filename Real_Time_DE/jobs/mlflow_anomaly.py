import os
import mlflow
import mlflow.sklearn
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import classification_report
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

DELTA_ROOT = os.getenv("DELTA_ROOT", "/delta")
MLFLOW_URI = os.getenv("MLFLOW_URI", "http://localhost:5000")

mlflow.set_tracking_uri(MLFLOW_URI)
mlflow.set_experiment("predictive-maintenance-anomaly")

builder = SparkSession.builder \
    .appName("AnomalyDetection") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

df_silver = spark.read.format("delta") \
    .load(f"{DELTA_ROOT}/silver/sensor_clean") \
    .toPandas()

features = [
    "Air_temperature_K", "Process_temperature_K",
    "Rotational_speed_rpm", "Torque_Nm",
    "Tool_wear_min", "temp_delta_K", "torque_per_rpm"
]
X = df_silver[features].fillna(0)
y_true = df_silver["Machine_failure"]

scaler = StandardScaler()
X_scaled = scaler.fit_transform(X)

CONTAMINATION = 0.06   # ~6% failure rate in AI4I dataset

with mlflow.start_run(run_name="isolation_forest_v1"):
    mlflow.log_param("contamination", CONTAMINATION)
    mlflow.log_param("n_estimators", 100)
    mlflow.log_param("features", features)

    model = IsolationForest(
        n_estimators=100,
        contamination=CONTAMINATION,
        random_state=42
    )
    model.fit(X_scaled)

    # IsolationForest returns -1 (anomaly) or 1 (normal) → map to 0/1
    preds_raw = model.predict(X_scaled)
    preds = np.where(preds_raw == -1, 1, 0)

    report = classification_report(y_true, preds, output_dict=True)
    mlflow.log_metric("precision_failure", report["1"]["precision"])
    mlflow.log_metric("recall_failure", report["1"]["recall"])
    mlflow.log_metric("f1_failure", report["1"]["f1-score"])

    mlflow.sklearn.log_model(model, "isolation_forest_model")
    print(f"Logged to MLflow: {mlflow.get_tracking_uri()}")
    print(classification_report(y_true, preds, target_names=["Normal", "Failure"]))