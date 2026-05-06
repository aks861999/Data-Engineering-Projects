import csv, json, time, os
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

SCHEMA_STR = """
{
  "type": "record",
  "name": "SensorEvent",
  "namespace": "com.predictive_maintenance",
  "fields": [
    {"name": "UDI", "type": "int"},
    {"name": "Product_ID", "type": "string"},
    {"name": "Type", "type": "string"},
    {"name": "Air_temperature_K", "type": "float"},
    {"name": "Process_temperature_K", "type": "float"},
    {"name": "Rotational_speed_rpm", "type": "int"},
    {"name": "Torque_Nm", "type": "float"},
    {"name": "Tool_wear_min", "type": "int"},
    {"name": "Machine_failure", "type": "int"},
    {"name": "TWF", "type": "int"},
    {"name": "HDF", "type": "int"},
    {"name": "PWF", "type": "int"},
    {"name": "OSF", "type": "int"},
    {"name": "RNF", "type": "int"},
    {"name": "event_ts", "type": "double"},
    {"name": "event_id", "type": "string"}
  ]
}
"""

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "iot-sensor-events-avro"

value_schema = avro.loads(SCHEMA_STR)
producer = AvroProducer(
    {
        "bootstrap.servers": BOOTSTRAP,
        "schema.registry.url": SCHEMA_REGISTRY_URL,
    },
    default_value_schema=value_schema,
)

count = 0
with open("data/ai4i2020.csv") as f:
    for row in csv.DictReader(f):
        record = {
            "UDI": int(row["UDI"]),
            "Product_ID": row["Product_ID"],
            "Type": row["Type"],
            "Air_temperature_K": float(row["Air_temperature_K"]),
            "Process_temperature_K": float(row["Process_temperature_K"]),
            "Rotational_speed_rpm": int(row["Rotational_speed_rpm"]),
            "Torque_Nm": float(row["Torque_Nm"]),
            "Tool_wear_min": int(row["Tool_wear_min"]),
            "Machine_failure": int(row["Machine_failure"]),
            "TWF": int(row["TWF"]),
            "HDF": int(row["HDF"]),
            "PWF": int(row["PWF"]),
            "OSF": int(row["OSF"]),
            "RNF": int(row["RNF"]),
            "event_ts": time.time(),
            "event_id": f"evt_{count:06d}",
        }
        producer.produce(topic=TOPIC, value=record)
        count += 1
        time.sleep(0.1)

producer.flush()
print(f"Avro producer done. Sent: {count}")