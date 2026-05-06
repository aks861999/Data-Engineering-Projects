import csv, json, time, os
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "iot-sensor-events"
DELAY = float(os.getenv("PRODUCER_DELAY", "0.1"))  # 10 events/sec default

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3
)

print(f"Starting producer → {TOPIC} @ {BOOTSTRAP}")
count = 0
with open("data/ai4i2020.csv") as f:
    for row in csv.DictReader(f):
        row["event_ts"] = time.time()
        row["event_id"] = f"evt_{count:06d}"
        producer.send(TOPIC, value=row)
        count += 1
        if count % 100 == 0:
            print(f"  Sent {count} events...")
        time.sleep(DELAY)

producer.flush()
print(f"Done. Total events sent: {count}")