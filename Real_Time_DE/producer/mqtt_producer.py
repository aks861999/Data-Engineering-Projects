import csv, json, time, os
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = "factory/sensor/milling"

client = mqtt.Client()
client.connect(MQTT_HOST, MQTT_PORT, 60)
client.loop_start()

count = 0
with open("data/ai4i2020.csv") as f:
    for row in csv.DictReader(f):
        row["event_ts"] = time.time()
        payload = json.dumps(row)
        client.publish(TOPIC, payload)
        count += 1
        if count % 100 == 0:
            print(f"MQTT: Published {count} events")
        time.sleep(0.1)

client.loop_stop()
client.disconnect()
print(f"MQTT Done: {count} events")