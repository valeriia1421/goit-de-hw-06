from kafka import KafkaConsumer
import json

TOPIC = "sensors_alerts_windowed"   # заміни на свій

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print(f"Listening topic: {TOPIC}")
for msg in consumer:
    print("Alert! ", msg.value)
