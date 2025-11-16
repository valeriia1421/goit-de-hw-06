from kafka.admin import KafkaAdminClient, NewTopic

# Унікальний ідентифікатор
SUFFIX = "lera_04"

# Імена топіків із суфіксом
TOPICS = [
    f"building_sensors_{SUFFIX}",
    f"temperature_alerts_{SUFFIX}",
    f"humidity_alerts_{SUFFIX}"
]

admin_client = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="python_kafka_setup"
)

# Створюємо топіки (1 партиція, 1 репліка)
topic_list = [NewTopic(name=topic, num_partitions=1, replication_factor=1) for topic in TOPICS]

try:
    admin_client.create_topics(new_topics=topic_list, validate_only=False)
    print("Топіки успішно створені:")
    for t in TOPICS:
        print(f" - {t}")
except Exception as e:
    print("⚠️ Виникла помилка:", e)
finally:
    admin_client.close()


import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer

# Налаштування
BOOTSTRAP_SERVER = "localhost:9092"   # змінити якщо інший порт
TOPIC_NAME = "building_sensors_lera_01"  # змінити під свій топік

# Генеруємо унікальний ID датчика (залишається однаковим під час запуску)
sensor_id = str(uuid.uuid4())[:8]

# Налаштовуємо продюсера
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print(f"📡 Sensor started! ID = {sensor_id}")
print(f"Sending data to topic: {TOPIC_NAME}")
print("Press CTRL+C to stop...\n")

try:
    while True:
        data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.utcnow().isoformat(),
            "temperature": random.randint(25, 45),
            "humidity": random.randint(15, 85)
        }

        producer.send(TOPIC_NAME, data)
        producer.flush()

        print(f"➡️ Sent: {data}")

        time.sleep(2)  # зміни інтервал при потребі

except KeyboardInterrupt:
    print("\n⛔ Sensor stopped.")
finally:
    producer.close()
