"""Step 2: Sensor data producer — simulates one IoT sensor."""

import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from configs import KAFKA_BROKER, TOPIC_BUILDING_SENSORS

# Each script run represents one sensor with a fixed ID
SENSOR_ID = random.randint(1000, 9999)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Sensor {SENSOR_ID} started. Sending data to '{TOPIC_BUILDING_SENSORS}'...")
print("Press Ctrl+C to stop.\n")

try:
    while True:
        data = {
            "sensor_id": SENSOR_ID,
            "timestamp": datetime.now().isoformat(),
            "temperature": round(random.uniform(25, 45), 1),
            "humidity": round(random.uniform(15, 85), 1),
        }
        producer.send(TOPIC_BUILDING_SENSORS, value=data)
        print(f"[Sensor {SENSOR_ID}] Sent: temp={data['temperature']}°C, "
              f"humidity={data['humidity']}%")
        time.sleep(2)
except KeyboardInterrupt:
    print(f"\nSensor {SENSOR_ID} stopped.")
finally:
    producer.close()
