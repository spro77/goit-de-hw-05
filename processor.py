"""Step 3: Data processor — reads building_sensors, filters and sends alerts."""

import json
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
from configs import (
    KAFKA_BROKER,
    TOPIC_BUILDING_SENSORS,
    TOPIC_TEMPERATURE_ALERTS,
    TOPIC_HUMIDITY_ALERTS,
)

consumer = KafkaConsumer(
    TOPIC_BUILDING_SENSORS,
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="sensor_processor_group",
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Processor started. Listening to '{TOPIC_BUILDING_SENSORS}'...")
print("Press Ctrl+C to stop.\n")

try:
    for message in consumer:
        data = message.value
        sensor_id = data["sensor_id"]
        temperature = data["temperature"]
        humidity = data["humidity"]
        timestamp = data["timestamp"]

        print(f"[Received] Sensor {sensor_id}: temp={temperature}°C, humidity={humidity}%")

        # Check temperature threshold
        if temperature > 40:
            alert = {
                "sensor_id": sensor_id,
                "temperature": temperature,
                "humidity": humidity,
                "timestamp": timestamp,
                "alert_time": datetime.now().isoformat(),
                "message": f"Temperature alert! {temperature}°C exceeds threshold of 40°C",
            }
            producer.send(TOPIC_TEMPERATURE_ALERTS, value=alert)
            print(f"  -> TEMPERATURE ALERT sent to '{TOPIC_TEMPERATURE_ALERTS}'")

        # Check humidity thresholds
        if humidity > 80 or humidity < 20:
            direction = "exceeds 80%" if humidity > 80 else "below 20%"
            alert = {
                "sensor_id": sensor_id,
                "temperature": temperature,
                "humidity": humidity,
                "timestamp": timestamp,
                "alert_time": datetime.now().isoformat(),
                "message": f"Humidity alert! {humidity}% {direction}",
            }
            producer.send(TOPIC_HUMIDITY_ALERTS, value=alert)
            print(f"  -> HUMIDITY ALERT sent to '{TOPIC_HUMIDITY_ALERTS}'")

except KeyboardInterrupt:
    print("\nProcessor stopped.")
finally:
    consumer.close()
    producer.close()
