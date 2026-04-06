"""Step 4: Alert consumer — reads and displays alerts from both alert topics."""

import json
from kafka import KafkaConsumer
from configs import (
    KAFKA_BROKER,
    TOPIC_TEMPERATURE_ALERTS,
    TOPIC_HUMIDITY_ALERTS,
)

consumer = KafkaConsumer(
    TOPIC_TEMPERATURE_ALERTS,
    TOPIC_HUMIDITY_ALERTS,
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="alert_consumer_group",
)

print(f"Alert consumer started. Listening to:")
print(f"  - {TOPIC_TEMPERATURE_ALERTS}")
print(f"  - {TOPIC_HUMIDITY_ALERTS}")
print("Press Ctrl+C to stop.\n")

try:
    for message in consumer:
        alert = message.value
        topic = message.topic

        if "temperature_alerts" in topic:
            print(f"[TEMPERATURE ALERT] Sensor {alert['sensor_id']}: "
                  f"{alert['message']} (humidity: {alert['humidity']}%)")
        elif "humidity_alerts" in topic:
            print(f"[HUMIDITY ALERT] Sensor {alert['sensor_id']}: "
                  f"{alert['message']} (temp: {alert['temperature']}°C)")

except KeyboardInterrupt:
    print("\nAlert consumer stopped.")
finally:
    consumer.close()
