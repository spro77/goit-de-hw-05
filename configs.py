"""Shared configuration for Kafka homework."""

KAFKA_BROKER = "localhost:9092"

# Topic names with personal identifier
MY_NAME = "sprostov"

TOPIC_BUILDING_SENSORS = f"building_sensors_{MY_NAME}"
TOPIC_TEMPERATURE_ALERTS = f"temperature_alerts_{MY_NAME}"
TOPIC_HUMIDITY_ALERTS = f"humidity_alerts_{MY_NAME}"
