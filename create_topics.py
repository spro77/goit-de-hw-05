"""Step 1: Create three Kafka topics."""

from kafka.admin import KafkaAdminClient, NewTopic
from configs import (
    KAFKA_BROKER,
    TOPIC_BUILDING_SENSORS,
    TOPIC_TEMPERATURE_ALERTS,
    TOPIC_HUMIDITY_ALERTS,
    MY_NAME,
)

admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)

topics = [
    NewTopic(name=TOPIC_BUILDING_SENSORS, num_partitions=2, replication_factor=1),
    NewTopic(name=TOPIC_TEMPERATURE_ALERTS, num_partitions=2, replication_factor=1),
    NewTopic(name=TOPIC_HUMIDITY_ALERTS, num_partitions=2, replication_factor=1),
]

# Delete existing topics if they exist
existing = admin_client.list_topics()
to_delete = [t.name for t in topics if t.name in existing]
if to_delete:
    admin_client.delete_topics(to_delete)
    print(f"Deleted existing topics: {to_delete}")
    import time
    time.sleep(2)

# Create topics
admin_client.create_topics(new_topics=topics, validate_only=False)
print("Topics created successfully!")

# Verify
print("\nTopics list:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
