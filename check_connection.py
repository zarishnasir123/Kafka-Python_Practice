from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from config import KAFKA_CONFIG, TOPIC

admin = AdminClient(KAFKA_CONFIG)

try:
    metadata = admin.list_topics(timeout=10)
except KafkaException as error:
    raise SystemExit(f"Kafka connection failed: {error}") from error

print("Successfully connected to Kafka!")

print("\nAvailable Brokers:")

for broker in metadata.brokers.values():
    print(broker.id, broker.host, broker.port)

print("\nAvailable Topics:")

for topic in metadata.topics:
    print(topic)

topic = metadata.topics.get(TOPIC)
if topic is None or topic.error is not None:
    raise SystemExit(f"Project topic is unavailable: {TOPIC}")

print(f"\nProject topic: {TOPIC}")
for partition in topic.partitions.values():
    print(f"Partition {partition.id}: replicas={partition.replicas}, ISR={partition.isrs}")
