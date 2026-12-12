import json
from confluent_kafka import Consumer, KafkaException
from config import NOTIFICATION_CONFIG, TOPIC

consumer = Consumer(NOTIFICATION_CONFIG)

try:
    consumer.subscribe([TOPIC])
    print("Notification Service is running...")

    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        order = json.loads(msg.value().decode("utf-8"))

        order_id = order["order_id"]
        item = order["item"]
        status = order["status"]

        print("\n--- New Event Received ---")
        print(f"Partition: {msg.partition()}")
        print(f"Offset: {msg.offset()}")

        if status == "placed":
            print(f"Order #{order_id}: Your {item} order is confirmed!")

        elif status == "preparing":
            print(f"Order #{order_id}: Your {item} is being prepared!")

        elif status == "delivered":
            print(f"Order #{order_id}: Your {item} has been delivered!")

        committed_partition, = consumer.commit(message=msg, asynchronous=False)
        if committed_partition.error is not None:
            raise KafkaException(committed_partition.error)

except KeyboardInterrupt:
    print("\nStopping Notification Service...")

finally:
    consumer.close()
