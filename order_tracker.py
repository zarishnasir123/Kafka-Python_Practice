import json
from confluent_kafka import Consumer, KafkaException
from config import TRACKING_CONFIG, TOPIC

consumer = Consumer(TRACKING_CONFIG)

orders = {}

try:
    consumer.subscribe([TOPIC])
    print("Order Tracking Service is running...")

    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        order = json.loads(msg.value().decode("utf-8"))

        order_id = order["order_id"]

        orders[order_id] = {
            "item": order["item"],
            "status": order["status"]
        }

        print("\n--- Order Tracking Dashboard ---")

        for oid, details in orders.items():
            print(
                f"Order #{oid} | "
                f"{details['item']} | "
                f"{details['status'].upper()}"
            )

        committed_partition, = consumer.commit(message=msg, asynchronous=False)
        if committed_partition.error is not None:
            raise KafkaException(committed_partition.error)

except KeyboardInterrupt:
    print("\nStopping Order Tracking Service...")

finally:
    consumer.close()
