import json
from confluent_kafka import KafkaException, Producer
from config import PRODUCER_CONFIG, TOPIC

producer = Producer(PRODUCER_CONFIG)


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print("\nMessage delivered successfully!")
        print(f"Topic: {msg.topic()}")
        print(f"Partition: {msg.partition()}")
        print(f"Offset: {msg.offset()}")


while True:
    print("\n--- Order Event Producer ---")

    try:
        order_id = input("Enter Order ID (or exit): ").strip()
        if order_id.lower() == "exit":
            break
        if not order_id.isdecimal():
            print("Please enter a valid Order ID.")
            continue
        order_id = int(order_id)

        item = input("Enter food item: ").strip()
        if not item:
            print("Please enter a food item.")
            continue

        status = input("Enter status (placed/preparing/delivered): ").lower().strip()
    except (EOFError, KeyboardInterrupt):
        break
    except ValueError:
        print("Please enter a valid Order ID.")
        continue

    if status not in ["placed", "preparing", "delivered"]:
        print("Invalid order status.")
        continue

    order = {
        "order_id": order_id,
        "item": item,
        "status": status
    }

    try:
        producer.produce(
            topic=TOPIC,
            key=str(order_id).encode("utf-8"),
            value=json.dumps(order).encode("utf-8"),
            on_delivery=delivery_report,
        )
    except (BufferError, KafkaException) as error:
        print(f"Could not queue the event: {error}")
        continue

    remaining = producer.flush(15)

    if remaining > 0:
        print("Delivery not yet confirmed.")
        break

print("\nProducer stopped.")
