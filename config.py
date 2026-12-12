TOPIC = "python-orders"

KAFKA_CONFIG = {
    "bootstrap.servers": "127.0.0.1:19092,127.0.0.1:19094",
    "broker.address.family": "v4",
    "allow.auto.create.topics": False,
}

PRODUCER_CONFIG = {
    **KAFKA_CONFIG,
    "acks": "all",
    "message.timeout.ms": 10000,
}

NOTIFICATION_CONFIG = {
    **KAFKA_CONFIG,
    "group.id": "notification-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

TRACKING_CONFIG = {
    **KAFKA_CONFIG,
    "group.id": "tracking-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}
