# Order Event & Notification System

A lightweight Python and Apache Kafka practice project. Publish food-order events, then watch two independent consumer groups generate notifications and track order status.

## Tech stack

- Python and the Confluent Kafka Python client
- Apache Kafka in KRaft mode
- JSON for event payloads
- Kafbat UI for monitoring

## Architecture

```mermaid
flowchart LR
    P[Python producer] -->|Order ID key and JSON value| T
    subgraph K[Apache Kafka cluster]
        B1[Broker 1 on port 19092] <-->|Replication| B2[Broker 2 on port 19094]
        T[python-orders topic]
    end
    T --> N[Notification service]
    T --> O[Order tracker]
    N --> NC[notification-group commits]
    O --> OC[tracking-group commits]
    U[Kafbat UI] -.-> T
```

| Setting | Value |
| --- | --- |
| Bootstrap brokers | `127.0.0.1:19092`, `127.0.0.1:19094` |
| Topic | `python-orders` |
| Partitions | 3 |
| Replication factor | 2 |
| `min.insync.replicas` | 2 |
| Producer `acks` | `all` |
| Notification group | `notification-group` |
| Tracker group | `tracking-group` |

## Project structure

| File | Purpose |
| --- | --- |
| `config.py` | Shared client, topic, producer, and consumer-group settings |
| `check_connection.py` | Lists brokers and topics and shows the project's partition replicas |
| `producer.py` | Accepts order details and reports Kafka delivery results |
| `notification.py` | Prints a customer notification for each order update |
| `order_tracker.py` | Displays the latest order statuses in memory |
| `requirements.txt` | Pins the Kafka client version |
| `.gitignore` | Excludes virtual environments, caches, logs, and local settings |

## Run locally

Start both Kafka brokers and use Kafbat UI to create `python-orders` with 3 partitions, a replication factor of 2, and `min.insync.replicas=2`. Adjust the bootstrap addresses in `config.py` if your cluster uses other ports.

Create the virtual environment if needed, install the dependency, and check the cluster from PowerShell.

```powershell
python -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe .\check_connection.py
```

Start the two consumers in separate PowerShell terminals from the project folder.

```powershell
.\venv\Scripts\python.exe .\notification.py
```

```powershell
.\venv\Scripts\python.exe .\order_tracker.py
```

Run the producer in a third terminal.

```powershell
.\venv\Scripts\python.exe .\producer.py
```

Enter an order ID, item, and one of `placed`, `preparing`, or `delivered`. Type `exit` at the order ID prompt to close the producer. Press `Ctrl+C` to stop a consumer.

```json
{
  "order_id": 101,
  "item": "Pizza",
  "status": "placed"
}
```

The producer uses the order ID as the Kafka message key. Updates for the same order go to the same partition and are read in order. Both consumer groups receive the updates and commit their own offsets after processing.

## Observe consumer recovery

1. Publish a `placed` event and confirm that both consumers process it.
2. Stop the notification consumer. Publish `preparing` and `delivered` for the same order while the tracker is still running.
3. In Kafbat UI, open `python-orders` to see the messages, partitions, and offsets. Open **Consumer Groups** to compare the lag of `notification-group` and `tracking-group`.
4. Restart the notification consumer. It reads the missed updates from its committed offset. Watch its lag return to zero.

## Limitations

Notifications are terminal output and the tracker keeps state in memory. After a tracker restart, Kafka resumes from its committed offsets and the dashboard repopulates as new or pending events arrive. A consumer that stops after processing an event but before committing its offset can process that event again. With two replicas and `min.insync.replicas=2`, a write using `acks=all` requires both replicas to be in sync.

The local practice cluster has one KRaft controller, running on broker 1. It has no controller redundancy.
