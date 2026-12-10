"""Stage 2b. Kafka Consumer: read the messages from the topic and decode the JSON.

Run on its own:  python -m src.consumer
Termination: stop after reading as many messages as the producer published,
or after CONSUMER_TIMEOUT_MS without new messages.
"""
import json
import sys

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from src import config
from src.kafka_utils import ensure_broker_available


def consume():
    ensure_broker_available()
    with open(config.PRODUCER_STATS_FILE) as f:
        expected = json.load(f)["published"]

    consumer = KafkaConsumer(
        config.TOPIC,
        bootstrap_servers=config.KAFKA_SERVER,
        group_id=config.CONSUMER_GROUP,
        auto_offset_reset="earliest",                  # start from the first message
        consumer_timeout_ms=config.CONSUMER_TIMEOUT_MS,
    )

    records, bad_messages = [], 0
    for message in consumer:
        try:
            records.append(json.loads(message.value.decode("utf-8")))   # JSON bytes -> dict
        except (UnicodeDecodeError, json.JSONDecodeError):
            bad_messages += 1
        if len(records) + bad_messages >= expected:                     # termination condition
            break
    consumer.close()

    with open(config.CONSUMED_FILE, "w") as f:
        json.dump(records, f)
    stats = {"consumed": len(records), "bad_messages": bad_messages}
    with open(config.CONSUMER_STATS_FILE, "w") as f:
        json.dump(stats, f)
    print(f"Consumer finished: consumed={len(records)}, bad_messages={bad_messages}")
    return stats


if __name__ == "__main__":
    try:
        consume()
    except NoBrokersAvailable:
        print("ERROR: cannot connect to Kafka at", config.KAFKA_SERVER, "- is the broker running?")
        sys.exit(1)
    except RuntimeError as error:
        print("ERROR:", error)
        sys.exit(1)
    except FileNotFoundError:
        print("ERROR: no producer statistics. Run first: python -m src.producer")
        sys.exit(1)
