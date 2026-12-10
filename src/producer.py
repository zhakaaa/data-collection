"""Stage 2a. Kafka Producer: send the collected records to the topic as JSON.

Run on its own:  python -m src.producer
"""
import json
import sys
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, NoBrokersAvailable, TopicAlreadyExistsError

from src import config
from src.kafka_utils import ensure_broker_available


def recreate_topic():
    """Delete the topic if it exists and create it again, so one run = one finite stream."""
    ensure_broker_available()
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_SERVER, client_id="sis2-admin")
    if config.TOPIC in admin.list_topics():
        admin.delete_topics([config.TOPIC])
        while config.TOPIC in admin.list_topics():      # deletion takes a moment
            time.sleep(0.5)

    for _ in range(10):
        try:
            admin.create_topics([NewTopic(name=config.TOPIC, num_partitions=1, replication_factor=1)])
            break
        except TopicAlreadyExistsError:                 # old topic still being removed
            time.sleep(1)
    print("Topic ready:", config.TOPIC)
    admin.close()


def produce():
    with open(config.RAW_RECORDS_FILE) as f:
        records = json.load(f)

    recreate_topic()
    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_SERVER,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),   # dict -> JSON bytes
        acks="all",      # the broker confirms that the message is written
        retries=3,       # resend on temporary errors
    )

    published, failed = 0, 0
    for record in records:
        try:
            future = producer.send(config.TOPIC, key=record["id"], value=record)
            future.get(timeout=10)                       # wait for the confirmation
            published += 1
        except KafkaError as error:
            failed += 1
            print("Failed to send", record.get("id"), "-", error)

    producer.flush()
    producer.close()

    stats = {"published": published, "failed": failed}
    with open(config.PRODUCER_STATS_FILE, "w") as f:
        json.dump(stats, f)
    print(f"Producer finished: published={published}, failed={failed}")
    return stats


if __name__ == "__main__":
    try:
        produce()
    except NoBrokersAvailable:
        print("ERROR: cannot connect to Kafka at", config.KAFKA_SERVER, "- is the broker running?")
        sys.exit(1)
    except RuntimeError as error:
        print("ERROR:", error)
        sys.exit(1)
    except FileNotFoundError:
        print("ERROR: no raw data. Run first: python -m src.api_client")
        sys.exit(1)
