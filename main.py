"""Runs the whole SIS 2 pipeline in order:

API -> Kafka Producer -> Kafka Topic -> Kafka Consumer -> Pandera -> cleaning -> SQLite3 -> EDA

Usage:
    python main.py              # keep the existing database (shows idempotency across runs)
    python main.py --fresh-db   # delete data/output.db first and load from an empty database
"""
import argparse
import sys

import pandas as pd
from kafka.errors import KafkaError, NoBrokersAvailable

from src import analysis, api_client, cleaner, config, consumer, loader, producer, validator


def stage(title):
    print("\n" + "=" * 70 + f"\n{title}\n" + "=" * 70)


def main():
    parser = argparse.ArgumentParser(description="SIS 2 data pipeline")
    parser.add_argument("--fresh-db", action="store_true", help="delete data/output.db before loading")
    args = parser.parse_args()
    if args.fresh_db and config.DB_FILE.exists():
        config.DB_FILE.unlink()

    try:
        stage("1. API data collection")
        raw_records = api_client.collect()

        stage("2. Kafka: producer -> topic -> consumer")
        producer_stats = producer.produce()
        consumer_stats = consumer.consume()

        stage("3. Pandera validation")
        valid_df, validation_stats = validator.run()

        stage("4. Cleaning and transformation")
        clean_df = cleaner.run(valid_df)

        stage("5. SQLite3 storage")
        load_stats = loader.run(clean_df)

        stage("6. EDA and visualization")
        analysis.run()
    except NoBrokersAvailable:
        print("ERROR: Kafka broker is not available at", config.KAFKA_SERVER, "- start it first (see README)")
        sys.exit(1)
    except (KafkaError, RuntimeError) as error:
        print("ERROR:", error)
        sys.exit(1)

    stage("7. Pipeline verification")
    counts = pd.DataFrame({
        "stage": ["collected from API", "published to Kafka", "consumed from Kafka",
                  "checked by Pandera (+3 test)", "valid", "invalid", "after cleaning",
                  "inserted by load 1", "inserted by load 2", "stored in SQLite3"],
        "records": [len(raw_records), producer_stats["published"], consumer_stats["consumed"],
                    validation_stats["checked"], validation_stats["valid"], validation_stats["invalid"],
                    len(clean_df), load_stats["inserted_first"], load_stats["inserted_second"],
                    load_stats["stored"]],
    })
    print(counts.to_string(index=False))

    real_invalid = validation_stats["invalid"] - validation_stats["test_invalid"]
    print("\nWhy the counts differ:")
    print(f"- lost in Kafka: {len(raw_records) - consumer_stats['consumed']}"
          f" (failed to send: {producer_stats['failed']}, bad messages: {consumer_stats['bad_messages']})")
    print(f"- checked = consumed + 3 deliberately invalid test records")
    print(f"- invalid = {validation_stats['test_invalid']} test records + {real_invalid} real records")
    print(f"- after cleaning = valid - duplicates = {len(clean_df)}")
    print(f"- load 1 inserts only ids that are not stored yet; load 2 inserted {load_stats['inserted_second']}"
          f" (data unchanged: {load_stats['unchanged']})")
    print(f"- database ids equal cleaned ids: {load_stats['same_ids']}")


if __name__ == "__main__":
    main()
