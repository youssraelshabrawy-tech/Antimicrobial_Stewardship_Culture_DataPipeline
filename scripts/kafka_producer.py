"""Clinical Event Kafka Producer: streams CSV records as JSON events to Kafka."""
import csv
import json
import os
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = "kafka:29092" if os.path.exists("/.dockerenv") else "localhost:9092"
SEEDS_DIR = "/usr/local/airflow/dbt/seeds" if os.path.exists("/.dockerenv") else "dbt/seeds"


def stream_csv_to_kafka(producer: KafkaProducer, csv_filename: str, topic_name: str, limit: int = 25) -> int:
    file_path = os.path.join(SEEDS_DIR, csv_filename)
    print(f"[PRODUCER] Streaming {limit} events from '{csv_filename}' -> '{topic_name}'...")
    sent_count = 0
    with open(file_path, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if limit and sent_count >= limit:
                break
            producer.send(topic_name, value=row)
            sent_count += 1
            time.sleep(0.05)
    producer.flush()
    print(f"[PRODUCER DONE] Published {sent_count} events to '{topic_name}'.")
    return sent_count


def main() -> None:
    mappings = [
        ("patients_demographics_v2.csv", "clinical.patients"),
        ("cultures_ast_v3.csv", "clinical.cultures"),
        ("antibiotic_administrations_v2.csv", "clinical.prescriptions"),
    ]
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )
    try:
        total = sum(stream_csv_to_kafka(producer, f, t, limit=25) for f, t in mappings)
        print(f"\n[SUCCESS] Total {total} clinical events streamed to Apache Kafka.")
    except KafkaError as exc:
        print(f"[KAFKA ERROR] {exc}")
        raise
    finally:
        producer.close()


if __name__ == "__main__":
    main()
