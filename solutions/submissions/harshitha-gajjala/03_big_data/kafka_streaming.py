"""
Pillar 3 — Task 3.2: Kafka producer/consumer for real-time event streaming.

Architecture: events_2025_01.jsonl -> [presight.project.events] -> consumer
  -> Critical escalation_raised events forwarded to [presight.escalations.critical]
  -> outputs/kafka/summary.json

Prerequisite: docker compose up -d (Kafka on localhost:9092)

Run:
  python kafka_streaming.py --mode producer
  python kafka_streaming.py --mode consumer
  python kafka_streaming.py --mode both      # for local testing (this assessment)
"""

import json
import os
import time
import argparse
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

_THIS_FILE = os.path.abspath(__file__)
BASE_DIR = _THIS_FILE
for _ in range(5):  # kafka_streaming.py -> 03_big_data -> harshitha-gajjala -> submissions -> solutions -> repo root
    BASE_DIR = os.path.dirname(BASE_DIR)

EVENTS_FILE = os.path.join(BASE_DIR, "datasets", "events_stream", "events_2025_01.jsonl")
OUTPUT_DIR = os.path.join(BASE_DIR, "outputs", "results", "harshitha-gajjala", "03_big_data", "kafka")
os.makedirs(OUTPUT_DIR, exist_ok=True)

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_EVENTS = "presight.project.events"
TOPIC_ESCALATIONS = "presight.escalations.critical"


# ==============================================================================
# SETUP — Create Kafka topics
# ==============================================================================

def create_topics():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="presight-assessment-admin")
    topics = [
        NewTopic(name=TOPIC_EVENTS, num_partitions=3, replication_factor=1),
        NewTopic(name=TOPIC_ESCALATIONS, num_partitions=1, replication_factor=1),
    ]
    try:
        admin.create_topics(topics)
        logger.info(f"Created topics: {TOPIC_EVENTS} (3 partitions), {TOPIC_ESCALATIONS} (1 partition)")
    except TopicAlreadyExistsError:
        logger.info("Topics already exist — skipping creation")
    finally:
        admin.close()


# ==============================================================================
# PRODUCER
# ==============================================================================

def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        request_timeout_ms=30000,
    )


def run_producer(producer: KafkaProducer, events_file: str, delay_seconds: float = 0.05):
    logger.info(f"Starting producer — streaming events from: {events_file}")
    sent = 0
    start = time.time()

    with open(events_file, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            event = json.loads(line)
            event["produced_at"] = datetime.now(timezone.utc).isoformat()

            producer.send(TOPIC_EVENTS, key=event["event_type"], value=event)
            sent += 1
            if sent % 100 == 0:
                logger.info(f"Produced {sent} messages (last: {event['event_id']}, {event['event_type']})")
            time.sleep(delay_seconds)

    producer.flush()
    producer.close()
    elapsed = time.time() - start
    logger.info(f"Producer done — sent {sent} messages in {elapsed:.1f}s ({sent / elapsed:.1f} msg/s)")
    return sent


# ==============================================================================
# CONSUMER
# ==============================================================================

def build_consumer(topic: str) -> KafkaConsumer:
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="presight-assessment-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        consumer_timeout_ms=10000,
    )


def run_consumer(consumer: KafkaConsumer):
    logger.info(f"Starting consumer — listening on: {TOPIC_EVENTS}")
    forwarder = build_producer()

    event_counts = {}
    consumed = 0
    forwarded = 0
    start = time.time()

    for message in consumer:
        event = message.value
        consumed += 1
        event_type = event.get("event_type")
        event_counts[event_type] = event_counts.get(event_type, 0) + 1

        if consumed % 100 == 0:
            logger.info(f"Consumed {consumed} messages (last: {event.get('event_id')}, {event_type})")

        if event_type == "escalation_raised" and event.get("payload", {}).get("severity") == "Critical":
            forwarder.send(TOPIC_ESCALATIONS, key=event["event_type"], value=event)
            forwarded += 1

    forwarder.flush()
    forwarder.close()
    elapsed = time.time() - start
    consumer.close()

    logger.info(f"Consumer done — {consumed} consumed, {forwarded} critical escalations forwarded")

    summary = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "topic": TOPIC_EVENTS,
        "total_messages_consumed": consumed,
        "event_counts": event_counts,
        "critical_escalations_forwarded": forwarded,
        "elapsed_seconds": round(elapsed, 2),
        "throughput_messages_per_second": round(consumed / elapsed, 2) if elapsed > 0 else None,
    }
    summary_path = os.path.join(OUTPUT_DIR, "summary.json")
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    logger.info(f"Summary written to: {summary_path}")

    return summary


# ==============================================================================
# ENTRY POINT
# ==============================================================================

def main():
    parser = argparse.ArgumentParser(description="Kafka assessment — producer/consumer")
    parser.add_argument("--mode", choices=["producer", "consumer", "both"], default="both")
    args = parser.parse_args()

    create_topics()

    if args.mode == "producer":
        run_producer(build_producer(), EVENTS_FILE)
    elif args.mode == "consumer":
        run_consumer(build_consumer(TOPIC_EVENTS))
    elif args.mode == "both":
        run_producer(build_producer(), EVENTS_FILE)
        summary = run_consumer(build_consumer(TOPIC_EVENTS))
        print("\nEvent summary:", json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
