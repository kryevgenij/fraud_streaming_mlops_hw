from __future__ import annotations

import json
import logging
import time
from typing import Iterable

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

from app.config import KAFKA_BOOTSTRAP_SERVERS

logger = logging.getLogger(__name__)


def wait_for_kafka(timeout_sec: int = 120) -> None:
    """Wait until Kafka becomes available inside docker-compose network."""
    deadline = time.time() + timeout_sec
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, client_id="fraud-admin-check")
            admin.close()
            return
        except Exception as exc:  # Kafka may be starting up.
            last_error = exc
            logger.info("Waiting for Kafka at %s: %s", KAFKA_BOOTSTRAP_SERVERS, exc)
            time.sleep(3)
    raise RuntimeError(f"Kafka is not available after {timeout_sec} seconds: {last_error}")


def ensure_topics(topics: Iterable[str], partitions: int = 1, replication_factor: int = 1) -> None:
    wait_for_kafka()
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, client_id="fraud-admin")
    existing = set(admin.list_topics())
    to_create = [
        NewTopic(name=topic, num_partitions=partitions, replication_factor=replication_factor)
        for topic in topics
        if topic not in existing
    ]
    if to_create:
        try:
            admin.create_topics(new_topics=to_create, validate_only=False)
            logger.info("Created Kafka topics: %s", [t.name for t in to_create])
        except TopicAlreadyExistsError:
            pass
    admin.close()


def make_json_producer(client_id: str = "fraud-producer") -> KafkaProducer:
    wait_for_kafka()
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id=client_id,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda value: str(value).encode("utf-8") if value is not None else None,
        retries=5,
        linger_ms=20,
    )


def make_json_consumer(topic: str, group_id: str, client_id: str) -> KafkaConsumer:
    wait_for_kafka()
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        client_id=client_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        key_deserializer=lambda raw: raw.decode("utf-8") if raw is not None else None,
    )
