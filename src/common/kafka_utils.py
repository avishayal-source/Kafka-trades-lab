from __future__ import annotations

import json
import time
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.config import settings

log = structlog.get_logger()


def admin_client() -> AdminClient:
    return AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})


def ensure_topics(topics: list[tuple[str, int]]) -> None:
    """Create topics if missing. Each tuple is (name, partition_count)."""
    admin = admin_client()
    existing = admin.list_topics(timeout=10).topics
    to_create = [
        NewTopic(topic, num_partitions=partitions, replication_factor=1)
        for topic, partitions in topics
        if topic not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for name, future in futures.items():
        try:
            future.result()
            log.info("topic_created", topic=name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def make_producer(**extra: Any) -> Producer:
    config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": extra.pop("client_id", "sap-producer"),
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
        "batch.size": 65536,
        "compression.type": "lz4",
    }
    config.update(extra)
    return Producer(config)


def make_consumer(group_id: str, topics: list[str], **extra: Any) -> Consumer:
    config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300000,
    }
    config.update(extra)
    consumer = Consumer(config)
    consumer.subscribe(topics)
    return consumer


def delivery_report(err: KafkaError | None, msg: Any) -> None:
    if err is not None:
        log.error("delivery_failed", error=str(err), topic=msg.topic())


def produce_json(
    producer: Producer,
    topic: str,
    key: str | None,
    value: dict[str, Any],
    headers: dict[str, str] | None = None,
) -> None:
    kafka_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
    producer.produce(
        topic=topic,
        key=key.encode("utf-8") if key else None,
        value=json.dumps(value, separators=(",", ":")).encode("utf-8"),
        headers=kafka_headers or None,
        on_delivery=delivery_report,
    )


def poll_loop_stats(count: int, start: float, label: str) -> None:
    elapsed = max(time.time() - start, 1e-6)
    if count and count % 10_000 == 0:
        log.info("throughput", component=label, events=count, eps=round(count / elapsed, 1))
