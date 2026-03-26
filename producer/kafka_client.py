"""
Unified Kafka client — producer and consumer base classes.

Both bad_consumer and good_consumer use KafkaConsumerClient with different group_ids:
  - bad_consumer:  group_id="bad_pipeline"
  - good_consumer: group_id="good_pipeline"
This ensures both consumers receive every message from docs.raw independently.
"""
from __future__ import annotations

import json
from typing import Callable

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

log = structlog.get_logger()


class KafkaProducerClient:
    """Wraps confluent_kafka.Producer with JSON serialization and error handling."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})

    def publish(self, topic: str, message: dict) -> None:
        """Serialize message to JSON and produce to topic. Flush after each message."""
        payload = json.dumps(message).encode("utf-8")
        self._producer.produce(topic, value=payload, callback=self._delivery_report)
        self._producer.flush()
        log.debug("kafka.published", topic=topic, doc_id=message.get("doc_id"))

    def _delivery_report(self, err, msg) -> None:
        """Callback: log delivery errors to dead-letter log, never swallow silently."""
        if err is not None:
            log.error(
                "kafka.delivery_failed",
                topic=msg.topic(),
                partition=msg.partition(),
                error=str(err),
            )
        else:
            log.debug(
                "kafka.delivery_confirmed",
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
            )


class KafkaConsumerClient:
    """Wraps confluent_kafka.Consumer. group_id determines independent offset tracking."""

    _POLL_TIMEOUT_S = 1.0

    def __init__(self, bootstrap_servers: str, group_id: str, topics: list[str]) -> None:
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )
        self._consumer.subscribe(topics)
        self._running = False
        log.info("kafka.consumer_ready", group_id=group_id, topics=topics)

    def consume(self, handler: Callable[[dict], None]) -> None:
        """Poll loop — deserialize JSON messages and call handler. Log errors to dead-letter."""
        self._running = True
        log.info("kafka.consumer_started")
        try:
            while self._running:
                msg = self._consumer.poll(timeout=self._POLL_TIMEOUT_S)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        log.debug("kafka.partition_eof", partition=msg.partition())
                    else:
                        raise KafkaException(msg.error())
                    continue
                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                    handler(payload)
                except Exception:
                    log.exception(
                        "kafka.handler_error",
                        topic=msg.topic(),
                        offset=msg.offset(),
                    )
        finally:
            self._consumer.close()
            log.info("kafka.consumer_stopped")

    def close(self) -> None:
        self._running = False
