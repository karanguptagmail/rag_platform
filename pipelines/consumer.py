"""
Single Kafka consumer — works with any IngestionPipeline.

Instantiated twice at startup:
  bad_consumer  = PipelineConsumer(pipeline=PipelineFactory.create("bad"),  group_id="bad_pipeline")
  good_consumer = PipelineConsumer(pipeline=PipelineFactory.create("good"), group_id="good_pipeline")

Different group_ids ensure both consumers receive every message from docs.raw independently.
Kafka maintains separate offsets per (group_id, topic, partition).
"""
from __future__ import annotations

import os
import time

import structlog
from langchain_core.documents import Document

from observability.metrics_store import MetricsStore
from pipelines.base import IngestionPipeline
from pipelines.stages.deduplicator import Deduplicator
from producer.kafka_client import KafkaConsumerClient
from rag.client import RAGClient

log = structlog.get_logger()

TOPIC = "docs.raw"


class PipelineConsumer:
    def __init__(
        self,
        pipeline: IngestionPipeline,
        group_id: str,
        bootstrap_servers: str,
        rag_client: RAGClient,
        metrics_store: MetricsStore,
    ) -> None:
        self.pipeline = pipeline
        self.group_id = group_id
        self._rag_client = rag_client
        self._metrics_store = metrics_store
        self._kafka = KafkaConsumerClient(
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            topics=[TOPIC],
        )

        # Inject dependencies into Deduplicator if present in post_stages
        for stage in pipeline.post_stages:
            if isinstance(stage, Deduplicator):
                stage._metrics_store = metrics_store
                stage._rag_client = rag_client
                stage._collection = pipeline.collection

        log.info("pipeline_consumer.ready", group_id=group_id, collection=pipeline.collection)

    def start(self) -> None:
        """Start consuming. Calls pipeline.run() for each message."""
        log.info("pipeline_consumer.started", group_id=self.group_id)
        self._kafka.consume(handler=self._handle)

    def _handle(self, message: dict) -> None:
        """Convert raw Kafka message to Document and run through pipeline."""
        doc_id = message.get("doc_id", "")
        start_ms = int(time.monotonic() * 1000)

        doc = Document(
            page_content=message.get("page_content", ""),
            metadata={
                "doc_id": doc_id,
                "source": message.get("source", message.get("url", "")),
                "url": message.get("url", ""),
                "title": message.get("title", ""),
                "fetched_at": message.get("fetched_at", ""),
                "content_hash": message.get("content_hash", ""),
            },
        )

        log.info("pipeline_consumer.processing", doc_id=doc_id, group_id=self.group_id)
        self.pipeline.run(doc, self._rag_client)

        duration_ms = int(time.monotonic() * 1000) - start_ms
        self._metrics_store.record_ingest(
            pipeline=self.group_id,
            docs_processed=1,
            chunks_created=0,   # pipeline.run handles internal counting
            duplicates_skipped=0,
            validation_failures=0,
            duration_ms=duration_ms,
        )
