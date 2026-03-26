"""
Consumer entrypoint — reads PIPELINE_TYPE from env and starts the appropriate consumer.

Used by Dockerfile.consumer for both bad_consumer and good_consumer services.
docker-compose sets PIPELINE_TYPE=bad or PIPELINE_TYPE=good per service.
"""
from __future__ import annotations

import os

import structlog
from dotenv import load_dotenv

load_dotenv()

log = structlog.get_logger()


def main() -> None:
    pipeline_type = os.environ.get("PIPELINE_TYPE", "good")
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    group_id = os.environ.get("KAFKA_GROUP_ID", f"{pipeline_type}_pipeline")
    chroma_host = os.environ.get("CHROMA_HOST", "localhost")
    chroma_port = int(os.environ.get("CHROMA_PORT", "8001"))
    db_path = os.environ.get("SQLITE_DB_PATH", "./data/rag_platform.db")

    from observability.metrics_store import MetricsStore
    from pipelines.consumer import PipelineConsumer
    from pipelines.factory import PipelineFactory
    from rag.client import RAGClient

    log.info(
        "consumer_main.starting",
        pipeline_type=pipeline_type,
        group_id=group_id,
        bootstrap_servers=bootstrap_servers,
    )

    pipeline = PipelineFactory.create(pipeline_type)
    rag_client = RAGClient(chroma_host=chroma_host, chroma_port=chroma_port)
    metrics_store = MetricsStore(db_path)

    consumer = PipelineConsumer(
        pipeline=pipeline,
        group_id=group_id,
        bootstrap_servers=bootstrap_servers,
        rag_client=rag_client,
        metrics_store=metrics_store,
    )
    consumer.start()


if __name__ == "__main__":
    main()
