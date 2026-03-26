"""
FastAPI webhook server — entry point for all document ingestion.

POST /webhook/docs  →  validates DocPayload  →  publishes to Kafka topic docs.raw
Returns HTTP 200 on success, HTTP 422 on invalid payload, HTTP 503 if Kafka unavailable.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from producer.kafka_client import KafkaProducerClient

_producer: KafkaProducerClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _producer
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    _producer = KafkaProducerClient(bootstrap_servers=bootstrap_servers)
    yield
    _producer = None


app = FastAPI(title="RAG Platform Webhook Server", lifespan=lifespan)


class DocPayload(BaseModel):
    doc_id: str
    url: str
    title: str
    page_content: str
    source: str
    fetched_at: str   # ISO8601
    content_hash: str


@app.post("/webhook/docs")
async def receive_doc(payload: DocPayload):
    """Validate payload and publish to Kafka topic docs.raw."""
    if _producer is None:
        raise HTTPException(status_code=503, detail="Kafka producer not available")
    try:
        _producer.publish("docs.raw", payload.model_dump())
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Kafka publish failed: {exc}") from exc
    return {"status": "accepted", "doc_id": payload.doc_id}


@app.get("/health")
async def health():
    return {"status": "ok"}
