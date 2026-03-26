"""
Simulates an external webhook by fetching a doc and POSTing to the webhook server.

Usage:
    python -m producer.simulate_webhook --url https://docs.getdbt.com/docs/introduction
    python -m producer.simulate_webhook --url <url> --webhook-url http://localhost:8000/webhook/docs

Teaches webhook mechanics locally without needing ngrok or a public endpoint.
"""
from __future__ import annotations

import argparse

import httpx
import structlog

from producer.doc_fetcher import fetch_doc

log = structlog.get_logger()


def simulate(url: str, webhook_url: str = "http://localhost:8000/webhook/docs") -> dict:
    """Fetch doc from URL and POST to webhook server as a simulated webhook event."""
    payload = fetch_doc(url)
    response = httpx.post(webhook_url, json=payload, timeout=30)
    response.raise_for_status()
    log.info(
        "simulate_webhook.sent",
        url=url,
        webhook_url=webhook_url,
        status_code=response.status_code,
        doc_id=payload["doc_id"],
    )
    return response.json()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulate a webhook doc ingestion event")
    parser.add_argument("--url", required=True, help="URL of the document to fetch")
    parser.add_argument("--webhook-url", default="http://localhost:8000/webhook/docs")
    args = parser.parse_args()
    simulate(args.url, args.webhook_url)
