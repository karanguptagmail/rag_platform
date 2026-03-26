"""
Integration tests — requires Docker Compose services to be running.

Run with: docker compose up -d && pytest tests/integration/

Tests the full flow:
  simulate_webhook → Kafka docs.raw → both consumers → ChromaDB bad_docs + good_docs
"""
from __future__ import annotations

import pytest


@pytest.mark.integration
class TestEndToEnd:
    def test_webhook_publishes_to_kafka(self):
        """
        Given: Docker Compose is running
        When:  POST /webhook/docs with valid DocPayload
        Then:  message appears in Kafka topic docs.raw
        """
        # TODO: httpx.post(WEBHOOK_URL, json=sample_payload)
        # TODO: assert response.status_code == 200
        # TODO: consume from docs.raw, assert message received
        pytest.skip("Requires Docker Compose — run manually")

    def test_bad_consumer_stores_raw_html(self):
        """
        Given: Message published to docs.raw
        When:  bad_consumer processes it
        Then:  bad_docs collection contains single entry with raw HTML preserved
        """
        # TODO: publish sample doc
        # TODO: wait for bad_consumer to process
        # TODO: query bad_docs ChromaDB collection
        # TODO: assert HTML tags present in stored content
        pytest.skip("Requires Docker Compose — run manually")

    def test_good_consumer_stores_clean_chunks(self):
        """
        Given: Message published to docs.raw
        When:  good_consumer processes it
        Then:  good_docs collection contains multiple clean chunks with full metadata
        """
        # TODO: publish sample doc
        # TODO: wait for good_consumer to process
        # TODO: query good_docs ChromaDB collection
        # TODO: assert no HTML tags, assert chunk_index metadata present
        pytest.skip("Requires Docker Compose — run manually")

    def test_deduplication_skips_unchanged_doc(self):
        """
        Given: Doc already in good_docs
        When:  Same doc published again (same content_hash)
        Then:  good_docs collection unchanged, duplicates_skipped metric incremented
        """
        # TODO: implement
        pytest.skip("Requires Docker Compose — run manually")

    def test_deduplication_replaces_changed_doc(self):
        """
        Given: Doc in good_docs with hash_v1
        When:  Same doc_id published with different content (hash_v2)
        Then:  Old chunks deleted, new chunks inserted, doc_index updated
        """
        # TODO: implement
        pytest.skip("Requires Docker Compose — run manually")
