"""
Deduplicator — post-chunk stage, hash-based deduplication using SQLite doc_index.

Dedup logic (evaluated on first chunk of each doc, chunk_index == 0):
  1. SELECT from doc_index WHERE doc_id = ?
  2. Not found          → INSERT into doc_index, allow all chunks through
  3. Found, same hash   → return None (skip entire doc — all chunks dropped)
  4. Found, diff hash   → DELETE all ChromaDB entries for doc_id
                        → UPDATE doc_index
                        → allow all chunks through (fresh insert)

Subsequent chunks (chunk_index > 0) pass through automatically once doc is cleared.

Offset tracking per (group_id, topic, partition) ensures crash recovery works correctly.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

import structlog
from langchain_core.documents import Document

log = structlog.get_logger()

if TYPE_CHECKING:
    from observability.metrics_store import MetricsStore
    from rag.client import RAGClient


class Deduplicator:
    """Implements PipelineStage Protocol."""

    def __init__(
        self,
        metrics_store: "MetricsStore | None" = None,
        rag_client: "RAGClient | None" = None,
        collection: str = "",
    ) -> None:
        self._metrics_store = metrics_store
        self._rag_client = rag_client
        self._collection = collection
        self._skip_doc_ids: set[str] = set()  # docs to skip in current batch

    def transform(self, doc: Document) -> list[Document] | None:
        """
        On chunk_index == 0: check doc_index, decide skip/insert/replace.
        On chunk_index > 0:  pass through if doc not in _skip_doc_ids, else None.
        """
        doc_id = doc.metadata.get("doc_id", "")
        content_hash = doc.metadata.get("content_hash", "")
        chunk_index = int(doc.metadata.get("chunk_index", 0))
        total_chunks = int(doc.metadata.get("total_chunks", 1))

        # Subsequent chunks: follow the decision already made for this doc
        if chunk_index > 0:
            if doc_id in self._skip_doc_ids:
                return None
            return [doc]

        # chunk_index == 0: make the dedup decision
        if self._metrics_store is None:
            # No store configured — pass through (useful in unit tests / bad pipeline)
            return [doc]

        existing = self._metrics_store.get_doc(doc_id)

        if existing is None:
            # New doc — register and allow through
            self._metrics_store.upsert_doc(doc_id, content_hash, total_chunks)
            log.info("deduplicator.new_doc", doc_id=doc_id, content_hash=content_hash)
            return [doc]

        if existing["content_hash"] == content_hash:
            # Unchanged — skip the whole doc
            self._skip_doc_ids.add(doc_id)
            log.info("deduplicator.duplicate_skipped", doc_id=doc_id)
            return None

        # Changed content — delete old ChromaDB chunks + replace in doc_index
        if self._rag_client is not None and self._collection:
            self._rag_client.delete_by_doc_id(self._collection, doc_id)
        self._metrics_store.upsert_doc(doc_id, content_hash, total_chunks)
        log.info("deduplicator.doc_replaced", doc_id=doc_id, old_hash=existing["content_hash"], new_hash=content_hash)
        return [doc]
