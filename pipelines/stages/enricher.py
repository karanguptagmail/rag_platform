"""
Enricher — post-chunk stage, operates on individual chunks.

Adds word_count to each chunk's metadata.
chunk_index and total_chunks are already set by IngestionPipeline.run() before this stage runs.
Returns [doc] with enriched metadata.
"""
from __future__ import annotations

import structlog
from langchain_core.documents import Document

log = structlog.get_logger()


class Enricher:
    """Implements PipelineStage Protocol."""

    def transform(self, doc: Document) -> list[Document] | None:
        """
        Expects doc.metadata to already contain: doc_id, source, fetched_at,
        content_hash, chunk_index, total_chunks (set by pipeline runner).
        Adds: word_count.
        Returns [enriched_doc].
        """
        doc.metadata["word_count"] = len(doc.page_content.split())
        log.debug(
            "enricher.enriched",
            doc_id=doc.metadata.get("doc_id"),
            chunk_index=doc.metadata.get("chunk_index"),
            word_count=doc.metadata["word_count"],
        )
        return [doc]
