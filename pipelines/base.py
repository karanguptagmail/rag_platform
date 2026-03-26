"""
Core pipeline abstractions.

PipelineStage Protocol:
    transform(doc: Document) -> list[Document] | None
    - Returns list[Document] to allow fan-out (Chunker returns N, others return [doc])
    - Returns None to reject the document (Validator, Deduplicator)

IngestionPipeline:
    Runs pre_stages on the whole doc → chunker splits into N chunks →
    post_stages run on each chunk independently → surviving chunks upserted to ChromaDB.

    Bad pipeline:  pre_stages=[], chunker=None, post_stages=[]  → raw dump
    Good pipeline: pre_stages=[Cleaner], chunker=Chunker, post_stages=[Enricher, Validator, Deduplicator]
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol, runtime_checkable

import structlog
from langchain_core.documents import Document

log = structlog.get_logger()

if TYPE_CHECKING:
    from pipelines.stages.chunker import Chunker
    from rag.client import RAGClient


@runtime_checkable
class PipelineStage(Protocol):
    def transform(self, doc: Document) -> list[Document] | None:
        """
        Transform a document.
        Return list[Document] to pass downstream (fan-out allowed).
        Return None to reject — document will not be upserted.
        """
        ...


@dataclass
class IngestionPipeline:
    collection: str
    pre_stages: list[PipelineStage] = field(default_factory=list)
    chunker: "Chunker | None" = None
    post_stages: list[PipelineStage] = field(default_factory=list)

    def run(self, doc: Document, rag_client: "RAGClient") -> None:
        """
        Execute the full pipeline for a single document.

        1. Apply pre_stages sequentially on the whole doc
        2. Chunk (or treat as single-item list if no chunker)
        3. For each chunk, apply post_stages — skip chunk if any stage returns None
        4. Upsert surviving chunks via rag_client
        """
        # 1. Pre-stages: run on the whole doc
        current: Document | None = doc
        for stage in self.pre_stages:
            if current is None:
                break
            result = stage.transform(current)
            current = result[0] if result else None

        if current is None:
            log.info("pipeline.doc_rejected_pre_stage", doc_id=doc.metadata.get("doc_id"))
            return

        # 2. Chunk or wrap in single-item list
        raw_chunks: list[Document] = self.chunker.split(current) if self.chunker else [current]
        if not raw_chunks:
            log.info("pipeline.no_chunks", doc_id=doc.metadata.get("doc_id"))
            return

        # Stamp chunk_index and total_chunks so Enricher/Deduplicator can use them
        total_chunks = len(raw_chunks)
        chunks = []
        for i, chunk in enumerate(raw_chunks):
            chunk.metadata = {**current.metadata, **chunk.metadata, "chunk_index": i, "total_chunks": total_chunks}
            chunks.append(chunk)

        # 3. Post-stages: run each stage on each chunk; fan-out allowed
        surviving: list[Document] = []
        for chunk in chunks:
            queue = [chunk]
            for stage in self.post_stages:
                next_queue: list[Document] = []
                for item in queue:
                    result = stage.transform(item)
                    if result is not None:
                        next_queue.extend(result)
                queue = next_queue
                if not queue:
                    break
            surviving.extend(queue)

        # 4. Upsert surviving chunks
        if surviving:
            rag_client.upsert(self.collection, surviving)
            log.info(
                "pipeline.run_complete",
                collection=self.collection,
                doc_id=doc.metadata.get("doc_id"),
                chunks_upserted=len(surviving),
            )
        else:
            log.info(
                "pipeline.all_chunks_rejected",
                collection=self.collection,
                doc_id=doc.metadata.get("doc_id"),
            )
