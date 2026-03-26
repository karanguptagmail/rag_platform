"""
Chunker — NOT a PipelineStage. Called directly by IngestionPipeline.run().

Uses RecursiveCharacterTextSplitter(chunk_size=512, chunk_overlap=50).
Preserves all metadata from the parent document on each chunk.
chunk_index and total_chunks are added by IngestionPipeline.run() after chunking.
"""
from __future__ import annotations

from langchain_core.documents import Document
from langchain_text_splitters import RecursiveCharacterTextSplitter


class Chunker:
    def __init__(self, chunk_size: int = 512, chunk_overlap: int = 50) -> None:
        self._splitter = RecursiveCharacterTextSplitter(
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
        )

    def split(self, doc: Document) -> list[Document]:
        """
        Split document into chunks. Each chunk inherits parent metadata.
        chunk_index and total_chunks NOT set here — IngestionPipeline.run() handles that.
        """
        chunks = self._splitter.split_documents([doc])
        # Ensure parent metadata is on every chunk (split_documents copies it, but be explicit)
        for chunk in chunks:
            chunk.metadata = {**doc.metadata, **chunk.metadata}
        return chunks
