"""
Unified RAG client — embeddings + ChromaDB operations in one place.

Loads sentence-transformers/all-MiniLM-L6-v2 locally (no API cost).
ChromaDB upsert key: f"{doc_id}_{chunk_index}" for per-chunk addressability.
delete_by_doc_id uses ChromaDB metadata filter: where={"doc_id": doc_id}
"""
from __future__ import annotations

import chromadb
import structlog
from langchain_core.documents import Document
from sentence_transformers import SentenceTransformer

log = structlog.get_logger()

EMBEDDING_MODEL = "all-MiniLM-L6-v2"


class RAGClient:
    def __init__(self, chroma_host: str, chroma_port: int) -> None:
        self._model = SentenceTransformer(EMBEDDING_MODEL)
        self._chroma = chromadb.HttpClient(host=chroma_host, port=chroma_port)
        log.info("rag_client.ready", host=chroma_host, port=chroma_port, model=EMBEDDING_MODEL)

    def embed(self, texts: list[str]) -> list[list[float]]:
        """Embed a list of strings. Returns list of float vectors."""
        return self._model.encode(texts, show_progress_bar=False).tolist()

    def upsert(self, collection: str, docs: list[Document]) -> None:
        """
        Upsert documents into ChromaDB collection.
        ID = f"{doc.metadata['doc_id']}_{doc.metadata['chunk_index']}"
        """
        if not docs:
            return
        col = self._chroma.get_or_create_collection(collection)
        ids = [f"{d.metadata['doc_id']}_{d.metadata['chunk_index']}" for d in docs]
        texts = [d.page_content for d in docs]
        embeddings = self.embed(texts)
        metadatas = [
            {k: str(v) for k, v in d.metadata.items()}  # ChromaDB requires string values
            for d in docs
        ]
        col.upsert(ids=ids, embeddings=embeddings, documents=texts, metadatas=metadatas)
        log.info("rag_client.upserted", collection=collection, count=len(docs))

    def query(self, collection: str, query_text: str, n_results: int = 5) -> list[Document]:
        """Embed query_text and retrieve top-n similar chunks from collection."""
        col = self._chroma.get_or_create_collection(collection)
        embedding = self.embed([query_text])
        results = col.query(query_embeddings=embedding, n_results=n_results)
        docs = []
        for i, text in enumerate(results["documents"][0]):
            metadata = results["metadatas"][0][i] if results["metadatas"] else {}
            metadata["_distance"] = results["distances"][0][i] if results["distances"] else None
            docs.append(Document(page_content=text, metadata=metadata))
        log.debug("rag_client.queried", collection=collection, n_results=len(docs))
        return docs

    def delete_by_doc_id(self, collection: str, doc_id: str) -> None:
        """Delete all chunks for a doc_id using ChromaDB metadata filter."""
        col = self._chroma.get_or_create_collection(collection)
        col.delete(where={"doc_id": doc_id})
        log.info("rag_client.deleted", collection=collection, doc_id=doc_id)
