"""
Retriever — queries both bad_docs and good_docs for a given question.
Returns top-k chunks from each collection with similarity scores.
"""
from __future__ import annotations

import structlog
from langchain_core.documents import Document

from rag.client import RAGClient

log = structlog.get_logger()


class Retriever:
    def __init__(self, rag_client: RAGClient, n_results: int = 5) -> None:
        self._client = rag_client
        self._n_results = n_results

    def retrieve(self, question: str) -> dict[str, list[Document]]:
        """
        Query both collections with the same question.
        Returns {"bad": list[Document], "good": list[Document]}
        Each Document includes similarity distance in metadata["_distance"].
        """
        bad_chunks = self._client.query("bad_docs", question, self._n_results)
        good_chunks = self._client.query("good_docs", question, self._n_results)
        log.debug(
            "retriever.retrieved",
            question=question[:80],
            bad_count=len(bad_chunks),
            good_count=len(good_chunks),
        )
        return {"bad": bad_chunks, "good": good_chunks}
