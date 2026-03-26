"""
QueryEngine — orchestrates retrieval + LLM for both pipelines, returns side-by-side comparison.

Usage:
    engine = QueryEngine.from_env()
    result = engine.compare("What are dbt models?")
    print(result.bad_answer)
    print(result.good_answer)
"""
from __future__ import annotations

import os
from dataclasses import dataclass

import structlog
from langchain_core.documents import Document

from rag.client import RAGClient
from rag.llm_client import AnswerResult, LLMClient
from rag.retriever import Retriever

log = structlog.get_logger()


@dataclass
class ComparisonResult:
    question: str
    bad_answer: str
    good_answer: str
    bad_chunks: list[Document]
    good_chunks: list[Document]
    bad_score: float   # mean similarity distance of retrieved bad chunks (lower = closer)
    good_score: float  # mean similarity distance of retrieved good chunks
    bad_tokens: int
    good_tokens: int


class QueryEngine:
    def __init__(self, retriever: Retriever, llm_client: LLMClient) -> None:
        self._retriever = retriever
        self._llm = llm_client

    @classmethod
    def from_env(cls) -> "QueryEngine":
        """Build QueryEngine from environment variables."""
        rag_client = RAGClient(
            chroma_host=os.getenv("CHROMA_HOST", "localhost"),
            chroma_port=int(os.getenv("CHROMA_PORT", "8001")),
        )
        retriever = Retriever(rag_client)
        llm_client = LLMClient(api_key=os.environ["ANTHROPIC_API_KEY"])
        return cls(retriever=retriever, llm_client=llm_client)

    def compare(self, question: str) -> ComparisonResult:
        """
        Retrieve from both collections, call LLM for each, return ComparisonResult.
        Identical prompt template used for both — only context differs.
        """
        chunks = self._retriever.retrieve(question)
        bad_chunks = chunks["bad"]
        good_chunks = chunks["good"]

        bad_answer = self._llm.answer(question, [c.page_content for c in bad_chunks])
        good_answer = self._llm.answer(question, [c.page_content for c in good_chunks])

        bad_score = _mean_distance(bad_chunks)
        good_score = _mean_distance(good_chunks)

        log.info(
            "query_engine.compared",
            question=question[:80],
            bad_score=bad_score,
            good_score=good_score,
            bad_tokens=bad_answer.tokens_used,
            good_tokens=good_answer.tokens_used,
        )

        return ComparisonResult(
            question=question,
            bad_answer=bad_answer.text,
            good_answer=good_answer.text,
            bad_chunks=bad_chunks,
            good_chunks=good_chunks,
            bad_score=bad_score,
            good_score=good_score,
            bad_tokens=bad_answer.tokens_used,
            good_tokens=good_answer.tokens_used,
        )


def _mean_distance(chunks: list[Document]) -> float:
    """Mean similarity distance from ChromaDB (_distance metadata). Lower = closer match."""
    distances = [float(c.metadata["_distance"]) for c in chunks if "_distance" in c.metadata]
    return sum(distances) / len(distances) if distances else 1.0
