"""
Shared pytest fixtures — synthetic documents, no real Kafka or ChromaDB needed for unit tests.
"""
from __future__ import annotations

import pytest
from langchain_core.documents import Document


@pytest.fixture
def sample_html_doc() -> Document:
    """A raw HTML document as it would arrive from Kafka — uncleaned."""
    return Document(
        page_content="""
        <html><head><title>dbt Models</title></head>
        <body>
        <nav>Skip to content | Home | Docs</nav>
        <main>
        <h1>dbt Models</h1>
        <p>A dbt model is a SELECT statement. dbt will compile and run this SELECT
        statement against your data warehouse, materializing the results as a table
        or view depending on your configuration.</p>
        <p>Models are defined in .sql files in your models directory.</p>
        </main>
        <footer>Cookie policy | Privacy</footer>
        </body></html>
        """,
        metadata={
            "doc_id": "dbt-models",
            "url": "https://docs.getdbt.com/docs/build/models",
            "source": "dbt_docs",
            "fetched_at": "2026-03-26T09:00:00Z",
            "content_hash": "abc123",
        },
    )


@pytest.fixture
def sample_clean_doc() -> Document:
    """A cleaned document ready for chunking."""
    return Document(
        page_content=(
            "dbt Models\n\n"
            "A dbt model is a SELECT statement. dbt will compile and run this SELECT "
            "statement against your data warehouse, materializing the results as a table "
            "or view depending on your configuration.\n\n"
            "Models are defined in .sql files in your models directory."
        ),
        metadata={
            "doc_id": "dbt-models",
            "url": "https://docs.getdbt.com/docs/build/models",
            "source": "dbt_docs",
            "fetched_at": "2026-03-26T09:00:00Z",
            "content_hash": "abc123",
        },
    )


@pytest.fixture
def sample_chunk(sample_clean_doc) -> Document:
    """A single chunk as it would exist after Chunker + Enricher."""
    return Document(
        page_content="A dbt model is a SELECT statement.",
        metadata={
            **sample_clean_doc.metadata,
            "chunk_index": 0,
            "total_chunks": 3,
            "word_count": 8,
        },
    )


@pytest.fixture
def too_short_doc() -> Document:
    """A document that should be rejected by Validator (< 50 chars)."""
    return Document(
        page_content="Too short.",
        metadata={"doc_id": "short-doc", "content_hash": "xyz"},
    )


@pytest.fixture
def boilerplate_doc() -> Document:
    """A document that should be rejected by Validator (boilerplate)."""
    return Document(
        page_content="Cookie policy Privacy policy Terms of service",
        metadata={"doc_id": "boilerplate-doc", "content_hash": "bpl"},
    )
