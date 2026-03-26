"""
Parametrized unit tests for all PipelineStage implementations.
No real Kafka or ChromaDB — uses synthetic Document fixtures from conftest.py.
"""
from __future__ import annotations

import pytest
from langchain_core.documents import Document

from pipelines.stages.chunker import Chunker
from pipelines.stages.cleaner import Cleaner
from pipelines.stages.enricher import Enricher
from pipelines.stages.validator import Validator


class TestCleaner:
    def test_strips_html_tags(self, sample_html_doc):
        cleaner = Cleaner()
        result = cleaner.transform(sample_html_doc)
        assert result is not None
        assert len(result) == 1
        assert "<html>" not in result[0].page_content
        assert "<nav>" not in result[0].page_content

    def test_removes_boilerplate(self, sample_html_doc):
        cleaner = Cleaner()
        result = cleaner.transform(sample_html_doc)
        assert "Cookie policy" not in result[0].page_content
        assert "Skip to content" not in result[0].page_content

    def test_preserves_metadata(self, sample_html_doc):
        cleaner = Cleaner()
        result = cleaner.transform(sample_html_doc)
        assert result[0].metadata["doc_id"] == sample_html_doc.metadata["doc_id"]

    def test_returns_list(self, sample_html_doc):
        result = Cleaner().transform(sample_html_doc)
        assert isinstance(result, list)


class TestChunker:
    def test_splits_long_doc(self, sample_clean_doc):
        chunker = Chunker(chunk_size=50, chunk_overlap=10)
        chunks = chunker.split(sample_clean_doc)
        assert len(chunks) > 1

    def test_short_doc_stays_single_chunk(self):
        doc = Document(page_content="Short content.", metadata={"doc_id": "x"})
        chunker = Chunker(chunk_size=512, chunk_overlap=50)
        chunks = chunker.split(doc)
        assert len(chunks) == 1

    def test_inherits_parent_metadata(self, sample_clean_doc):
        chunker = Chunker(chunk_size=50, chunk_overlap=5)
        chunks = chunker.split(sample_clean_doc)
        for chunk in chunks:
            assert chunk.metadata["doc_id"] == sample_clean_doc.metadata["doc_id"]


class TestEnricher:
    def test_adds_word_count(self, sample_chunk):
        enricher = Enricher()
        result = enricher.transform(sample_chunk)
        assert result is not None
        assert "word_count" in result[0].metadata
        assert result[0].metadata["word_count"] > 0

    def test_preserves_existing_metadata(self, sample_chunk):
        enricher = Enricher()
        result = enricher.transform(sample_chunk)
        assert result[0].metadata["doc_id"] == sample_chunk.metadata["doc_id"]
        assert result[0].metadata["chunk_index"] == sample_chunk.metadata["chunk_index"]


class TestValidator:
    def test_passes_valid_chunk(self, sample_chunk):
        validator = Validator()
        result = validator.transform(sample_chunk)
        assert result is not None
        assert len(result) == 1

    def test_rejects_too_short(self, too_short_doc):
        validator = Validator()
        result = validator.transform(too_short_doc)
        assert result is None

    def test_rejects_boilerplate(self, boilerplate_doc):
        validator = Validator()
        result = validator.transform(boilerplate_doc)
        assert result is None

    def test_rejects_empty(self):
        doc = Document(page_content="   ", metadata={"doc_id": "empty"})
        assert Validator().transform(doc) is None
