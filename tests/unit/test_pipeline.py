"""
Unit tests for PipelineFactory and IngestionPipeline composition.
Verifies factory wiring — not end-to-end execution.
"""
from __future__ import annotations

import pytest

from pipelines.base import IngestionPipeline, PipelineStage
from pipelines.factory import PipelineFactory
from pipelines.stages.chunker import Chunker
from pipelines.stages.cleaner import Cleaner
from pipelines.stages.deduplicator import Deduplicator
from pipelines.stages.enricher import Enricher
from pipelines.stages.validator import Validator


class TestPipelineFactory:
    def test_bad_pipeline_has_no_stages(self):
        pipeline = PipelineFactory.create("bad")
        assert pipeline.pre_stages == []
        assert pipeline.chunker is None
        assert pipeline.post_stages == []

    def test_bad_pipeline_targets_bad_docs(self):
        assert PipelineFactory.create("bad").collection == "bad_docs"

    def test_good_pipeline_targets_good_docs(self):
        assert PipelineFactory.create("good").collection == "good_docs"

    def test_good_pipeline_pre_stage_is_cleaner(self):
        pipeline = PipelineFactory.create("good")
        assert len(pipeline.pre_stages) == 1
        assert isinstance(pipeline.pre_stages[0], Cleaner)

    def test_good_pipeline_has_chunker(self):
        pipeline = PipelineFactory.create("good")
        assert isinstance(pipeline.chunker, Chunker)

    def test_good_pipeline_post_stages_order(self):
        pipeline = PipelineFactory.create("good")
        assert len(pipeline.post_stages) == 3
        assert isinstance(pipeline.post_stages[0], Enricher)
        assert isinstance(pipeline.post_stages[1], Validator)
        assert isinstance(pipeline.post_stages[2], Deduplicator)

    def test_all_post_stages_implement_protocol(self):
        pipeline = PipelineFactory.create("good")
        for stage in pipeline.post_stages:
            assert isinstance(stage, PipelineStage)

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="Unknown pipeline type"):
            PipelineFactory.create("unknown")  # type: ignore
