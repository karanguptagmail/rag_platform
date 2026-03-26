"""
PipelineFactory — creates IngestionPipeline instances by type.

Adding a new pipeline type (e.g. "experimental") requires only a new branch here.
No changes to consumer, base, or any stage.
"""
from __future__ import annotations

from typing import Literal

from pipelines.base import IngestionPipeline
from pipelines.stages.chunker import Chunker
from pipelines.stages.cleaner import Cleaner
from pipelines.stages.deduplicator import Deduplicator
from pipelines.stages.enricher import Enricher
from pipelines.stages.validator import Validator


class PipelineFactory:
    @staticmethod
    def create(pipeline_type: Literal["bad", "good"]) -> IngestionPipeline:
        """
        bad  → no stages, no chunker, raw doc dumped as-is into bad_docs
        good → Cleaner → Chunker → Enricher → Validator → Deduplicator → good_docs
        """
        if pipeline_type == "bad":
            return IngestionPipeline(
                collection="bad_docs",
                pre_stages=[],
                chunker=None,
                post_stages=[],
            )
        if pipeline_type == "good":
            return IngestionPipeline(
                collection="good_docs",
                pre_stages=[Cleaner()],
                chunker=Chunker(),
                post_stages=[Enricher(), Validator(), Deduplicator()],
            )
        raise ValueError(f"Unknown pipeline type: {pipeline_type!r}")
