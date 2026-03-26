"""
Answer quality scorer.

Computes a QualityScore from a ComparisonResult:
  - retrieval_delta: bad_score - good_score (positive = good pipeline retrieved closer matches)
  - source_diversity: number of unique doc_ids in retrieved chunks
  - answer_length_ratio: len(good_answer) / len(bad_answer)

Note: these are proxy metrics. They quantify pipeline differences, not absolute answer quality.
ChromaDB distances are lower-is-better, so bad_score - good_score > 0 means good pipeline is closer.
"""
from __future__ import annotations

from dataclasses import dataclass

from rag.query_engine import ComparisonResult


@dataclass
class QualityScore:
    retrieval_delta: float      # bad_score - good_score (positive = good pipeline closer)
    good_source_diversity: int  # unique doc_ids in good chunks
    bad_source_diversity: int   # unique doc_ids in bad chunks
    answer_length_ratio: float  # len(good) / len(bad)


def score_answer(result: ComparisonResult) -> QualityScore:
    """Compute quality metrics from a ComparisonResult."""
    retrieval_delta = result.bad_score - result.good_score
    good_diversity = len({c.metadata.get("doc_id") for c in result.good_chunks if c.metadata.get("doc_id")})
    bad_diversity = len({c.metadata.get("doc_id") for c in result.bad_chunks if c.metadata.get("doc_id")})
    length_ratio = len(result.good_answer) / max(len(result.bad_answer), 1)

    return QualityScore(
        retrieval_delta=retrieval_delta,
        good_source_diversity=good_diversity,
        bad_source_diversity=bad_diversity,
        answer_length_ratio=length_ratio,
    )
