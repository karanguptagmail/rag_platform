"""
Validator — post-chunk stage, quality gate.

Rejects chunks that are too short, invalid UTF-8, or pure boilerplate.
Returns None to signal rejection — chunk will not be upserted.
Returns [doc] if chunk passes all checks.
"""
from __future__ import annotations

import re

import structlog
from langchain_core.documents import Document

log = structlog.get_logger()

MIN_CHARS = 50

BOILERPLATE_PATTERNS = [
    re.compile(r"^\s*$"),                              # empty or whitespace only
    re.compile(r"^(cookie|privacy) policy", re.I),    # cookie banners
    re.compile(r"^(navigation|skip to content)", re.I),
]


class Validator:
    """Implements PipelineStage Protocol."""

    def transform(self, doc: Document) -> list[Document] | None:
        """
        Returns None (reject) if:
          - len(page_content) < MIN_CHARS
          - content is not valid UTF-8
          - content matches boilerplate regex patterns
        Returns [doc] if all checks pass.
        """
        text = doc.page_content
        doc_id = doc.metadata.get("doc_id")
        chunk_index = doc.metadata.get("chunk_index")

        # Length check
        if len(text) < MIN_CHARS:
            log.debug("validator.rejected_too_short", doc_id=doc_id, chunk_index=chunk_index, length=len(text))
            return None

        # UTF-8 check
        try:
            text.encode("utf-8").decode("utf-8")
        except (UnicodeEncodeError, UnicodeDecodeError):
            log.debug("validator.rejected_invalid_utf8", doc_id=doc_id, chunk_index=chunk_index)
            return None

        # Boilerplate check
        for pattern in BOILERPLATE_PATTERNS:
            if pattern.search(text.strip()):
                log.debug("validator.rejected_boilerplate", doc_id=doc_id, chunk_index=chunk_index)
                return None

        return [doc]
