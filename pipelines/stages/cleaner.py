"""
Cleaner — pre-chunk stage, operates on the whole document.

Uses BeautifulSoup to strip HTML tags, normalizes whitespace,
removes nav/footer boilerplate, standardizes encoding to UTF-8.
Returns [Document] with clean page_content and original metadata preserved.
"""
from __future__ import annotations

import re

import structlog
from bs4 import BeautifulSoup
from langchain_core.documents import Document

log = structlog.get_logger()

# Tags whose entire content (text + children) should be removed
_REMOVE_TAGS = {"nav", "footer", "header", "aside", "script", "style", "noscript"}

_BOILERPLATE_PATTERNS = [
    re.compile(r"skip to (main )?content", re.I),
    re.compile(r"cookie(s)? (policy|notice|consent)", re.I),
    re.compile(r"accept (all )?cookies", re.I),
]


class Cleaner:
    """Implements PipelineStage Protocol."""

    def transform(self, doc: Document) -> list[Document] | None:
        """Strip HTML, normalize whitespace, remove boilerplate. Returns [cleaned_doc]."""
        html = doc.page_content

        # Ensure UTF-8 string
        if isinstance(html, bytes):
            html = html.decode("utf-8", errors="replace")

        soup = BeautifulSoup(html, "html.parser")

        # Remove boilerplate tags wholesale
        for tag in soup.find_all(_REMOVE_TAGS):
            tag.decompose()

        # Extract visible text
        text = soup.get_text(separator="\n")

        # Normalize whitespace: collapse blank lines and leading/trailing spaces
        lines = [line.strip() for line in text.splitlines()]
        lines = [line for line in lines if line]  # drop empty lines
        clean_text = "\n".join(lines)

        # Strip boilerplate sentences
        clean_lines = []
        for line in clean_text.splitlines():
            if any(p.search(line) for p in _BOILERPLATE_PATTERNS):
                continue
            clean_lines.append(line)
        clean_text = "\n".join(clean_lines)

        log.debug(
            "cleaner.cleaned",
            doc_id=doc.metadata.get("doc_id"),
            original_len=len(doc.page_content),
            cleaned_len=len(clean_text),
        )
        return [Document(page_content=clean_text, metadata=doc.metadata)]
