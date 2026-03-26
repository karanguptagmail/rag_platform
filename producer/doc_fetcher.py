"""
Fetches public technical documents (dbt docs) via HTTP.
Extracts clean text and title using BeautifulSoup, computes MD5 content hash.
Returns a DocPayload ready for publishing to Kafka.
"""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone

import httpx
import structlog
from bs4 import BeautifulSoup

log = structlog.get_logger()


def _url_to_doc_id(url: str) -> str:
    """Convert a URL to a stable slug identifier."""
    slug = re.sub(r"https?://", "", url)
    slug = re.sub(r"[^\w\-]", "_", slug)
    slug = re.sub(r"_+", "_", slug).strip("_")
    return slug[:128]


def fetch_doc(url: str) -> dict:
    """
    Fetch URL, extract text via BeautifulSoup, compute MD5 hash.

    Returns dict matching DocPayload schema:
    {doc_id, url, title, page_content, source, fetched_at, content_hash}
    """
    log.info("doc_fetcher.fetching", url=url)
    response = httpx.get(url, follow_redirects=True, timeout=30)
    response.raise_for_status()

    soup = BeautifulSoup(response.text, "html.parser")

    # Extract title
    title_tag = soup.find("title")
    title = title_tag.get_text(strip=True) if title_tag else url

    # Use raw HTML as page_content — Cleaner will strip it later
    # This allows bad pipeline to keep raw HTML and good pipeline to clean it
    page_content = response.text

    content_hash = hashlib.md5(page_content.encode("utf-8")).hexdigest()
    doc_id = _url_to_doc_id(url)
    fetched_at = datetime.now(timezone.utc).isoformat()

    log.info(
        "doc_fetcher.fetched",
        doc_id=doc_id,
        url=url,
        content_hash=content_hash,
        size=len(page_content),
    )

    return {
        "doc_id": doc_id,
        "url": url,
        "title": title,
        "page_content": page_content,
        "source": url,
        "fetched_at": fetched_at,
        "content_hash": content_hash,
    }
