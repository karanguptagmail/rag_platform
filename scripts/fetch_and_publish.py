"""
Standalone doc poller — fetches configured dbt doc URLs, detects changes via
content hash, and publishes only changed docs to the webhook server.

Usage:
    python scripts/fetch_and_publish.py               # run once
    python scripts/fetch_and_publish.py --watch        # poll every 15 minutes
"""
from __future__ import annotations

import argparse
import os
import time

import structlog

from producer.doc_fetcher import fetch_doc
from producer.simulate_webhook import simulate

log = structlog.get_logger()

DBT_DOC_URLS = [
    "https://docs.getdbt.com/docs/introduction",
    "https://docs.getdbt.com/docs/build/models",
    "https://docs.getdbt.com/docs/build/tests",
    "https://docs.getdbt.com/docs/build/sources",
    "https://docs.getdbt.com/docs/build/snapshots",
]

POLL_INTERVAL_SECONDS = 900  # 15 minutes

# In-process hash cache — avoids redundant publishes within the same process run
_hash_cache: dict[str, str] = {}


def run_once(webhook_url: str = "http://localhost:8000/webhook/docs") -> None:
    """Fetch all configured URLs, publish only those whose content hash has changed."""
    published = 0
    skipped = 0
    for url in DBT_DOC_URLS:
        try:
            payload = fetch_doc(url)
            doc_id = payload["doc_id"]
            content_hash = payload["content_hash"]

            if _hash_cache.get(doc_id) == content_hash:
                log.info("fetch_and_publish.skipped_unchanged", doc_id=doc_id, url=url)
                skipped += 1
                continue

            simulate(url, webhook_url)
            _hash_cache[doc_id] = content_hash
            published += 1

        except Exception:
            log.exception("fetch_and_publish.error", url=url)

    log.info("fetch_and_publish.done", published=published, skipped=skipped)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Poll dbt docs and publish changes")
    parser.add_argument("--watch", action="store_true", help="Poll continuously every 15 minutes")
    parser.add_argument("--webhook-url", default=os.getenv("WEBHOOK_URL", "http://localhost:8000/webhook/docs"))
    args = parser.parse_args()

    if args.watch:
        log.info("fetch_and_publish.watch_started", interval_seconds=POLL_INTERVAL_SECONDS)
        while True:
            run_once(webhook_url=args.webhook_url)
            time.sleep(POLL_INTERVAL_SECONDS)
    else:
        run_once(webhook_url=args.webhook_url)
