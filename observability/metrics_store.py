"""
MetricsStore — SQLite-backed store with three tables:

1. doc_index(doc_id PK, content_hash, total_chunks, last_updated)
   Fast lookup table used by Deduplicator before touching ChromaDB.
   Pattern: SELECT → skip/insert/replace (same as SQL MERGE).

2. ingest_metrics(id, pipeline, docs_processed, chunks_created,
                  duplicates_skipped, validation_failures, duration_ms, timestamp)
   Pipeline run history for observability dashboard.

3. query_metrics(id, question, bad_score, good_score, timestamp)
   RAG query comparison history.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import structlog

log = structlog.get_logger()

DDL = """
CREATE TABLE IF NOT EXISTS doc_index (
    doc_id          TEXT PRIMARY KEY,
    content_hash    TEXT NOT NULL,
    total_chunks    INTEGER NOT NULL,
    last_updated    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ingest_metrics (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline            TEXT NOT NULL,
    docs_processed      INTEGER DEFAULT 0,
    chunks_created      INTEGER DEFAULT 0,
    duplicates_skipped  INTEGER DEFAULT 0,
    validation_failures INTEGER DEFAULT 0,
    duration_ms         INTEGER DEFAULT 0,
    timestamp           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS query_metrics (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    question    TEXT NOT NULL,
    bad_score   REAL,
    good_score  REAL,
    timestamp   TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class MetricsStore:
    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(DDL)
        self._conn.commit()
        log.info("metrics_store.ready", db_path=db_path)

    # --- doc_index methods (used by Deduplicator) ---

    def get_doc(self, doc_id: str) -> dict | None:
        """SELECT from doc_index WHERE doc_id = ?. Returns row dict or None."""
        row = self._conn.execute(
            "SELECT doc_id, content_hash, total_chunks, last_updated FROM doc_index WHERE doc_id = ?",
            (doc_id,),
        ).fetchone()
        return dict(row) if row else None

    def upsert_doc(self, doc_id: str, content_hash: str, total_chunks: int) -> None:
        """INSERT OR REPLACE into doc_index — equivalent to SQL MERGE on doc_id PK."""
        self._conn.execute(
            """
            INSERT INTO doc_index (doc_id, content_hash, total_chunks, last_updated)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(doc_id) DO UPDATE SET
                content_hash = excluded.content_hash,
                total_chunks = excluded.total_chunks,
                last_updated = excluded.last_updated
            """,
            (doc_id, content_hash, total_chunks, _now()),
        )
        self._conn.commit()
        log.debug("doc_index.upserted", doc_id=doc_id, content_hash=content_hash)

    def delete_doc(self, doc_id: str) -> None:
        """DELETE from doc_index WHERE doc_id = ?."""
        self._conn.execute("DELETE FROM doc_index WHERE doc_id = ?", (doc_id,))
        self._conn.commit()
        log.debug("doc_index.deleted", doc_id=doc_id)

    # --- ingest metrics ---

    def record_ingest(
        self,
        pipeline: str,
        docs_processed: int,
        chunks_created: int,
        duplicates_skipped: int,
        validation_failures: int,
        duration_ms: int,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO ingest_metrics
                (pipeline, docs_processed, chunks_created, duplicates_skipped,
                 validation_failures, duration_ms, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (pipeline, docs_processed, chunks_created, duplicates_skipped,
             validation_failures, duration_ms, _now()),
        )
        self._conn.commit()
        log.info(
            "ingest.recorded",
            pipeline=pipeline,
            docs=docs_processed,
            chunks=chunks_created,
            dupes=duplicates_skipped,
            failures=validation_failures,
            duration_ms=duration_ms,
        )

    # --- query metrics ---

    def record_query(self, question: str, bad_score: float, good_score: float) -> None:
        self._conn.execute(
            "INSERT INTO query_metrics (question, bad_score, good_score, timestamp) VALUES (?, ?, ?, ?)",
            (question, bad_score, good_score, _now()),
        )
        self._conn.commit()

    # --- summary (used by dashboard) ---

    def get_summary(self) -> dict:
        """Returns aggregate stats for both pipelines + last 5 queries."""
        pipelines = {}
        for row in self._conn.execute(
            """
            SELECT
                pipeline,
                COUNT(*)            AS runs,
                SUM(docs_processed)      AS total_docs,
                SUM(chunks_created)      AS total_chunks,
                SUM(duplicates_skipped)  AS total_dupes,
                SUM(validation_failures) AS total_failures,
                AVG(duration_ms)         AS avg_duration_ms
            FROM ingest_metrics
            GROUP BY pipeline
            """
        ).fetchall():
            pipelines[row["pipeline"]] = dict(row)

        recent_queries = [
            dict(row)
            for row in self._conn.execute(
                "SELECT question, bad_score, good_score, timestamp FROM query_metrics ORDER BY id DESC LIMIT 5"
            ).fetchall()
        ]

        doc_count = self._conn.execute("SELECT COUNT(*) FROM doc_index").fetchone()[0]

        return {
            "pipelines": pipelines,
            "recent_queries": recent_queries,
            "indexed_docs": doc_count,
        }

    def close(self) -> None:
        self._conn.close()
