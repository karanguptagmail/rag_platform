# Enterprise RAG Reference Platform — Data Quality Benchmark

A local-first reference platform demonstrating how data engineering quality
directly impacts AI answer quality. Same model, same question, two pipelines —
dramatically different results.

> **Core thesis:** AI success depends more on data engineering quality than on model selection.

---

## What This Demonstrates

Two parallel Kafka-driven ingestion pipelines process the same documents:

| | Bad Pipeline | Good Pipeline |
|-|-------------|---------------|
| Cleaning | None — raw HTML preserved | BeautifulSoup strips tags & boilerplate |
| Chunking | Full doc as 1 chunk | 512-token chunks, 50-token overlap |
| Metadata | None | source, date, chunk_index, content_hash |
| Dedup | None — duplicates stack up | SQLite doc_index + ChromaDB delete/insert |
| Validation | None | Min length, UTF-8, boilerplate rejection |

Same question to both → side-by-side answer comparison via `QueryEngine.compare()`.

---

## Architecture

```
simulate_webhook.py → FastAPI /webhook/docs → Kafka docs.raw
                                                    │
                          ┌─────────────────────────┴──────────────────────────┐
                          │                                                      │
                PipelineConsumer                                      PipelineConsumer
                group_id="bad_pipeline"                           group_id="good_pipeline"
                PipelineFactory.create("bad")                     PipelineFactory.create("good")
                          │                                                      │
                     bad_docs (ChromaDB)                              good_docs (ChromaDB)
                          │                                                      │
                          └─────────────────────────┬──────────────────────────┘
                                                    │
                                          QueryEngine.compare()
                                          (Claude claude-sonnet-4-6)
                                                    │
                                         ComparisonResult + Metrics
```

### Service Map

| Service | Container | Port | Purpose |
|---------|-----------|------|---------|
| Zookeeper | `zookeeper` | 2181 | Kafka coordination |
| Kafka | `kafka` | 9092 | Message broker (`docs.raw` topic) |
| ChromaDB | `chromadb` | 8001 | Vector store (`bad_docs`, `good_docs`) |
| Webhook Server | `webhook_server` | 8000 | FastAPI — receives doc POSTs, publishes to Kafka |
| Bad Consumer | `bad_consumer` | — | Consumes `docs.raw`, no cleaning, raw dump to ChromaDB |
| Good Consumer | `good_consumer` | — | Consumes `docs.raw`, full pipeline, clean chunks |

---

## Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin) — `docker compose version` must work
- Python 3.11+
- An Anthropic API key — get one at [console.anthropic.com](https://console.anthropic.com)

---

## Quick Start

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd rag_platform

cp .env.example .env
# Open .env and set ANTHROPIC_API_KEY=sk-ant-...
```

### 2. Start all services

```bash
docker compose up -d
```

This starts 6 containers. First run will pull/build images (~2-3 minutes).

Verify everything is healthy:

```bash
docker compose ps
# All 6 services should show "Up"

curl http://localhost:8000/health
# {"status":"ok"}

curl http://localhost:8001/api/v1/heartbeat
# {"nanosecond heartbeat":...}
```

### 3. Install Python dependencies (for local scripts and notebook)

```bash
pip install -r requirements.txt
```

### 4. Ingest documents

Send dbt documentation pages through the webhook — they will be processed by both pipelines simultaneously:

```bash
# Ingest one doc
python -m producer.simulate_webhook --url https://docs.getdbt.com/docs/introduction

# Ingest the full benchmark set (5 docs)
python scripts/fetch_and_publish.py

# Watch mode — polls every 15 minutes, only publishes changed docs
python scripts/fetch_and_publish.py --watch
```

Each call to `simulate_webhook` fetches the URL, builds a `DocPayload`, and POSTs it to the webhook server. The server publishes to Kafka `docs.raw`. Both `bad_consumer` and `good_consumer` independently consume every message and write to their respective ChromaDB collections.

### 5. Query both pipelines

```bash
python -c "
from rag.query_engine import QueryEngine
engine = QueryEngine.from_env()
result = engine.compare('What are dbt models?')
print('--- BAD PIPELINE ---')
print(result.bad_answer)
print()
print('--- GOOD PIPELINE ---')
print(result.good_answer)
print()
print(f'Bad retrieval distance:  {result.bad_score:.4f}')
print(f'Good retrieval distance: {result.good_score:.4f}')
print(f'(Lower distance = closer match. Delta: {result.bad_score - result.good_score:+.4f})')
"
```

### 6. View the observability dashboard

```bash
python -m observability.dashboard
```

Shows per-pipeline ingest stats (runs, docs, chunks, dupes, failures) and the last 5 query comparisons with score delta highlighted.

### 7. Run the end-to-end demo notebook

```bash
jupyter notebook notebooks/demo.ipynb
```

The notebook walks through: service health check → ingest 5 docs → run 5 benchmark questions → side-by-side comparison → metrics summary.

---

## Running Tests

```bash
# Unit tests — no Docker required
pytest tests/unit/ -v

# Integration tests — requires docker compose up -d
pytest tests/integration/ -m integration -v
```

---

## Stopping and Cleanup

```bash
# Stop all containers (keeps volumes/data)
docker compose down

# Stop and delete all data (ChromaDB, Kafka logs)
docker compose down -v
rm -rf data/
```

---

## Project Structure

```
rag_platform/
├── producer/
│   ├── webhook_server.py      FastAPI app — POST /webhook/docs → Kafka
│   ├── kafka_client.py        KafkaProducerClient + KafkaConsumerClient
│   ├── doc_fetcher.py         HTTP fetch + BeautifulSoup + MD5 hash
│   └── simulate_webhook.py    CLI: fetch URL → POST to webhook server
│
├── pipelines/
│   ├── base.py                PipelineStage Protocol + IngestionPipeline.run()
│   ├── factory.py             PipelineFactory.create("bad"|"good")
│   ├── consumer.py            PipelineConsumer — Kafka → pipeline.run()
│   └── stages/
│       ├── cleaner.py         Strip HTML, normalize whitespace (good only)
│       ├── chunker.py         RecursiveCharacterTextSplitter 512/50 (good only)
│       ├── enricher.py        Add word_count metadata (good only)
│       ├── validator.py       Reject short/boilerplate chunks (good only)
│       └── deduplicator.py    Hash lookup → skip/replace via doc_index (good only)
│
├── rag/
│   ├── client.py              RAGClient — embed (MiniLM) + ChromaDB upsert/query/delete
│   ├── retriever.py           Query bad_docs + good_docs in parallel
│   ├── llm_client.py          Claude API — identical prompt template for both pipelines
│   └── query_engine.py        QueryEngine.compare() → ComparisonResult
│
├── observability/
│   ├── metrics_store.py       SQLite — doc_index + ingest_metrics + query_metrics
│   ├── answer_quality.py      QualityScore — retrieval delta, source diversity
│   └── dashboard.py           Rich CLI — pipeline stats + query comparison table
│
├── scripts/
│   ├── consumer_main.py       Docker entrypoint — reads PIPELINE_TYPE, starts consumer
│   └── fetch_and_publish.py   Poller — fetch dbt docs, publish changes to webhook
│
├── notebooks/
│   └── demo.ipynb             End-to-end walkthrough (5 steps)
│
├── tests/
│   ├── unit/                  PipelineFactory wiring + stage behaviour tests
│   └── integration/           Full flow tests (requires Docker Compose)
│
├── docker-compose.yml         6-service stack
├── Dockerfile.webhook         Image for webhook_server service
├── Dockerfile.consumer        Image for bad_consumer + good_consumer services
├── .env.example               Environment variable template
└── requirements.txt           Python dependencies
```

---

## How Deduplication Works

The good pipeline uses a two-layer dedup strategy:

```
Incoming doc (doc_id, content_hash)
        │
        ▼
SQLite doc_index.SELECT(doc_id)
        │
    ┌───┴───────────────────────────────┐
    │ Not found                         │ Found
    ▼                                   ▼
INSERT into doc_index        content_hash matches?
Allow chunks through                │
                            ┌───────┴──────────┐
                            │ Yes (same hash)  │ No (changed)
                            ▼                  ▼
                         Skip doc         DELETE all ChromaDB
                         (duplicate)      chunks for doc_id
                                          UPDATE doc_index
                                          Allow new chunks through
```

The `_skip_doc_ids` set in `Deduplicator` tracks which docs to suppress for subsequent chunks within the same batch, since the decision is made on `chunk_index == 0`.

---

## Key Design Decisions

**Why different Kafka consumer groups?**
Each consumer uses a unique `group_id` (`bad_pipeline`, `good_pipeline`). Kafka tracks offsets per `(group_id, topic, partition)`, so both consumers independently receive every message — no message splitting between them.

**Why is Chunker not a PipelineStage?**
`PipelineStage.transform()` is `doc → list[Document]`. Pre-stages run on the whole document, post-stages run per chunk. Chunker sits between these layers and is called directly by `IngestionPipeline.run()`. This avoids fan-out complexity inside the stage protocol.

**Why SQLite for the doc_index?**
Fast O(1) PK lookup by `doc_id` before touching ChromaDB. ChromaDB metadata filters (`where={"doc_id": ...}`) are slower and require a full collection scan. SQLite gives us the classic lookup-table pattern familiar from data warehousing.

**Why identical prompts for both pipelines?**
The point of the benchmark is to isolate data quality as the variable. Using the same `PROMPT_TEMPLATE` with the same Claude model (`claude-sonnet-4-6`) ensures the only difference is what the retriever returns.

---

## Phase 2 — AWS Deployment (Planned)

| Local | AWS |
|-------|-----|
| Kafka (Docker) | MSK |
| ChromaDB (Docker) | OpenSearch or Pinecone |
| SQLite | RDS PostgreSQL |
| FastAPI (Docker) | API Gateway + Lambda |
| Consumers (Docker) | ECS Fargate |
| `fetch_and_publish.py` | EventBridge + Lambda |
