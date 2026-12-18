# News Ingestion & Preprocessing Layer (`lightrag.news`)

`lightrag.news` wraps LightRAG with a production-oriented newsroom ingestion, deduplication, sidecar metadata, and decoupled query layer without modifying LightRAG's core graph or retrieval algorithms.

## Components

- **Unified Normalization & Cleaning** (`lightrag/news/cleaner.py`):
  - Canonicalizes URLs (removes `utm_*`, `fbclid`, `gclid`, etc.), normalizes `published_at` to UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`), infers outlet names, and strips HTML/cookie/newsletter/paywall boilerplate.
  - Prepends `Source: <outlet> | Published: <iso-utc> | URL: <url>` and `Headline: <title>` directly to each document sent to LightRAG.
- **Pre-Insertion Deduplication** (`lightrag/news/dedup.py`):
  - Exact `doc_id`, `canonical_url`, and normalized `content_hash` checks against the sidecar store.
  - Time-window near-duplicate / wire-story checks (`dedup_window_hours=72`) using headline similarity, 3-gram shingle Jaccard similarity, and optional embedding cosine similarity.
- **Sidecar Metadata Store** (`lightrag/news/sidecar.py`):
  - SQLite (WAL mode) by default (`sqlite:///./rag_storage/news_sidecar.db`) or PostgreSQL (`postgresql://...` via `asyncpg`).
  - Stores `doc_id`, `published_at`, `source_name`, `category`, `url`, `canonical_url`, `lightrag_status`, and feed checkpoints (`ETag` / `Last-Modified`).
- **News Domain Entity Prompt** (`prompts/entity_type/news_entity_prompt.yml`):
  - Configures LightRAG's `ENTITY_TYPE_PROMPT_FILE=news_entity_prompt.yml` for `Person`, `Organization`, `Location`, `Event`, and `Date`.
- **Sources, Background Worker & Decoupled Query API**:
  - `lightrag/news/sources.py`: `RSSFeedSource` (12 default RSS/RDF feeds), `GNewsSource` (`washingtonpost.com`, `reuters.com`, `bloomberg.com`, `globaltimes.cn`), and `NewspaperExtractor` (`newspaper4k` + BeautifulSoup fallback).
  - `lightrag/news/worker.py`: Background polling worker with retries and checkpoints (`python -m lightrag.news.worker --once` or `--server-url http://localhost:9621`).
  - `lightrag/news/api.py`: Standalone FastAPI Query API (`POST /news/query`, `GET /news/articles`, `GET /news/sources`, `GET /news/health`) that translates date/source/category filters into `QueryParam(doc_ids=...)` and enriches citations.

## Running

Start the Query API:

```bash
python -m lightrag.news.api
```

Run the separate ingestion worker (pushing to the Query API or indexing in-process):

```bash
python -m lightrag.news.worker --server-url http://localhost:9621
```
