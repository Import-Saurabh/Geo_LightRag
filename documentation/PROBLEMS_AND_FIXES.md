# Problems, Bugs & Latency Issues — Complete Engineering Log

This document catalogs every bug, operational incident, latency bottleneck, and retrieval defect encountered while building, migrating, and hardening the **News Graph Intelligence Platform**, together with root causes and verified fixes.

---

## Summary Matrix

| Area | Key Problems Faced | Root Cause | Resolution |
|---|---|---|---|
| **LLM Provider & Quota** | Closed MiniMax account; `401`/`429` storms; 34s+ thinking stalls | Anthropic-only client hardcoded to MiniMax; no shared RPM pacer; `reasoning_content` unbounded | Built `UnifiedLLMClient` for NVIDIA NIM (`minimaxai/minimax-m3.1-flash`), global 38-RPM sliding-window `RateLimiter`, `reasoning_effort=none` for extraction |
| **Ingestion Pipeline** | 7+ min runs; pool deadlock risk; Kùzu sync drift; infinite failed retries | `newspaper.article.__module__` mismatch bypassed `httpx` pool; `EntityResolver` opened nested DB connections; sequential GNews + uncached redirects; batch-end persistence | Fixed `is_patched`, passed `conn` & batch-prefetched entities, deferred Kùzu sync post-commit with `_write_lock`, cached GNews redirects, added streaming per-article persistence + 1-min `graph.json` refresh |
| **Database & Runtime** | Windows WAL crash on restart; tracked runtime DB files; SQLite lock contention | `pgserver` cached failed instance in `_instances`; `data/*.db` tracked in Git | Migrated to PostgreSQL + advisory locks; cleared `PostgresServer._instances` on WAL recovery; untracked runtime DB artifacts |
| **Graph Chat Retrieval** | Missed `US`/`Russia`/`China`; returned `jared-kushner` for `Red Sea`; 32–54s responses | `len(w) > 2` dropped acronyms; 3-grams pushed out 1-grams in `[:15]`; unranked `ILIKE`; no event/claim FTS; 2-hop hub explosion; `'the of today'` research queries | Preserved acronyms + `canonicalize_slug`; ranked SQL matching (`100` exact → `75` FTS → `25` len≥5); added event/claim/article FTS; bounded 1-hop-first subgraphs + edge ranking; concise synthesis prompt |

---

## 1. LLM Provider Migration & Free-Tier Rate Limiting (`server/llm.py`, `server/ingestion/rate_limit.py`)

### 1.1 Closed MiniMax Account & Protocol Mismatch
- **Symptom**: All scheduled ingestion jobs failed with `All articles failed LLM extraction` (`401`/`403` authentication errors) after closing the MiniMax account.
- **Root Cause**: `LLMExtractor`, `AnswerSynthesizer`, and `pipeline.py` directly instantiated `anthropic.Anthropic` pointed at `https://api.minimax.io/anthropic`. Free-tier **NVIDIA NIM** (`https://integrate.api.nvidia.com/v1/chat/completions`) uses the **OpenAI Chat Completions** protocol (`Authorization: Bearer nvapi-...`) with SSE streaming chunks (`delta.content` and `delta.reasoning_content`).
- **Fix**: Built `UnifiedLLMClient` in `server/llm.py` exposing an Anthropic-compatible `.messages.create(...)` interface while translating requests/responses cleanly for OpenAI-compatible / NVIDIA NIM endpoints (both `stream=True` SSE and `stream=False`), preserving backward compatibility for Anthropic providers and existing unit test mocks.

### 1.2 Anthropic `cache_control` Causing Wasted `400` Round-Trips
- **Symptom**: Sending `cache_control: {"type": "ephemeral"}` blocks inside `system` messages to OpenAI-compatible endpoints caused `400 Bad Request` errors and doubled API calls on every request.
- **Fix**: `_build_openai_messages()` in `server/llm.py` automatically flattens text blocks and strips `cache_control` before calling NVIDIA NIM, while `extractor.py` and `synthesizer.py` restrict fallback retries strictly to `400` / `cache_control` errors.

### 1.3 Exceeding the 40 RPM Free-Tier Limit (`429 Too Many Requests`)
- **Symptom**: Concurrent extraction workers (`ThreadPoolExecutor`) and interactive Graph Chat requests burst simultaneously, triggering `429` rate-limit errors. Previously, a single transient `429` immediately paused all ingestion for 15–300 minutes.
- **Fix**:
  - Implemented a thread-safe, process-wide `RateLimiter` (`get_shared_rate_limiter()`) shared by `LLMExtractor`, `QueryResearcher`, and `AnswerSynthesizer`.
  - Enforces a **38 RPM** rolling 60-second cap (`LLM_RPM_LIMIT=38`) and smooth **1.55s** minimum inter-request spacing (`LLM_MIN_INTERVAL_SECONDS=1.55`) to eliminate bursts.
  - Interactive Graph Chat (`priority=0`) preempts background ingestion (`priority=1`).
  - Added exponential backoff with jitter (`LLM_MAX_RETRIES=4`), `Retry-After` header parsing, and global cooldown propagation (`notify_rate_limited`) across threads.
  - Shortened transient RPM exhaustion pauses (`LLM_TRANSIENT_PAUSE_MINUTES=2`) while reserving long pauses for hard quota/billing errors (`402`, `insufficient_quota`, MiniMax `2049`).

### 1.4 Unbounded `reasoning_content` Token Burn & Output Truncation
- **Symptom**: On NVIDIA NIM, `minimaxai/minimax-m3.1-flash` spent **34.34 seconds** generating **9,673 characters (~2,048 tokens)** of `reasoning_content` for a single 2-sentence article with `0` characters of JSON output (`content_chars=0`), and synthesis calls with `max_tokens=1536` risked truncating answers before the `explore_graph` block.
- **Fix**:
  - Verified live NIM support for `"reasoning_effort": "none"` (reduced `reasoning_len` from `9,673` to `0`!) and `"low"`.
  - Set `EXTRACTION_REASONING_EFFORT=none` (`LLM_MAX_TOKENS=16384`) for extraction and `SYNTHESIS_REASONING_EFFORT=none` (`LLM_SYNTHESIS_MAX_TOKENS=2048`) for fast briefings.

---

## 2. Ingestion Pipeline Bugs & Latency Bottlenecks

### 2.1 `newspaper.article.__module__` Check Bypassed HTTP Connection Pooling (Major Latency & Reliability Bug)
- **Symptom**: Production scraping was slow, ignored `Content-Type` HTML checks, and spawned an extra thread per article.
- **Root Cause**: `server/ingestion/sources.py` checked `is_patched = getattr(newspaper.article, "__module__", "") != "newspaper.api"`. In `newspaper4k` (`0.9.6`), `newspaper.article.__module__` is **`'newspaper'`**, not `'newspaper.api'`—so `is_patched` was **always `True` in production**, bypassing `_get_http_client()`'s connection pool and running unpooled `newspaper.article(url)` inside a nested `ThreadPoolExecutor(max_workers=1)`.
- **Fix**: Updated check to `not in ("newspaper", "newspaper.api")`, added `Content-Type` filtering (`text/html`, `application/xhtml`, `text/plain`), capped body size at `2 MB`, and raised `MAX_SCRAPE_WORKERS=20` so 20 articles scrape in 1 wave (~4s).

### 2.2 End-of-Job Persistence Delayed Graph Updates by 7+ Minutes
- **Symptom**: During initial runs (`MAX_PROCESS_PER_RUN=48`, `EXTRACTOR_BATCH_SIZE=6`), zero articles appeared in PostgreSQL or `graph.json` until all 48 articles finished (>6.5 minutes, causing the next 5-minute scheduled run to be skipped).
- **Fix**:
  - Switched to `EXTRACTOR_BATCH_SIZE=1` with `EXTRACTOR_MAX_CONCURRENCY=8` (raising NIM utilization from ~15 RPM to ~30+ RPM while remaining under the 38 RPM pacer) and tightened `EXTRACTION_SYSTEM_PROMPT` (`2-5` substantive claims per article).
  - Added streaming per-article persistence (`on_chunk_complete`) in `LLMExtractor.extract` and `IngestionPipeline._run_locked` so each article commits to PostgreSQL immediately (**first article saved within ~15–32s**), updating `ingestion_jobs` progress live.
  - Added `GraphWriter.export_graph_snapshot_if_due(min_interval_seconds=60)` so `graph.json` updates on the first article, refreshes every **1 minute** during active ingestion, and flushes cleanly on completion.
  - Configured `server` INFO console logging in `server/app.py` so `[Pipeline]`, `[LLMExtractor]`, and `[LLMClient]` logs appear in stdout.

### 2.3 Connection Pool Deadlock Risk & N+1 Queries in `EntityResolver` / `GraphWriter`
- **Symptom**: Resolving entities during persistence executed 200–400 extra DB queries and risked exhausting `db_pool_max_size=10`.
- **Root Cause**: `GraphWriter.persist_extraction` opened a transaction (`with get_db() as conn:`) and called `EntityResolver.resolve_entity_id(...)` without passing `conn`. `resolve_entity_id` then called `GraphStore.get_entity()` and `GraphStore.search_entities()`, acquiring a **second** pool connection while Connection #1 was held open (unable to see uncommitted transaction rows and risking pool deadlock under concurrent writes).
- **Fix**: Propagated `conn` through `EntityResolver.resolve_entity_id`, `GraphStore.search_entities`, and `GraphStore.search_entities_batch`, and added batch candidate label prefetching (`search_entities_batch`) inside `persist_extraction`.

### 2.4 Kùzu Write-Transaction Races & Phantom Nodes on Postgres Rollback
- **Symptom**: Concurrent writes from `IngestionPipeline` and `QueryResearcher` risked Kùzu write-transaction errors, and a PostgreSQL rollback inside `persist_extraction` left already-written entities/edges inside Kùzu.
- **Fix**: Added `sync_kuzu=False` inside the PostgreSQL transaction in `GraphWriter.persist_extraction`, synchronized Kùzu only **after** PostgreSQL commits, and guarded Kùzu batch writes with `_write_lock` in `server/kuzu_store.py`.

### 2.5 Sequential RSS + GNews Discovery & Uncached Google News Redirects
- **Symptom**: `discover_articles` took **~16s** (`2.36s` RSS + `13.30s` GNews), re-decoding up to 40 `news.google.com` links (`GET` + `POST batchexecute`) every 5 minutes, and earlier `urllib` redirect logic left 147 unresolved `news.google.com` URLs.
- **Fix**: Added protobuf base64 + `batchexecute` decoding, ran `discover_gnews_articles` **concurrently with** the 12 RSS feeds, and added a thread-safe bounded `_gnews_url_cache` (up to `2,000` entries) to skip redundant redirect HTTP calls on repeat cycles.

### 2.6 Infinite Retry Loop on Permanently Failed Articles
- **Symptom**: Articles that failed extraction (paywalls, empty stubs, malformed pages) stayed `extraction_status='failed'` and were re-selected on every 5-minute run forever.
- **Fix**: Tracked `metadata["extraction_attempts"]` on failures, prioritized `'pending'` ahead of `'failed'` in `GraphStore.get_pending_articles_fair()`, and stopped automatic retries once `extraction_attempts >= 3` (also excluded in `get_extracted_urls()`).

### 2.7 Idle `graph.json` Re-Writes & Silent Non-Blocking Thread Timeouts
- **Fixes**:
  - `IngestionPipeline` now skips redundant `export_graph_snapshot()` on idle runs with zero pending candidates unless `graph.json` is missing or dirty.
  - Replaced `with ThreadPoolExecutor(...)` (which called `shutdown(wait=True)` and hung on stalled sockets) with `pool.shutdown(wait=False, cancel_futures=True)` and wave-scaled `batch_deadline` in `scrape_articles_parallel`.

---

## 3. Database, Storage & Runtime Issues

### 3.1 Windows `pgserver` WAL Recovery Crash (`AssertionError: _postmaster_info is not None`)
- **Symptom**: After an abrupt process kill on Windows, `pg_ctl -l log` hit a `sharing violation` on `data/pgdata/log`. Even after `database.py` ran `pg_ctl start` + `pg_ctl stop` WAL recovery, the subsequent `pgserver.get_server(target_dir)` call crashed with `AssertionError: assert self._postmaster_info is not None`.
- **Root Cause**: `pgserver.PostgresServer.__init__` registers `self` in `PostgresServer._instances[self.pgdata]` *before* `ensure_postgres_running()` succeeds, so a failed startup leaves a broken singleton in the cache.
- **Fix**: Pop `Path(target_dir)` and `Path(target_dir).resolve()` from `PostgresServer._instances` after running `pg_ctl` recovery so `pgserver.get_server()` reinitializes cleanly.

### 3.2 SQLite Concurrency, Stale Jobs & Tracked DB Files
- **Symptoms**: Under concurrent scheduler + chat writes, SQLite suffered lock contention; crashes left 4 jobs permanently stuck in `status='running'`; `data/driftforge.db` and `data/kuzu_store` were tracked in Git despite `.gitignore`.
- **Fixes**:
  - Migrated primary persistence to **PostgreSQL** (connection pooling via `psycopg_pool`, GIN `search_vector` full-text indexes, `pg_try_advisory_lock` cross-process ingestion lock, and embedded `pgserver` fallback for zero-config local dev).
  - Transitioned stale `running` jobs to `interrupted` on startup (`init_db`).
  - Untracked legacy `data/driftforge.db` and `data/kuzu_store`.

---

## 4. Graph Chat Retrieval, Synthesis & Frontend Bugs

### 4.1 Broken Entity Extraction in `GraphRetriever.identify_entities_in_text()`
- **Symptoms**:
  - `"What is happening between US and Iran?"` completely missed `united-states`.
  - `"What are the latest diplomatic and economic developments involving Russia and China?"` returned **`0` entities** (`[]`), triggering 40s+ unnecessary live web research.
  - `"Red Sea shipping crisis"` returned `['africa-cdc', 'asean', ..., 'jared-kushner']`.
- **Root Causes**:
  1. `len(w) > 2` stripped 2-letter acronyms (`US`, `UK`, `UN`, `EU`) and never used `canonicalize_slug()`.
  2. Generating 3-grams and 2-grams before 1-grams and slicing `deduped[:15]` truncated all single entity names (`Russia`, `China`) out of the search list.
  3. `GraphStore.search_entities_batch()` sorted alphabetically by `e.id` (`ORDER BY e.id`) and matched substrings via `ILIKE '%red%'` (`jaRED-kushner`) and `ILIKE '%sea%'` (`aSEAn`).
- **Fixes**:
  - Preserved short geopolitical acronyms, applied `canonicalize_slug` first, placed single keywords ahead of contiguous non-stop-word n-grams, and widened the window to `[:25]`.
  - Rewrote `search_entities_batch()` to rank strictly by match quality (`100` exact ID/canonical name → `90` exact alias → `75` GIN FTS → `55` prefix/word boundary → `25` substring fallback only for phrases `>= 5` chars).

### 4.2 Missing Event / Claim / Article Search & `articles.search_vector` Error
- **Symptom**: Topical queries (e.g., `"semiconductor tariffs"`) missed graph evidence when no entity name matched literally, falling back to unrelated `get_top_entities(10)` hubs. (An intermediate FTS query also hit `column a.search_vector does not exist` on `articles`, which stores `headline` and `summary` without a generated `search_vector` column.)
- **Fix**: Added `GraphStore.search_graph_evidence_by_text()` querying `events.search_vector`, `claims.claim_text`, and `to_tsvector('english', COALESCE(a.headline, '') || ' ' || COALESCE(a.summary, ''))` on `articles`, merging results into `QueryEngine.answer_question()`.

### 4.3 Subgraph 2-Hop Hub Explosion & Unranked Triples
- **Symptom**: Querying major actors (`united-states`, `iran`) expanded 1–2 hops into 374–600+ links; `synthesizer.py` arbitrarily sliced `links[:25]` without prioritization, dropping direct `US <-> Iran` relationships.
- **Fix**: Bounded Kùzu & PostgreSQL traversals (`max_nodes=80`, 1-hop-first expansion, `max_hops=1` when `>= 3` seeds) and ranked links in both `GraphRetriever.get_multi_hop_context()` and `format_compact_triples()` by overlap with query seed entities.

### 4.4 `QueryResearcher` Junk Queries (`'the of today'`), Raw HTML, & High Latency
- **Symptoms**: `"What is the news of today?"` produced Google News RSS searches for `'the of today'` and `'what news'`, passed raw `<a href=...>` RSS HTML to the LLM, extracted up to 3 unscraped articles at background `priority=1`, and blocked on `graph.json` export.
- **Fixes**: Used `GraphRetriever.extract_topic_keywords()` (suppressing automatic live research on generic queries when local graph evidence exists), stripped HTML tags in `researcher.py` and `synthesizer.py`, scraped up to `2` unseen articles with a `2.5s` timeout, ran extraction at interactive `priority=0`, and marked `graph.json` dirty without blocking the HTTP response.

### 4.5 Verbose Synthesis Latency & `chat.html` UI Bugs
- **Symptoms**: `AnswerSynthesizer` generated 4,588–7,710 character responses taking **32.5–53.8s** on NIM; pressing `Enter` twice in `chat.html` fired duplicate concurrent `/api/query` calls; requests had no timeout; failed queries previously left orphaned user messages in conversation history.
- **Fixes**:
  - Updated `SYNTHESIS_SYSTEM_PROMPT` to target focused 250–450 word briefings (`SYNTHESIS_REASONING_EFFORT=none`, `LLM_SYNTHESIS_MAX_TOKENS=2048`, `LLM_TEMPERATURE=0.6`), bringing live `/api/query` latency down to **13.7–19.1s** (and instant cache hits via PostgreSQL `query_cache`).
  - Added atomic `save_turn_messages` (preventing orphaned user messages on HTTP `500`), `DOMPurify` + `sanitizeUrl` XSS hardening, `isSending` double-submit guard, 90s `AbortController` timeout, and response source mode indicators in `chat.html`.

---

## 5. Security & Test Suite Hardening

- **Admin Auth**: Replaced query-string `?api_key=` authentication and `!=` comparisons with header-only (`X-API-Key` / `Authorization: Bearer`) `hmac.compare_digest` verification (`server/routes/ingestion.py`).
- **CORS**: Guarded wildcard `allow_origins=["*"]` so `allow_credentials` is never enabled alongside `*`.
- **Test Isolation & Coverage**: Migrated tests to isolated temporary `pgserver` instances (`tests/conftest.py`), eliminated live network calls in unit tests, and expanded coverage from 20 tests to **76 passing tests** across API, database, Kùzu, extractor, scraper, resolver/writer, rate-limiter/NVIDIA NIM client, and Graph Chat retrieval.
