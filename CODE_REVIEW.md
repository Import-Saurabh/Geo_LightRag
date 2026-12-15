# News Graph — Production-Grade End-to-End Code Review

**Scope:** Complete end-to-end audit of the News Graph Intelligence Platform (`server/`, `tests/`, `index.html`, `chat.html`, `pipeline.py`, Docker/env config, and live `data/driftforge.db` state), aided by `graphify` dependency/community analysis (`graphify update .` -> 518 nodes, 1,092 edges, 39 communities, 0 import cycles; `GraphStore` is the central 60-edge bridge with low module cohesion `0.056`).

> **Note on Concurrent Remediation:** As part of the current engineering pass, MiniMax 5-hour quota pause controls, PostgreSQL persistence, and batched transactional writes are being implemented separately; this review documents the verified pre-remediation state of the codebase and explicitly tracks which of the 13 previously reported bugs remain unsolved or partially solved.

---

## 1. Executive Summary & Production Readiness Verdict

**Verdict: NOT production-ready without addressing critical reliability, data-integrity, and throughput defects.**

Empirical inspection of the committed `data/driftforge.db` confirms that several structural bugs are actively corrupting graph quality in live runs:
- **738 of 1,086 articles (68%)** are stuck in `extraction_status = 'pending'`.
- **0 rows in `entity_event_links`** despite **885 rows in `events`** (the writer completely ignores extracted event `participants`).
- **389 dangling `source_id`s and 665 dangling `target_id`s** out of **3,765 relationships** (mostly references to `events` or un-extracted entities without foreign keys), which silently disappear from `/api/graph` while causing `KuzuGraphEngine` to materialize phantom `concept` nodes.
- **147 unresolved `news.google.com` URLs** stored in `articles` because `urllib.request.urlopen` does not decode modern Google News JS/HTML redirect pages and `search_topic_articles` skips URL resolution altogether.
- **4 ingestion jobs permanently stuck in `status = 'running'`** due to missing stale-job recovery on startup.

---

## 2. Verification of the 13 Reported Issues

| # | Reported Issue | Status | Verified Findings & Gaps |
|---|---|---|---|
| **1** | Failed LLM calls lose articles; job says `"completed"`; status stays `"pending"` | **PARTIALLY SOLVED** | `extractor.py:191,209-240`, `writer.py:37-38`, and `pipeline.py:57,107-115` now mark failed articles as `failed`, retry non-`extracted` URLs, and mark jobs `partial_success`/`failed`. **Remaining gaps:** (a) `writer.persist_extraction` commits each table/row individually rather than in one transaction—if entity/relationship persistence fails mid-run, articles are already committed as `extracted` and lost; (b) `QueryResearcher.perform_research` (`researcher.py:114`) checks `article_exists_by_url` instead of `article_extracted_by_url`, so failed research articles are never retried; (c) `data/driftforge.db` still contains 738 `pending` articles. |
| **2** | GNews outlets skipped (Google redirects + 10-article cap fills with RSS first) | **PARTIALLY SOLVED** | `sources.py:424-438` interleaves RSS and GNews 1:1, and `_resolve_gnews_url` (`sources.py:205-222`) was added. **Remaining gaps:** (a) Modern `news.google.com/rss/articles/CBMi...` links return HTTP 200 HTML/JS pages rather than HTTP 302 redirects, so `urllib.request.urlopen` returns the original `news.google.com` URL (`147` unresolved URLs confirmed in `data/driftforge.db`); (b) `search_topic_articles` (`sources.py:442-492`) never calls `_resolve_gnews_url`; (c) `_fetch_domain` resolves GNews URLs sequentially (up to `10 * 5s = 50s` per domain). |
| **3** | ~63s run vs 60s schedule; README claims ~5s | **PARTIALLY SOLVED** | `config.py:113` raised default `INGESTION_SCHEDULE_MINUTES` to `5` and `README.md:53-57` updated wording to 5-minute cadence and `<4s` feed discovery. **Remaining gaps:** (a) `scheduler.py:55` still falls back to `or 2` minutes; (b) `scrape_articles_parallel` (`sources.py:194`) sets `as_completed(..., timeout=timeout + 2.0)` = **5.5s total** for all 50 articles across 10 workers (5 waves), silently dropping results from waves 2–5; (c) actual 50-article runs (discovery + scraping + 10 LLM batches at concurrency 2 + 1,500+ sequential DB writes) still take ~60–150s+. |
| **4** | Only 10 of ~330 new articles processed per run; rest drop off feeds | **PARTIALLY SOLVED** | `config.py:106` / `pipeline.py:75` raised `max_process_per_run` from `10` to `50`. **Remaining gaps:** Excess articles beyond `50` are discarded in memory before DB insertion instead of being queued as `pending`, so stories that age off fast RSS feeds before the next cycle are still lost. Worse, `discover_articles` collects RSS feeds in `as_completed` order (`sources.py:402`), letting fast feeds fill the front of the queue and starve slower feeds. |
| **5** | `/api/entities/search` always returns 404 (shadowed by `/entities/{entity_id}`) | **SOLVED** | `server/routes/graph.py:35` registers `/entities/search` before `/entities/{entity_id}` (`:41`), verified by `tests/test_api.py:88-93`. *(Minor note: FTS5 throws syntax errors on hyphens/special chars like `"Al-Jazeera"` and falls back to unindexed `LIKE '%...%'`.)* |
| **6** | `/api/query` returns HTTP 200 with error text on failure | **SOLVED** | `server/query/synthesizer.py:227` raises `RuntimeError`, and `server/routes/query.py:29` returns HTTP 500, verified by `tests/test_api.py:96-107`. *(Side effect: `engine.py:43` saves the user message before synthesis, leaving orphaned user messages on 500.)* |
| **7** | Non-number `article_index` throws away whole batch | **SOLVED** | `server/ingestion/extractor.py:160-175` uses `_safe_int`, verified by `tests/test_scraper.py:288-308`. *(Edge case: out-of-range indices like `0` or `99` silently mislink or drop claims in `writer.py:140`, and non-dict items inside LLM arrays still raise `AttributeError`.)* |
| **8** | Scrape timeout is ignored (`sources.py:183`) | **NOT SOLVED (Broken Fix)** | `scrape_article_body` (`sources.py:152-154`) wraps `newspaper.article` inside `with ThreadPoolExecutor(max_workers=1) as pool: future.result(timeout=timeout + 1.0)`. In Python, exiting a `with ThreadPoolExecutor` block calls `shutdown(wait=True)`, which **blocks indefinitely** until the hung socket thread exits. The exact same `with ThreadPoolExecutor` blocking-on-exit bug exists in `scrape_articles_parallel` (`sources.py:191-201`). |
| **9** | Committed DB files (WAL gitignored, rewritten every minute, chat history) | **NOT SOLVED (Still Tracked)** | `.gitignore:12-18` ignores `data/*.db` and `data/kuzu_store/`, **but** `git ls-files data/` confirms `data/driftforge.db` and `data/kuzu_store` are **still tracked in Git** (`.gitignore` has no effect on already-tracked files until `git rm --cached`). |
| **10** | `.env.example` out of date | **SOLVED** | `.env.example` includes `MAX_ARTICLES_PER_FEED=30`, `INGESTION_SCHEDULE_MINUTES=5`, `MAX_PROCESS_PER_RUN=50`, `GNEWS_MAX_PER_DOMAIN=10`, timeouts, batching, and Kùzu vars. *(Note: legacy `pipeline.py:60` still hardcodes `4`, and `extractor.py:204` has a fallback default of `3` vs `config.py`'s `2`.)* |
| **11** | GNews dates not ISO format (`sources.py:229`) | **SOLVED** | `_parse_gnews_date` (`sources.py:225-260`) normalizes RFC 822 and free-form dates to UTC ISO 8601, covered by `tests/test_scraper.py:127-141`. |
| **12** | Test gaps (no `newspaper4k` check, no GNews/batch merge tests, real network calls) | **PARTIALLY SOLVED** | `test_newspaper_installed_and_scrapes_text`, mocked GNews tests, and `test_batch_extraction_and_merging` exist. **Remaining gaps:** `tests/test_scraper.py:42` (`test_scrape_article_body_with_fallback`) and `:49-76` (`test_scrape_articles_parallel`) **still trigger real DNS/network calls** (`invalid-non-existent-domain-12345.com`, `invalid-site-1.org`), accounting for most of the ~20s pytest runtime. Moreover, `IngestionPipeline.run`, `GraphWriter.persist_extraction`, `EntityResolver.resolve_entity_id`, `QueryEngine`, and `scheduler` have zero unit/integration test coverage. |
| **13** | Thinking block first breaks extraction (e.g. MiniMax-M3.1-Flash) | **PARTIALLY SOLVED** | `extractor.py:135-143` and `synthesizer.py:203-224` scan `response.content` for `block.type == "text"`. **Remaining gaps:** (a) legacy `pipeline.py:148` still reads `response.content[0].text`; (b) models that emit `<think>...</think>` inside a `text` block can break `re.search(r"(\{.*\})", raw_text, re.DOTALL)` (`extractor.py:148`) if the thinking text contains `{...}`. |

---

## 3. End-to-End Pipeline Review (Stage by Stage)

### Stage 1: Scheduling, Triggers & Concurrency (`server/scheduler.py`, `server/routes/ingestion.py`)
1. **Cross-endpoint race condition (`POST /api/ingest` vs scheduler):**
   - `scheduler.py:21` acquires `_job_lock`, whereas `trigger_ingestion` (`routes/ingestion.py:29-35`) constructs and runs `IngestionPipeline()` directly without checking `_job_lock`. A manual API trigger can run concurrently with the scheduled job, double-scraping feeds, double-calling MiniMax on the same unseen URLs, and racing on entity/relationship writes.
2. **Process-local locking only:**
   - `_job_lock = threading.Lock()` only guards a single Python process. Multi-worker deployments (`uvicorn --workers > 1`) or multiple replicas will run overlapping ingestion jobs. Production requires a database advisory lock (`pg_try_advisory_lock`) or lease table.
3. **Synchronous HTTP blocking on `POST /api/ingest`:**
   - `trigger_ingestion` runs the entire 60–150s pipeline synchronously inside the FastAPI request handler, risking gateway/proxy timeouts (504) and blocking worker threads. It should enqueue or spawn a background job and return `202 Accepted` with `job_id`.
4. **No stale-job cleanup on startup:**
   - `data/driftforge.db` contains 4 jobs stuck in `status = 'running'` from prior crashes/restarts. Startup should transition stale `running` jobs to `interrupted` / `failed`.
5. **Security issues on `/api/ingest`:**
   - `ADMIN_API_KEY` defaults to hardcoded `"newsgraph-admin-secret"` (`config.py:53`), uses non-constant-time `!=` (`routes/ingestion.py:23`), and accepts `?api_key=` in URL query parameters (`routes/ingestion.py:19`), leaking credentials into reverse-proxy logs and browser history.

### Stage 2: Source Discovery & Scraping (`server/ingestion/sources.py`, `server/ingestion/pipeline.py`)
1. **Broken thread timeout (`scrape_article_body` & `scrape_articles_parallel`):**
   - `with ThreadPoolExecutor(...)` calls `shutdown(wait=True)` on exit. Even after `future.result(timeout=...)` or `as_completed(..., timeout=...)` times out, the executor blocks until every hung socket finishes. Additionally, creating a nested `ThreadPoolExecutor(max_workers=1)` inside every worker thread wastes OS threads.
   - Furthermore, `scrape_articles_parallel` (`sources.py:194`) passes `timeout=timeout + 2.0` (5.5s) to `as_completed` over *all* 50 articles across 10 workers—so after 5.5s, waves 2–5 are silently abandoned without collecting `fut.result()`.
   - **Production fix:** Fetch HTML directly via a shared `httpx.Client` (with explicit `connect`/`read` timeouts, connection pooling, and redirect following) and pass `input_html` to `newspaper.Article.download(input_html=html)` / `parse()`. Zero nested executors, true socket timeouts, and 5–10x lower connection overhead.
2. **Broken Google News URL resolution:**
   - Modern Google News links (`news.google.com/rss/articles/...`) serve a JS/protobuf-backed HTML page (HTTP 200), not an HTTP 302. `urllib.request.urlopen` leaves the URL pointing at `news.google.com` (confirmed by 147 unresolved `news.google.com` URLs in `data/driftforge.db`), causing `newspaper4k` to scrape an empty Google shell.
   - `search_topic_articles` (`sources.py:442-492`) does not resolve redirects or scrape full bodies at all.
3. **Feed starvation & dropped discovery queue:**
   - `discover_articles` collects RSS results via `as_completed` (`sources.py:402`), biasing the list toward whichever feeds respond fastest. Combined with `new_articles[:max_process]` (`pipeline.py:78`) discarding everything past item 50 without persisting `pending` rows, slower feeds are systematically starved and overflow articles are lost when they rotate off RSS feeds.
   - **Production fix:** Persist all newly discovered URLs as `pending` in the database (with `published_at`), then select up to `max_process_per_run` round-robin across feeds (or newest-first with per-feed fairness) for scraping + extraction.
4. **Content-hash deduplication is computed and never used:**
   - `sources.py:184,304,360` computes `content_hash = compute_sha256(f"{title}\n{body}")`, but neither `pipeline.py` nor `database.py` ever checks `content_hash`! Syndicated wire stories (e.g., Reuters/AP republished across BBC, Guardian, DW, TOI) trigger full duplicate LLM extraction.
5. **URL normalization gaps (`normalize_url`, `sources.py:16-43`):**
   - Does not strip trailing slashes (`/story/` vs `/story`), `www.` vs apex inconsistencies, or additional tracking params (`mc_cid`, `mc_eid`, `igshid`, `smid`, `s`, `outputType=amp`), and reconstructs query strings manually instead of `urllib.parse.parse_qsl`/`urlencode`.

### Stage 3: LLM Extraction & Chunk Merging (`server/ingestion/extractor.py`)
1. **No 5-hour quota / rate-limit circuit breaker (addressed in Task 1):**
   - Previously, hitting MiniMax's 5-hour rolling window only logged an error after 1 retry (`sleep(2.0)`), allowed all remaining chunks in `ThreadPoolExecutor` to keep hitting the failing endpoint, and repeated every 5 minutes on the scheduler.
2. **Lossy chunk merging (`extractor.py:246-256`):**
   - When `extract()` merges results from multiple 5-article chunks, `if eid and eid not in seen_entity_ids:` keeps only the *first* chunk's entity dict and discards `aliases`, richer `description`, and metadata discovered for the same `eid` in later chunks.
3. **Fragile JSON parsing (`extractor.py:144-152`):**
   - `brace_match = re.search(r"(\{.*\})", raw_text, re.DOTALL)` is greedy from the first `{` to the last `}`. Inline `<think>...</think>` reasoning blocks, stray braces in prose, or truncated JSON at `max_tokens=8192` cause `json.loads` to fail and drop all 5 articles in the chunk.
   - No validation of response shape (e.g., `data` being a `list` instead of `dict`, or `entities`/`events`/`relationships`/`claims` containing non-dict items or missing required keys).
4. **No fallback from batch failure to smaller chunks:**
   - If 1 malformed/huge article in a 5-article batch triggers truncation (`max_tokens`) or malformed output, all 5 articles fail together. A dead-letter / retry-individually fallback (or bounding per-article output size) prevents one bad article from poisoning 4 good ones.
5. **Unbounded client instantiation:**
   - `LLMExtractor.__init__` creates a new `Anthropic()` HTTP client every ingestion run and every `QueryResearcher` request instead of sharing a singleton/pooled client.

### Stage 4: Entity Resolution & Deduplication (`server/ingestion/resolver.py`)
1. **N+1 database queries during resolution:**
   - For every extracted entity, `EntityResolver.resolve_entity_id` calls `GraphStore.get_entity(normalized_id)` and then `GraphStore.search_entities(raw_label, limit=5)`, and then `GraphWriter.persist_extraction` (`writer.py:52`) calls `GraphStore.get_entity(resolved_id)` **a second time**. For 50 articles (~150–250 raw entities), this generates 450–750 redundant DB round-trips per run.
2. **Weak matching (`RapidFuzz` installed but unused):**
   - After FTS query, `resolver.py:39-44` only checks exact `lower()` equality on `canonical_name` and `aliases`. Variations like `"US"` / `"U.S."` / `"USA"` / `"United States of America"`, `"President Trump"` / `"Donald Trump"`, or minor punctuation/transliteration differences split into separate graph nodes.
   - No deterministic geopolitical alias table for canonicalizing common abbreviations (`US`/`USA`, `UK`, `UN`, `EU`, `UAE`, `NATO`, etc.).
3. **No entity-type guard during alias collision:**
   - Matching only by name can merge distinct entity types (e.g., `"Georgia"` the `country` vs `"Georgia"` the `location`/US state, or `"Washington"` person vs government vs location).
4. **No intra-batch deduplication & no event deduplication:**
   - Two entities in the same batch whose labels normalize to the same target aren't merged in memory before DB writes, skewing `entities_created` vs `entities_updated`.
   - `events` have **zero** deduplication (`writer.py:84-105` trusts LLM-generated `ev_raw.get("id")` verbatim), so 5 newsrooms reporting the same airstrike generate 5 disconnected event nodes.

### Stage 5: Graph Persistence, Relations & Batching (`server/ingestion/writer.py`, `server/database.py`, `server/kuzu_store.py`)
1. **No transaction boundary in `GraphWriter.persist_extraction`:**
   - Every `upsert_article`, `upsert_entity`, `upsert_event`, `upsert_relationship`, and `INSERT INTO claims` acquires a connection and commits independently. A crash or constraint failure midway leaves partial entities/articles committed in inconsistent states.
2. **Complete absence of batching:**
   - Every node, edge, article, and claim executes individual single-row SQL statements and individual Kùzu `MERGE` Cypher calls (~1,500+ SQL queries + ~500+ Kùzu queries per 50-article run).
   - **Required production pattern:**
     - **Batch prefetch:** Load existing `entities` (by candidate IDs/aliases) and `articles` (by URL/content_hash) in 1–2 set-based queries (`WHERE id = ANY(%s)`).
     - **Single-transaction batch upserts:** Bulk upsert `articles`, `entities`, `events`, `entity_event_links`, `relationships`, and `claims` using `executemany` / `UNNEST` / multi-row `INSERT ... ON CONFLICT DO UPDATE` inside one atomic DB transaction.
     - **Batched Kùzu sync:** Use Kùzu `UNWIND $rows AS row MERGE ...` per batch rather than per-node/per-edge round-trips.
3. **`entity_event_links` never populated:**
   - `EXTRACTION_SYSTEM_PROMPT` (`extractor.py:60`) requests `"participants": ["entity-id-1", ...]`, `SCHEMA_SQL` defines `entity_event_links`, and `GraphRetriever.get_events_for_entities` (`retriever.py:64`) joins `entity_event_links`—but `writer.py:84-105` never reads `participants` or writes to `entity_event_links` (`0` rows in `data/driftforge.db` vs `885` events).
4. **Dangling relationships & DB-to-Kùzu state divergence:**
   - `relationships` has no foreign keys on `source_id`/`target_id`. LLM-emitted edges referencing `events` or un-extracted entity IDs are written to `relationships` (`389` dangling sources, `665` dangling targets in `data/driftforge.db`), ignored by `/api/graph`, and **turned into phantom `concept` Entity nodes** by `KuzuGraphEngine.upsert_relationship` (`kuzu_store.py:120-127`).
   - Also `rel_id = f"{s_resolved}_{r_type}_{t_resolved}"` overwrites `source_article_id` on conflict instead of recording corroborating article count / evidence array, losing multi-source provenance.
5. **Duplicate `claims` & missing `event_id`:**
   - `writer.py:146-178` generates a random `uuid4()` per claim with no uniqueness key, duplicating claims on retries or `force=True` runs, never populates `event_id`, and drops existing DB entity links via `id_remap.get(..., None)` when an entity wasn't re-emitted in the current batch.
6. **Hot-path `graph.json` export (`writer.py:187-196`):**
   - Runs synchronously at the end of *every* ingestion and *every* `QueryResearcher` chat call, loads the **entire** `entities` and `relationships` tables into Python (`SELECT * FROM entities`, `SELECT * FROM relationships`) just to slice top 500 nodes, and writes directly to `graph.json` without atomic rename (risking truncated JSON reads by `/graph.json`).
7. **Kùzu scaling & sync hazards (`server/kuzu_store.py`):**
   - `sync_from_sqlite` (`kuzu_store.py:241`) exits permanently whenever `COUNT(e) > 0`, so any missed/failed Kùzu write or DB restore leaves Kùzu permanently stale.
   - Embedded Kùzu acquires an exclusive directory lock, making horizontal scaling or `uvicorn --workers > 1` impossible.

### Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`)
1. **Chat XSS vulnerability (`chat.html:684,693-700`):**
   - `bubble.innerHTML = marked.parse(markdownText || '')` renders unescaped HTML from LLM output without DOMPurify sanitization, and `c.publisher` / `c.headline` / `c.url` are interpolated directly into `innerHTML`.
2. **Retriever query amplification & broken event lookup (`server/query/retriever.py`):**
   - `identify_entities_in_text` fires up to 15 sequential `search_entities` calls per question.
   - `get_events_for_entities` (`retriever.py:66`) checks `OR ev.summary LIKE ?` using **only `entity_ids[0]`**, ignoring entities `2..N`.
3. **Orphaned messages & stale client (`server/query/engine.py`, `researcher.py`):**
   - `engine.py:43` commits the user message before synthesis, leaving orphaned user messages if synthesis raises 500.
   - `QueryResearcher.perform_research` creates fresh `RSSConnector`/`LLMExtractor` per request, triggers general RSS fallback synchronously inside the HTTP chat request if topic search returns 0, and extracts from RSS summaries without full-text scraping.
   - `synthesizer.py:189-227` silently retries without `cache_control` on *any* exception (including 429/timeout/auth errors), doubling failure latency and API calls! It should only fall back on `400 Bad Request` / unsupported `cache_control` errors.
4. **Frontend `index.html`:**
   - Loads `graph.json` (static file) instead of `/api/graph`, displays `"SQLite (WAL)"` in About modal (`index.html:894`), and relies on unpinned `esm.sh` CDN imports.

### Stage 7: Legacy Drift, Packaging & Test Suite
1. **Legacy `pipeline.py` drift:** Root `pipeline.py` still contains outdated model assumptions (`response.content[0].text`), `MAX_ARTICLES_PER_FEED = 4`, and hardcoded AWS S3/SNS identifiers.
2. **Test suite gaps (`tests/`):**
   - `tests/test_scraper.py:42,49-76` still execute real DNS lookups on `invalid-non-existent-domain-12345.com` / `invalid-site-1.org`.
   - Zero automated tests cover `IngestionPipeline.run()`, `GraphWriter.persist_extraction()`, `EntityResolver.resolve_entity_id()`, `QueryEngine`, `QueryResearcher`, or `scheduler`.

---

## 4. Prioritized Remediation Roadmap

| Priority | Action | Impact |
|---|---|---|
| **P0** | Pause ingestion automatically on MiniMax 5-hour / quota limits with persistent cooldown state | Eliminates wasted retries & API lockouts |
| **P0** | Untrack `data/driftforge.db` and `data/kuzu_store` (`git rm --cached`) | Stops repo bloat & chat/runtime state leaks |
| **P0** | Migrate persistence from SQLite to PostgreSQL (`psycopg_pool`, `JSONB`, `tsvector` GIN, `pg_advisory_lock`) | Multi-worker safety, concurrency, production durability |
| **P0** | Make `GraphWriter.persist_extraction` atomic (single transaction) + batch prefetch/upserts + populate `entity_event_links` + filter/validate relationship endpoints | Eliminates data loss, 10x+ faster writes, fixes broken event/graph links |
| **P1** | Replace `ThreadPoolExecutor` + `newspaper.article` download with shared `httpx.Client` timeouts + proper Google News URL decoder | Fixes hung scrape timeouts & 147 unresolved GNews URLs |
| **P1** | Queue excess discovered articles as `pending`, round-robin across feeds, and deduplicate by `content_hash` | Eliminates feed starvation & duplicate wire extraction |
| **P1** | Sanitize `marked.parse` + citations in `chat.html` (DOMPurify / `textContent`), fix `synthesizer.py` fallback to only retry on 400 | Closes stored/reflected XSS & stops double-calling on 429/5xx |
| **P2** | Enhance `EntityResolver` with canonical alias map + `RapidFuzz` + type-checking + event deduplication | Prevents graph fragmentation (`usa` vs `united-states`) |
| **P2** | Mock all network calls in `tests/test_scraper.py` & add pipeline/writer/resolver/query tests | Fast (<3s), deterministic CI |

---

## 5. Remediation Status (Post-Fix Pass)

All P0, P1, and P2 items identified above have now been remediated and verified in `.venv`:
- **Locking, Auth & CORS:** Added PostgreSQL session advisory locking (`pg_try_advisory_lock`) + in-process lock (`GraphStore.ingestion_lock`) shared across `scheduler.py`, `IngestionPipeline.run()`, and `POST /api/ingest` (`409 Conflict` on overlap); removed query-string `?api_key=` auth; fixed CORS `allow_credentials` with wildcard origin.
- **Scraping & GNews:** Replaced blocking `ThreadPoolExecutor` wrappers with pooled `httpx.Client` timeouts + `shutdown(wait=False, cancel_futures=True)` fallback, fixed multi-wave `batch_deadline` in `scrape_articles_parallel`, added offline protobuf + `batchexecute` decoding in `_resolve_gnews_url`, and expanded `normalize_url` + `strip_boilerplate`.
- **Pending Queue & Cost Optimization:** Persisted all unseen articles as `pending` (`insert_pending_articles_batch`) with fair round-robin draining (`get_pending_articles_fair`), added `feed_cache` (`ETag`/`If-Modified-Since` `304`), added `content_hash` + `RapidFuzz` wire-syndication deduplication + low-content stub skipping, added `EXTRACTION_MODEL` / `SYNTHESIS_MODEL` routing, enabled `ephemeral` prompt caching on `LLMExtractor` with 400-only fallback (and fixed `AnswerSynthesizer` to only fall back on 400), omitted URLs from extraction prompts, added per-article bisection recovery on batch failure, and added PostgreSQL `query_cache` invalidated by graph mutations.
- **Entity/Event Resolution & Edge Integrity:** Upgraded `EntityResolver` with canonical geopolitical aliases, `RapidFuzz` title-stripped matching, entity-type compatibility guards, and cross-outlet event deduplication; enforced strict relationship endpoint validation in `GraphWriter` with corroboration metadata, `claims.event_id` linkage, and incremental `KuzuGraphEngine.sync_from_postgres`.
- **Query Atomicity, XSS & Hygiene:** Saved user + assistant messages atomically after synthesis (`save_turn_messages`), batched entity recognition (`search_entities_batch`), added `DOMPurify` + `sanitizeUrl` in `chat.html`, fixed thinking-block handling in legacy `pipeline.py`, and untracked `data/driftforge.db` and `data/kuzu_store` from Git (`git rm --cached`).

