# News Graph — Smart Cost Reduction & Token Optimization Strategy

This document details concrete, production-tested engineering optimizations to cut **LLM token spend by 60%–85%** while maintaining or improving Knowledge Graph recall, freshness, and Graph Chat answer quality.

---

## 1. Current Cost Drivers (Baseline Analysis)

1. **High ingestion frequency & un-deduplicated wire syndication:**
   - Every 5 minutes (`INGESTION_SCHEDULE_MINUTES=5`), up to 50 articles are extracted in batches of 5 (`10` LLM calls/run, up to `2,880` calls/day if feeds stay active).
   - `content_hash` is computed in `sources.py` (`L184, L360`) but **never checked against existing articles**, causing syndicated AP/Reuters/AFP stories published across BBC, Guardian, DW, and TOI to be extracted 3–5 times.
2. **Full 3,500-char scraped text sent unconditionally:**
   - All 5 articles per chunk pass up to 3,500 characters (`~900` tokens/article = `~4,500` input tokens + `~1,000` system prompt tokens = `~5,500` input tokens/call), even for boilerplate, cookie banners, newsletter promos, or minor regional stubs.
3. **Oversized `max_tokens=8192` & verbose extraction targets:**
   - `EXTRACTION_SYSTEM_PROMPT` asks for `10-25` entities, `2-6` events, and `15-35` relationships per 5-article chunk (`extractor.py:40`), inflating output tokens (output tokens are typically 3x–5x more expensive than input tokens).
4. **No prompt caching on extraction:**
   - `AnswerSynthesizer` uses `cache_control: {"type": "ephemeral"}`, whereas `LLMExtractor` sends the ~800-token `EXTRACTION_SYSTEM_PROMPT` uncached on every single batch call.
5. **Double LLM calls on transient errors:**
   - `synthesizer.py:210` catches *any* exception from the `cache_control` call (including timeouts and 429s) and immediately fires a second identical request without `cache_control`.
6. **Inefficient retry / quota behavior:**
   - Without a 5-hour quota circuit breaker, parallel worker threads continue firing calls after quota exhaustion, and failed 5-article chunks retry the whole chunk instead of isolating the single problematic article.

---

## 2. High-Impact Cost Reduction Levers

### Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss)
1. **Exact `content_hash` + headline similarity gate before LLM extraction:**
   - Check `articles.content_hash` in PostgreSQL before calling `LLMExtractor`.
   - Use **SimHash / MinHash** or **RapidFuzz `token_sort_ratio >= 88`** on `(headline + lead paragraph)` against recent 48-hour articles: if a syndicated wire article is >=88% similar to an already-extracted story, store the new `Article` row (preserving publisher diversity for citations!) and link it without re-running LLM extraction—or run a tiny claim-only delta check.
2. **Minimum information / boilerplate filter:**
   - Strip common boilerplate ("Sign up for our newsletter", "Read more:", cookie/subscription walls) before counting length.
   - Skip or group short headlines (<250 chars body after stripping) rather than spending a full extraction budget on paywalled stub pages (e.g., Bloomberg/NYT stubs).

### Lever 2: Tiered / Hybrid Extraction (NLP Pre-Filter + Small Model Routing) (Est. 30%–50% Savings)
1. **Use cheaper/faster models for extraction vs synthesis:**
   - Split `LLM_MODEL` into `EXTRACTION_MODEL` (e.g., `MiniMax-M3.1-Flash` / fast-tier model) and `SYNTHESIS_MODEL` (higher-reasoning model for user-facing Graph Chat briefings). Extraction is a constrained structured task and does not need frontier reasoning tokens.
2. **Relevance & novelty triage before full extraction:**
   - Maintain a lightweight local relevance/novelty scorer (keyword + RapidFuzz + entity-density check): if an RSS item is lifestyle/sports/celebrity fluff outside your intelligence domain (e.g., Business Insider deals, Guardian culture), mark `extraction_status = 'skipped_irrelevant'` for **$0** instead of extracting non-geopolitical nodes.
3. **Disable thinking tokens for structured JSON extraction:**
   - If using reasoning models (e.g., `MiniMax-M3.1-Flash`), disable extended thinking/reasoning on extraction calls when supported, or route extraction to a non-thinking fast endpoint—thinking tokens count toward output token cost and latency without improving JSON extraction accuracy.

### Lever 3: Prompt & Payload Compression (Est. 20%–30% Token Reduction per Call)
1. **Adaptive text truncation (lead-heavy inverted pyramid):**
   - News journalism puts >80% of actors, events, and claims in the **first 1,200–1,800 characters** (inverted pyramid). Reducing `MAX_ARTICLE_TEXT_CHARS` from `3500` to `1800`–`2200` (after boilerplate stripping) cuts article input tokens by ~40% with negligible entity loss.
2. **Compact schema & prompt:**
   - Enable `cache_control: {"type": "ephemeral"}` on `EXTRACTION_SYSTEM_PROMPT` (same pattern as `synthesizer.py:193-199`, gated on `400` error fallback only).
   - Replace verbose prose descriptions in JSON output with short 10–15 word descriptions (`description` capped concisely), omit redundant URLs from the LLM prompt (pass `[ARTICLE 1]` integer IDs only—the Python `article_map` already holds the URL!), and tune batch size (`8–10` compressed articles per call amortizes the ~800-token system prompt across more articles).
3. **Eliminate redundant entity re-descriptions:**
   - Pass a compact list of top known canonical IDs (or instruct the LLM to emit `description` only when adding new context) so common countries (`united-states`, `china`, `russia`) don't regenerate 30-word descriptions on every batch.

### Lever 4: Smart Scheduling & Activity-Aware Ingestion (Est. 25%–50% Idle Savings)
1. **Conditional / ETag / `If-Modified-Since` RSS fetching:**
   - Cache RSS `ETag` and `Last-Modified` headers per feed in PostgreSQL (`feed_state` table). On `304 Not Modified`, skip parsing and DB lookups completely.
2. **Adaptive polling cadence instead of fixed 5-minute bursts:**
   - Poll high-velocity wires every 5–10 minutes during peak news hours, and back off to 15–30 minutes during quiet hours or when consecutive runs yield `<3` new articles.
3. **Traffic-aware throttling (already sketched in `pipeline.py:236-283`, missing in `server/`):**
   - If zero Graph Chat queries and zero `/api/graph` requests occurred in the last `N` hours, automatically drop ingestion cadence to once every 2–4 hours until traffic resumes.
4. **Quota-aware rate-limit pausing (Task 1):**
   - On MiniMax 5-hour window exhaustion, immediately abort remaining concurrent chunks and pause scheduled ingestion for the cooldown window—preventing hundreds of wasted retry/failure requests.

### Lever 5: Query & Graph RAG Cost Controls (`server/query/`)
1. **Semantic/question response cache:**
   - Cache `/api/query` synthesis answers in PostgreSQL (keyed by normalized question + top matched `entity_ids` + latest `graph_updated_at` timestamp, TTL 10–15 min). Repeated clicks on the 4 suggested prompt chips in `chat.html` will cost **$0** after the first user!
2. **Fix `AnswerSynthesizer` cache-control fallback (`synthesizer.py:210`):**
   - Only fall back to uncached `system=SYNTHESIS_SYSTEM_PROMPT` when the API explicitly rejects `cache_control` (`400` / `BadRequestError`). Never silently re-run on `429`, `5xx`, or timeouts.
3. **Cap `QueryResearcher` live extraction:**
   - Respect the ingestion pause state during chat requests (`if is_paused: skip live LLM extraction`), and only trigger `QueryResearcher` when `force_research=True` or graph coverage is genuinely empty (`0` entities AND `0` claims).
4. **Strict conversation history window & context token budget:**
   - Keep `conversation_history[-4:]`, truncate prior assistant messages to 400 chars (summaries rather than full 1,500-token briefings), and enforce a hard token/char budget on `subgraph` triples (`links[:25]`, `entities[:15]`).

---

## 3. Recommended Rollout Order (Highest ROI First)

| Phase | Change | Effort | Expected Savings |
|---|---|---|---|
| **1 (Immediate)** | Pause ingestion on MiniMax 5h limit + fix `synthesizer.py` fallback (`400` only) + cache suggested prompt answers | Low | 15%–25% + zero quota burn |
| **2 (Quick Wins)** | Deduplicate by `content_hash` + headline similarity + boilerplate strip + `MAX_ARTICLE_TEXT_CHARS=2000` + drop URLs from LLM prompt | Low–Med | 35%–45% |
| **3 (Routing & Caching)** | Separate `EXTRACTION_MODEL` (Flash/mini) from `SYNTHESIS_MODEL` + enable `ephemeral` prompt caching on extractor | Med | 40%–60% |
| **4 (Adaptive Cadence)** | ETag/304 RSS polling + adaptive/idle backoff scheduler + geopolitical relevance pre-filter | Med | Additional 25%–40% |
