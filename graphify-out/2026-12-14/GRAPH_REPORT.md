# Graph Report - graph-app  (2026-12-14)

## Corpus Check
- 53 files · ~105,021 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 7 file(s) not represented in the graph (top: (none) 5, .example 1, .xml 1)

## Summary
- 886 nodes · 2119 edges · 59 communities (38 shown, 21 thin omitted)
- Extraction: 88% EXTRACTED · 12% INFERRED · 0% AMBIGUOUS · INFERRED: 255 edges (avg confidence: 0.92)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `1ffccf78`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- GraphStore
- RSSConnector
- test_scraper.py
- GraphStore (server.database)
- DriftForge Implementation Plan
- cf_log_shipper.py
- .persist_extraction
- sources.py
- database.py
- News Graph — Project Run & Execution Guide
- test_scraper.py
- test_api.py
- IngestionPipeline
- ._extract_chunk
- ._run_locked
- QueryRequest
- .extract
- DriftForge Platform
- Security & Middleware (CORS, Admin API Key)
- Article Pydantic Model
- Conversation Pydantic Model
- Entity Pydantic Model
- get_db() context manager
- get_subgraph() recursive CTE
- IngestionJob Pydantic Model
- Message Pydantic Model
- Article
- Project Implementation Plan: Knowledge Graph & Intelligence Platform
- Project Implementation Plan: Knowledge Graph & Intelligence Platform
- models.py
- KuzuGraphEngine
- DriftForge AWS Architecture Diagram
- Robots Allow-All
- _serialize_row
- newsgraph
- get_db
- GraphWriter
- .get_subgraph
- 2. Verification of the 13 Reported Issues
- test_extractor.py
- test_llm_client.py
- rate_limit.py
- Connection
- writer.py
- RateLimiter
- UnifiedLLMClient
- Any
- test_rate_limit.py
- LLMExtractor
- test_pipeline_integration.py
- _MessagesNamespace
- 2. High-Impact Cost Reduction Levers
- IngestionPausedError

## God Nodes (most connected - your core abstractions)
1. `GraphStore` - 127 edges
2. `get_db()` - 69 edges
3. `Article` - 68 edges
4. `utc_now_iso()` - 46 edges
5. `LLMExtractor` - 37 edges
6. `GraphWriter` - 34 edges
7. `IngestionPipeline` - 23 edges
8. `_serialize_row()` - 22 edges
9. `KuzuGraphEngine` - 22 edges
10. `UnifiedLLMClient` - 21 edges

## Surprising Connections (you probably didn't know these)
- `News Graph — Production-Grade End-to-End Code Review` --references--> `GraphStore`  [INFERRED]
  CODE_REVIEW.md → server/database.py
- `2. Verification of the 13 Reported Issues` --references--> `_safe_int()`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `5. Remediation Status (Post-Fix Pass)` --references--> `LLMExtractor`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`)` --references--> `LLMExtractor`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `1. Current Cost Drivers (Baseline Analysis)` --references--> `LLMExtractor`  [INFERRED]
  COST_OPTIMIZATION.md → server/ingestion/extractor.py

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Dual Frontend Visualization & Chat** — docs_hld_index_html, docs_hld_chat_html, docs_hld_router_graph, docs_hld_router_query, docs_hld_sqlite, docs_hld_snapshot [EXTRACTED 0.95]
- **Persistent Knowledge Stack (Schema + Phases 3–7 + README)** — sql_schema, implementation_plan_phase3, implementation_plan_phase4, implementation_plan_phase5, implementation_plan_phase6, implementation_plan_phase7, readme_md [EXTRACTED 0.95]
- **Cross-Page Navigation Surfaces (Graph ↔ Chat)** — index_html, chat_html, highlight_deep_link_flow, graph_chat_flow [EXTRACTED 0.95]
- **Conversational Graph RAG Query Flow** — docs_hld_router_query, docs_hld_queryengine, docs_hld_retriever, docs_hld_researcher, docs_hld_synthesizer, docs_hld_sqlite, docs_hld_fts, docs_hld_llm_api, docs_hld_chat_html [EXTRACTED 1.00]
- **Autonomous Background Ingestion Pipeline** — docs_hld_scheduler, docs_hld_rss, docs_hld_extractor, docs_hld_resolver, docs_hld_writer, docs_hld_sqlite, docs_hld_fts, docs_hld_snapshot, docs_hld_news_feeds, docs_hld_llm_api [EXTRACTED 1.00]

## Communities (59 total, 21 thin omitted)

### Community 0 - "GraphStore"
Cohesion: 0.18
Nodes (5): GraphStore, get_conversation_history(), list_conversations(), test_article_deduplication(), test_conversations_and_messages()

### Community 1 - "RSSConnector"
Cohesion: 0.18
Nodes (7): 3. End-to-End Pipeline Review (Stage by Stage), Stage 1: Scheduling, Triggers & Concurrency (`server/scheduler.py`, `server/routes/ingestion.py`), Stage 3: LLM Extraction & Chunk Merging (`server/ingestion/extractor.py`), Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`), Stage 7: Legacy Drift, Packaging & Test Suite, RSSConnector, QueryResearcher

### Community 2 - "test_scraper.py"
Cohesion: 0.12
Nodes (6): _parse_gnews_date(), test_discover_gnews_articles_mocked(), test_gnews_date_parsing_iso(), test_gnews_redirect_resolution(), test_publisher_detection_all_16_newsrooms(), test_scrape_timeout_does_not_block_on_hung_socket()

### Community 3 - "GraphStore (server.database)"
Cohesion: 0.05
Nodes (52): ARTICLES table, Graph Chat Workspace (chat.html), CLAIMS table, CONVERSATIONS table, ENTITIES table, ENTITY_EVENT_LINKS table, EVENTS table, LLMExtractor (+44 more)

### Community 4 - "DriftForge Implementation Plan"
Cohesion: 0.13
Nodes (21): Apple Touch Icon, Graph Chat Workspace HTML, DriftForge Docker Compose, DriftForge Favicon, Graph Chat Query Flow, Highlight URL Parameter Deep Link Flow, DriftForge Implementation Plan, Implementation Phase 10 — Production Hardening (+13 more)

### Community 5 - "cf_log_shipper.py"
Cohesion: 0.15
Nodes (15): alert_new_ip(), edge_to_city(), ensure_log_group(), is_bot(), lambda_handler(), load_known_ips(), parse_line(), save_known_ips() (+7 more)

### Community 6 - ".persist_extraction"
Cohesion: 0.10
Nodes (11): 4. Prioritized Remediation Roadmap, Stage 4: Entity Resolution & Deduplication (`server/ingestion/resolver.py`), canonicalize_slug(), EntityResolver, slugify(), _strip_title(), types_compatible(), test_entity_resolver_aliases() (+3 more)

### Community 7 - "sources.py"
Cohesion: 0.14
Nodes (6): _decode_gnews_base64_url(), _decode_gnews_batchexecute(), _get_http_client(), _resolve_gnews_url(), _resolve_urls_parallel(), _run_with_nonblocking_timeout()

### Community 8 - "database.py"
Cohesion: 0.05
Nodes (17): _loads(), main(), migrate(), health_check(), lifespan(), serve_chat(), serve_graph_json(), serve_root() (+9 more)

### Community 9 - "News Graph — Project Run & Execution Guide"
Cohesion: 0.10
Nodes (20): 1. Build and Run Container, 1. Clone & Enter Project Directory, 2. Check Container Logs & Health, 2. Create and Activate Virtual Environment, 3. Install Required Dependencies, 3. Stop or Restart Container, 4. Configure Environment Variables, 🌐 Application URLs (+12 more)

### Community 10 - "test_scraper.py"
Cohesion: 0.15
Nodes (9): detect_publisher(), normalize_url(), parse_entry_timestamp(), strip_boilerplate(), test_detect_publisher(), test_normalize_url(), test_parse_entry_timestamp(), test_strip_boilerplate() (+1 more)

### Community 11 - "test_api.py"
Cohesion: 0.09
Nodes (5): _get_effective_dsn(), get_pool(), test_entities_search_endpoint_not_shadowed(), test_ingest_rejects_concurrent_run_with_409(), test_query_error_returns_500()

### Community 12 - "IngestionPipeline"
Cohesion: 0.07
Nodes (10): _to_iso(), _on_chunk_complete(), get_ingestion_history(), get_ingestion_pause_status(), run_scheduled_ingestion(), cleanup_pause_state(), fake_export(), clean_db_between_tests() (+2 more)

### Community 13 - "._extract_chunk"
Cohesion: 0.17
Nodes (6): _is_auth_error(), _is_cache_control_unsupported(), _accumulate(), _rebase_for_sub_articles(), _merge_entity_into_map(), _safe_int()

### Community 14 - "._run_locked"
Cohesion: 0.24
Nodes (3): 5. Remediation Status (Post-Fix Pass), test_failed_articles_prioritize_pending_and_stop_after_three_attempts(), test_pending_queue_round_robin_feed_fairness()

### Community 16 - ".extract"
Cohesion: 0.15
Nodes (5): test_extractor_pauses_cleanly_after_429_retries_exhausted(), test_gnews_redirect_cache_and_non_html_scrape_guard(), handler(), test_extractor_pauses_immediately_on_minimax_5h_limit(), test_batch_extraction_and_merging()

### Community 32 - "Article"
Cohesion: 0.16
Nodes (12): discover_gnews_articles(), _fetch_domain(), Article, utc_now_iso(), test_extractor_uses_extraction_model_and_omits_urls_from_prompt(), test_discover_articles_interleaving(), mock_discover_gnews(), mock_fetch_feed() (+4 more)

### Community 33 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 34 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 35 - "models.py"
Cohesion: 0.05
Nodes (27): Citation, Conversation, EntityType, GraphLink, GraphNode, HealthResponse, IngestionJob, IngestRequest (+19 more)

### Community 36 - "KuzuGraphEngine"
Cohesion: 0.06
Nodes (10): 1. Executive Summary & Production Readiness Verdict, News Graph — Production-Grade End-to-End Code Review, KuzuGraphEngine, format_compact_triples(), format_deduplicated_sources(), cleanup_test_db(), kuzu_temp_engine(), test_format_compact_triples() (+2 more)

### Community 39 - "_serialize_row"
Cohesion: 0.14
Nodes (8): _as_json_dict(), _as_json_list(), _escape_like(), _run(), _run(), _serialize_row(), get_event_detail(), test_batched_writer_populates_entity_event_links_and_dedups_claims()

### Community 40 - "newsgraph"
Cohesion: 0.06
Nodes (36): context, dockerfile, postgres, POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries (+28 more)

### Community 41 - "get_db"
Cohesion: 0.10
Nodes (5): get_db(), _filter_and_deduplicate_for_extraction(), clean_test_tables(), clean_query_tables(), clean_tables()

### Community 43 - ".get_subgraph"
Cohesion: 0.18
Nodes (3): get_entity_detail(), get_subgraph(), search_entities()

### Community 44 - "2. Verification of the 13 Reported Issues"
Cohesion: 0.19
Nodes (10): 2. Verification of the 13 Reported Issues, Stage 2: Source Discovery & Scraping (`server/ingestion/sources.py`, `server/ingestion/pipeline.py`), compute_sha256(), scrape_article_body(), scrape_articles_parallel(), _worker(), test_newspaper_installed_and_scrapes_text(), test_scrape_article_body_with_fallback() (+2 more)

### Community 45 - "test_extractor.py"
Cohesion: 0.15
Nodes (5): _extract_json_object(), test_extract_json_object_handles_think_tags_and_stray_braces(), test_extractor_bisects_on_batch_failure_to_isolate_poisoned_article(), test_extractor_cache_control_fallback_only_on_400(), test_extractor_merges_entity_aliases_and_bounds_article_index()

### Community 46 - "test_llm_client.py"
Cohesion: 0.22
Nodes (7): LLMResponse, _resolve_chat_completions_url(), TextBlock, test_extractor_and_synthesizer_share_global_rate_limiter(), test_resolve_url_and_strip_cache_control(), test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot(), create()

### Community 47 - "rate_limit.py"
Cohesion: 0.18
Nodes (5): _extract_error_code(), _extract_retry_after_seconds(), inspect_rate_limit_error(), RateLimitInspection, _is_retryable_exception()

### Community 48 - "Connection"
Cohesion: 0.17
Nodes (3): Stage 5: Graph Persistence, Relations & Batching (`server/ingestion/writer.py`, `server/database.py`, `server/kuzu_store.py`), Event, test_event_crud()

### Community 49 - "writer.py"
Cohesion: 0.17
Nodes (10): Claim, Entity, Relationship, test_entity_crud_and_search(), test_relationship_and_subgraph(), test_batched_entity_identification_and_chat_xss_protection(), test_failed_query_does_not_leave_orphaned_user_message(), test_query_engine_caches_answer_and_invalidates_on_graph_change() (+2 more)

### Community 50 - "RateLimiter"
Cohesion: 0.15
Nodes (5): get_shared_rate_limiter(), RateLimiter, reset_shared_rate_limiter(), test_nvidia_nim_streaming_sse_and_non_streaming_parsing(), test_rate_limiter_enforces_spacing_rpm_and_priority()

### Community 51 - "UnifiedLLMClient"
Cohesion: 0.18
Nodes (4): _interruptible_sleep(), UnifiedLLMClient, test_auth_401_does_not_retry_and_fails_immediately(), test_transient_429_retries_gracefully_and_succeeds()

### Community 52 - "Any"
Cohesion: 0.19
Nodes (5): _build_openai_messages(), _flatten_content_blocks(), LLMHttpError, _parse_error_payload(), _ResponseShim

### Community 53 - "test_rate_limit.py"
Cohesion: 0.40
Nodes (3): MockMiniMaxFiveHourError, create(), test_inspect_rate_limit_detects_minimax_5h()

### Community 54 - "LLMExtractor"
Cohesion: 0.18
Nodes (4): LLMExtractor, test_extractor_aborts_immediately_on_401_auth_error(), test_non_number_article_index_handled(), test_thinking_block_handling()

### Community 55 - "test_pipeline_integration.py"
Cohesion: 0.22
Nodes (3): test_content_hash_and_syndication_dedup_saves_llm_calls(), test_pending_queue_carries_over_across_runs(), mock_extract()

### Community 57 - "2. High-Impact Cost Reduction Levers"
Cohesion: 0.20
Nodes (9): 1. Current Cost Drivers (Baseline Analysis), 2. High-Impact Cost Reduction Levers, 3. Recommended Rollout Order (Highest ROI First), Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss), Lever 2: Tiered / Hybrid Extraction (NLP Pre-Filter + Small Model Routing) (Est. 30%–50% Savings), Lever 3: Prompt & Payload Compression (Est. 20%–30% Token Reduction per Call), Lever 4: Smart Scheduling & Activity-Aware Ingestion (Est. 25%–50% Idle Savings), Lever 5: Query & Graph RAG Cost Controls (`server/query/`) (+1 more)

## Knowledge Gaps
- **31 isolated node(s):** `QueryRequest`, `QueryResponse`, `DriftForge Platform`, `Security & Middleware (CORS, Admin API Key)`, `Article Pydantic Model` (+26 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 382 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **21 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `GraphStore` connect `GraphStore` to `RSSConnector`, `.persist_extraction`, `sources.py`, `database.py`, `test_api.py`, `IngestionPipeline`, `._run_locked`, `.extract`, `Article`, `models.py`, `KuzuGraphEngine`, `_serialize_row`, `get_db`, `GraphWriter`, `.get_subgraph`, `test_llm_client.py`, `Connection`, `writer.py`, `LLMExtractor`, `test_pipeline_integration.py`?**
  _High betweenness centrality (0.192) - this node is a cross-community bridge._
- **Are the 57 inferred relationships involving `GraphStore` (e.g. with `News Graph — Production-Grade End-to-End Code Review` and `KuzuGraphEngine`) actually correct?**
  _`GraphStore` has 57 INFERRED edges - model-reasoned connections that need verification._
- **What connects `QueryRequest`, `QueryResponse`, `DriftForge Platform` to the rest of the system?**
  _31 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `test_scraper.py` be split into smaller, more focused modules?**
  _Cohesion score 0.125 - nodes in this community are weakly interconnected._
- **Why does `3D Knowledge Graph Visualizer (index.html)` connect `GraphStore (server.database)` to `cf_log_shipper.py`?**
  _High betweenness centrality (0.106) - this node is a cross-community bridge._
- **Are the 10 inferred relationships involving `Article` (e.g. with `Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss)` and `GraphStore`) actually correct?**
  _`Article` has 10 INFERRED edges - model-reasoned connections that need verification._
- **Should `GraphStore (server.database)` be split into smaller, more focused modules?**
  _Cohesion score 0.05084745762711865 - nodes in this community are weakly interconnected._