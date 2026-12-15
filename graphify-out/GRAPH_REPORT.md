# Graph Report - graph-app  (2026-12-14)

## Corpus Check
- 53 files · ~105,062 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 7 file(s) not represented in the graph (top: (none) 5, .example 1, .xml 1)

## Summary
- 901 nodes · 2189 edges · 67 communities (38 shown, 29 thin omitted)
- Extraction: 88% EXTRACTED · 12% INFERRED · 0% AMBIGUOUS · INFERRED: 263 edges (avg confidence: 0.92)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `1ffccf78`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- GraphStore
- QueryResearcher
- test_scraper.py
- GraphStore (server.database)
- DriftForge Implementation Plan
- cf_log_shipper.py
- .persist_extraction
- sources.py
- app.py
- News Graph — Project Run & Execution Guide
- RSSConnector
- test_api.py
- IngestionPipeline
- .answer_question
- .get_pending_articles_fair
- QueryRequest
- test_llm_client.py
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
- ingestion.py
- KuzuGraphEngine
- DriftForge AWS Architecture Diagram
- Robots Allow-All
- _serialize_row
- newsgraph
- get_db
- writer.py
- .get_subgraph
- 2. Verification of the 13 Reported Issues
- LLMExtractor
- test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot
- rate_limit.py
- .persist_extraction
- Entity
- RateLimiter
- llm.py
- UnifiedLLMClient
- test_rate_limit.py
- 5. Remediation Status (Post-Fix Pass)
- test_query_engine.py
- models.py
- 2. High-Impact Cost Reduction Levers
- AnswerSynthesizer
- database.py
- researcher.py
- get_pool
- .get_entity
- LLMHttpError
- _filter_and_deduplicate_for_extraction

## God Nodes (most connected - your core abstractions)
1. `GraphStore` - 130 edges
2. `get_db()` - 70 edges
3. `Article` - 69 edges
4. `utc_now_iso()` - 47 edges
5. `LLMExtractor` - 37 edges
6. `GraphWriter` - 34 edges
7. `_serialize_row()` - 23 edges
8. `IngestionPipeline` - 23 edges
9. `KuzuGraphEngine` - 22 edges
10. `QueryResearcher` - 22 edges

## Surprising Connections (you probably didn't know these)
- `1. Executive Summary & Production Readiness Verdict` --references--> `KuzuGraphEngine`  [INFERRED]
  CODE_REVIEW.md → server/kuzu_store.py
- `News Graph — Production-Grade End-to-End Code Review` --references--> `GraphStore`  [INFERRED]
  CODE_REVIEW.md → server/database.py
- `2. Verification of the 13 Reported Issues` --references--> `_safe_int()`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `5. Remediation Status (Post-Fix Pass)` --references--> `LLMExtractor`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`)` --references--> `LLMExtractor`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Dual Frontend Visualization & Chat** — docs_hld_index_html, docs_hld_chat_html, docs_hld_router_graph, docs_hld_router_query, docs_hld_sqlite, docs_hld_snapshot [EXTRACTED 0.95]
- **Persistent Knowledge Stack (Schema + Phases 3–7 + README)** — sql_schema, implementation_plan_phase3, implementation_plan_phase4, implementation_plan_phase5, implementation_plan_phase6, implementation_plan_phase7, readme_md [EXTRACTED 0.95]
- **Cross-Page Navigation Surfaces (Graph ↔ Chat)** — index_html, chat_html, highlight_deep_link_flow, graph_chat_flow [EXTRACTED 0.95]
- **Conversational Graph RAG Query Flow** — docs_hld_router_query, docs_hld_queryengine, docs_hld_retriever, docs_hld_researcher, docs_hld_synthesizer, docs_hld_sqlite, docs_hld_fts, docs_hld_llm_api, docs_hld_chat_html [EXTRACTED 1.00]
- **Autonomous Background Ingestion Pipeline** — docs_hld_scheduler, docs_hld_rss, docs_hld_extractor, docs_hld_resolver, docs_hld_writer, docs_hld_sqlite, docs_hld_fts, docs_hld_snapshot, docs_hld_news_feeds, docs_hld_llm_api [EXTRACTED 1.00]

## Communities (67 total, 29 thin omitted)

### Community 0 - "GraphStore"
Cohesion: 0.20
Nodes (8): GraphStore, Event, get_event_detail(), test_article_deduplication(), test_batched_writer_populates_entity_event_links_and_dedups_claims(), test_conversations_and_messages(), test_event_crud(), test_event_deduplication_and_dangling_edge_rejection_and_corroboration()

### Community 1 - "QueryResearcher"
Cohesion: 0.15
Nodes (3): QueryResearcher, GraphRetriever, test_format_compact_triples_prioritizes_seed_edges_and_strips_html()

### Community 2 - "test_scraper.py"
Cohesion: 0.15
Nodes (6): detect_publisher(), _parse_gnews_date(), test_discover_gnews_articles_mocked(), test_gnews_date_parsing_iso(), test_gnews_redirect_resolution(), test_publisher_detection_all_16_newsrooms()

### Community 3 - "GraphStore (server.database)"
Cohesion: 0.05
Nodes (52): ARTICLES table, Graph Chat Workspace (chat.html), CLAIMS table, CONVERSATIONS table, ENTITIES table, ENTITY_EVENT_LINKS table, EVENTS table, LLMExtractor (+44 more)

### Community 4 - "DriftForge Implementation Plan"
Cohesion: 0.13
Nodes (21): Apple Touch Icon, Graph Chat Workspace HTML, DriftForge Docker Compose, DriftForge Favicon, Graph Chat Query Flow, Highlight URL Parameter Deep Link Flow, DriftForge Implementation Plan, Implementation Phase 10 — Production Hardening (+13 more)

### Community 5 - "cf_log_shipper.py"
Cohesion: 0.10
Nodes (18): alert_new_ip(), edge_to_city(), ensure_log_group(), is_bot(), lambda_handler(), load_known_ips(), parse_line(), save_known_ips() (+10 more)

### Community 6 - ".persist_extraction"
Cohesion: 0.07
Nodes (19): 1. Executive Summary & Production Readiness Verdict, 3. End-to-End Pipeline Review (Stage by Stage), 4. Prioritized Remediation Roadmap, News Graph — Production-Grade End-to-End Code Review, Stage 1: Scheduling, Triggers & Concurrency (`server/scheduler.py`, `server/routes/ingestion.py`), Stage 4: Entity Resolution & Deduplication (`server/ingestion/resolver.py`), Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`), Stage 7: Legacy Drift, Packaging & Test Suite (+11 more)

### Community 7 - "sources.py"
Cohesion: 0.18
Nodes (5): _decode_gnews_base64_url(), _decode_gnews_batchexecute(), _get_http_client(), _resolve_gnews_url(), _resolve_urls_parallel()

### Community 8 - "app.py"
Cohesion: 0.10
Nodes (10): health_check(), lifespan(), serve_chat(), serve_graph_json(), serve_root(), serve_version_json(), close_db_connection(), HealthResponse (+2 more)

### Community 9 - "News Graph — Project Run & Execution Guide"
Cohesion: 0.10
Nodes (20): 1. Build and Run Container, 1. Clone & Enter Project Directory, 2. Check Container Logs & Health, 2. Create and Activate Virtual Environment, 3. Install Required Dependencies, 3. Stop or Restart Container, 4. Configure Environment Variables, 🌐 Application URLs (+12 more)

### Community 10 - "RSSConnector"
Cohesion: 0.21
Nodes (4): compute_sha256(), parse_entry_timestamp(), RSSConnector, test_rss_etag_conditional_304_caching()

### Community 12 - "IngestionPipeline"
Cohesion: 0.10
Nodes (11): IngestionPipeline, _on_chunk_complete(), GraphWriter, IngestionJob, get_ingestion_history(), get_ingestion_pause_status(), run_scheduled_ingestion(), test_content_hash_and_syndication_dedup_saves_llm_calls() (+3 more)

### Community 13 - ".answer_question"
Cohesion: 0.22
Nodes (8): GraphLink, GraphNode, Message, QueryRequest, QueryResponse, _merge_unique_dicts(), QueryEngine, execute_query()

### Community 16 - "test_llm_client.py"
Cohesion: 0.18
Nodes (8): _resolve_chat_completions_url(), test_auth_401_does_not_retry_and_fails_immediately(), test_extractor_pauses_cleanly_after_429_retries_exhausted(), test_gnews_redirect_cache_and_non_html_scrape_guard(), test_nvidia_nim_streaming_sse_and_non_streaming_parsing(), handler(), test_resolve_url_and_strip_cache_control(), test_transient_429_retries_gracefully_and_succeeds()

### Community 32 - "Article"
Cohesion: 0.19
Nodes (12): discover_gnews_articles(), _fetch_domain(), Article, utc_now_iso(), test_extractor_uses_extraction_model_and_omits_urls_from_prompt(), test_pending_queue_round_robin_feed_fairness(), test_extractor_pauses_immediately_on_minimax_5h_limit(), test_discover_articles_interleaving() (+4 more)

### Community 33 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 34 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 35 - "ingestion.py"
Cohesion: 0.22
Nodes (8): IngestRequest, IngestResponse, pause_ingestion(), PauseIngestionRequest, resume_ingestion(), trigger_ingestion(), _verify_admin_key(), post()

### Community 36 - "KuzuGraphEngine"
Cohesion: 0.09
Nodes (7): KuzuGraphEngine, format_compact_triples(), format_deduplicated_sources(), cleanup_test_db(), kuzu_temp_engine(), test_format_compact_triples(), test_format_deduplicated_sources()

### Community 39 - "_serialize_row"
Cohesion: 0.12
Nodes (9): _as_json_dict(), _as_json_list(), _escape_like(), _run(), _run(), _serialize_row(), _to_iso(), get_conversation_history() (+1 more)

### Community 40 - "newsgraph"
Cohesion: 0.06
Nodes (36): context, dockerfile, postgres, POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries (+28 more)

### Community 41 - "get_db"
Cohesion: 0.09
Nodes (6): get_db(), clean_test_tables(), cleanup_pause_state(), fake_export(), clean_db_between_tests(), reset_pause_and_tables()

### Community 43 - ".get_subgraph"
Cohesion: 0.11
Nodes (3): get_entity_detail(), get_subgraph(), search_entities()

### Community 44 - "2. Verification of the 13 Reported Issues"
Cohesion: 0.13
Nodes (9): 2. Verification of the 13 Reported Issues, _run_with_nonblocking_timeout(), scrape_article_body(), test_batch_extraction_and_merging(), test_newspaper_installed_and_scrapes_text(), test_scrape_article_body_with_fallback(), mock_fail(), test_scrape_articles_parallel() (+1 more)

### Community 45 - "LLMExtractor"
Cohesion: 0.07
Nodes (18): Stage 3: LLM Extraction & Chunk Merging (`server/ingestion/extractor.py`), _extract_json_object(), _is_auth_error(), _is_cache_control_unsupported(), LLMExtractor, _accumulate(), _rebase_for_sub_articles(), _merge_entity_into_map() (+10 more)

### Community 46 - "test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot"
Cohesion: 0.24
Nodes (5): LLMResponse, _MessagesNamespace, TextBlock, test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot(), create()

### Community 47 - "rate_limit.py"
Cohesion: 0.15
Nodes (6): _extract_error_code(), _extract_retry_after_seconds(), IngestionPausedError, inspect_rate_limit_error(), RateLimitInspection, _is_retryable_exception()

### Community 48 - ".persist_extraction"
Cohesion: 0.15
Nodes (5): Stage 5: Graph Persistence, Relations & Batching (`server/ingestion/writer.py`, `server/database.py`, `server/kuzu_store.py`), Claim, Relationship, test_relationship_and_subgraph(), test_query_engine_caches_answer_and_invalidates_on_graph_change()

### Community 49 - "Entity"
Cohesion: 0.19
Nodes (9): Entity, test_entity_crud_and_search(), test_batched_entity_identification_and_chat_xss_protection(), test_failed_query_does_not_leave_orphaned_user_message(), test_query_engine_uses_fts_evidence_without_live_research(), test_retriever_handles_acronyms_long_queries_and_avoids_substring_noise(), clean_tables(), test_canonical_alias_and_rapidfuzz_resolution() (+1 more)

### Community 50 - "RateLimiter"
Cohesion: 0.16
Nodes (4): get_shared_rate_limiter(), RateLimiter, reset_shared_rate_limiter(), test_rate_limiter_enforces_spacing_rpm_and_priority()

### Community 52 - "UnifiedLLMClient"
Cohesion: 0.26
Nodes (4): _build_openai_messages(), _flatten_content_blocks(), _parse_error_payload(), UnifiedLLMClient

### Community 53 - "test_rate_limit.py"
Cohesion: 0.22
Nodes (3): MockMiniMaxFiveHourError, create(), test_inspect_rate_limit_detects_minimax_5h()

### Community 54 - "5. Remediation Status (Post-Fix Pass)"
Cohesion: 0.15
Nodes (7): 5. Remediation Status (Post-Fix Pass), Stage 2: Source Discovery & Scraping (`server/ingestion/sources.py`, `server/ingestion/pipeline.py`), normalize_url(), scrape_articles_parallel(), _worker(), strip_boilerplate(), test_scrape_articles_parallel_multi_wave()

### Community 55 - "test_query_engine.py"
Cohesion: 0.16
Nodes (3): create_conversation(), CreateConversationRequest, clean_query_tables()

### Community 56 - "models.py"
Cohesion: 0.21
Nodes (4): Conversation, EntityType, GraphResponse, get_graph()

### Community 57 - "2. High-Impact Cost Reduction Levers"
Cohesion: 0.20
Nodes (9): 1. Current Cost Drivers (Baseline Analysis), 2. High-Impact Cost Reduction Levers, 3. Recommended Rollout Order (Highest ROI First), Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss), Lever 2: Tiered / Hybrid Extraction (NLP Pre-Filter + Small Model Routing) (Est. 30%–50% Savings), Lever 3: Prompt & Payload Compression (Est. 20%–30% Token Reduction per Call), Lever 4: Smart Scheduling & Activity-Aware Ingestion (Est. 25%–50% Idle Savings), Lever 5: Query & Graph RAG Cost Controls (`server/query/`) (+1 more)

### Community 58 - "AnswerSynthesizer"
Cohesion: 0.22
Nodes (4): Citation, AnswerSynthesizer, _is_cache_control_unsupported(), test_synthesizer_only_falls_back_on_400_and_uses_synthesis_model()

### Community 61 - "get_pool"
Cohesion: 0.25
Nodes (3): _get_effective_dsn(), get_pool(), test_ingest_rejects_concurrent_run_with_409()

## Knowledge Gaps
- **31 isolated node(s):** `QueryRequest`, `QueryResponse`, `DriftForge Platform`, `Security & Middleware (CORS, Admin API Key)`, `Article Pydantic Model` (+26 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 387 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **29 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `GraphStore` connect `GraphStore` to `QueryResearcher`, `.persist_extraction`, `sources.py`, `app.py`, `RSSConnector`, `test_api.py`, `IngestionPipeline`, `.answer_question`, `.get_pending_articles_fair`, `test_llm_client.py`, `Article`, `ingestion.py`, `KuzuGraphEngine`, `_serialize_row`, `get_db`, `writer.py`, `.get_subgraph`, `LLMExtractor`, `test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot`, `.persist_extraction`, `Entity`, `llm.py`, `test_rate_limit.py`, `5. Remediation Status (Post-Fix Pass)`, `test_query_engine.py`, `models.py`, `database.py`, `researcher.py`, `get_pool`, `.get_entity`, `_filter_and_deduplicate_for_extraction`?**
  _High betweenness centrality (0.192) - this node is a cross-community bridge._
- **Are the 59 inferred relationships involving `GraphStore` (e.g. with `News Graph — Production-Grade End-to-End Code Review` and `KuzuGraphEngine`) actually correct?**
  _`GraphStore` has 59 INFERRED edges - model-reasoned connections that need verification._
- **What connects `QueryRequest`, `QueryResponse`, `DriftForge Platform` to the rest of the system?**
  _31 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `QueryResearcher` be split into smaller, more focused modules?**
  _Cohesion score 0.14705882352941177 - nodes in this community are weakly interconnected._
- **Why does `3D Knowledge Graph Visualizer (index.html)` connect `GraphStore (server.database)` to `cf_log_shipper.py`?**
  _High betweenness centrality (0.104) - this node is a cross-community bridge._
- **Are the 10 inferred relationships involving `Article` (e.g. with `Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss)` and `GraphStore`) actually correct?**
  _`Article` has 10 INFERRED edges - model-reasoned connections that need verification._
- **Should `GraphStore (server.database)` be split into smaller, more focused modules?**
  _Cohesion score 0.05084745762711865 - nodes in this community are weakly interconnected._