# Graph Report - graph-app  (2026-12-10)

## Corpus Check
- 46 files · ~94,263 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 9 file(s) not represented in the graph (top: (none) 6, .example 1, .db 1)

## Summary
- 636 nodes · 1438 edges · 49 communities (24 shown, 25 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 180 edges (avg confidence: 0.92)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `1ffccf78`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- GraphStore
- models.py
- GraphStore (server.database)
- DriftForge Implementation Plan
- cf_log_shipper.py
- resolver.py
- test_kuzu.py
- app.py
- DriftForge — Project Run & Execution Guide
- test_scraper.py
- test_api.py
- CLAIMS table
- LLMExtractor
- sources.py
- QueryRequest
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
- get_db
- database.py
- .persist_extraction
- rate_limit.py
- graph.py
- test_rate_limit.py
- migrate_sqlite_to_postgres.py
- 2. High-Impact Cost Reduction Levers
- get_pool

## God Nodes (most connected - your core abstractions)
1. `GraphStore` - 90 edges
2. `get_db()` - 48 edges
3. `Article` - 38 edges
4. `utc_now_iso()` - 28 edges
5. `LLMExtractor` - 24 edges
6. `GraphWriter` - 21 edges
7. `2. Verification of the 13 Reported Issues` - 20 edges
8. `KuzuGraphEngine` - 18 edges
9. `_serialize_row()` - 17 edges
10. `QueryResearcher` - 17 edges

## Surprising Connections (you probably didn't know these)
- `DriftForge — Production-Grade End-to-End Code Review` --references--> `GraphStore`  [INFERRED]
  CODE_REVIEW.md → server/database.py
- `2. Verification of the 13 Reported Issues` --references--> `_safe_int()`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`)` --references--> `LLMExtractor`  [INFERRED]
  CODE_REVIEW.md → server/ingestion/extractor.py
- `1. Current Cost Drivers (Baseline Analysis)` --references--> `LLMExtractor`  [INFERRED]
  COST_OPTIMIZATION.md → server/ingestion/extractor.py
- `Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss)` --references--> `LLMExtractor`  [INFERRED]
  COST_OPTIMIZATION.md → server/ingestion/extractor.py

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Dual Frontend Visualization & Chat** — docs_hld_index_html, docs_hld_chat_html, docs_hld_router_graph, docs_hld_router_query, docs_hld_sqlite, docs_hld_snapshot [EXTRACTED 0.95]
- **Persistent Knowledge Stack (Schema + Phases 3–7 + README)** — sql_schema, implementation_plan_phase3, implementation_plan_phase4, implementation_plan_phase5, implementation_plan_phase6, implementation_plan_phase7, readme_md [EXTRACTED 0.95]
- **Cross-Page Navigation Surfaces (Graph ↔ Chat)** — index_html, chat_html, highlight_deep_link_flow, graph_chat_flow [EXTRACTED 0.95]
- **Conversational Graph RAG Query Flow** — docs_hld_router_query, docs_hld_queryengine, docs_hld_retriever, docs_hld_researcher, docs_hld_synthesizer, docs_hld_sqlite, docs_hld_fts, docs_hld_llm_api, docs_hld_chat_html [EXTRACTED 1.00]
- **Autonomous Background Ingestion Pipeline** — docs_hld_scheduler, docs_hld_rss, docs_hld_extractor, docs_hld_resolver, docs_hld_writer, docs_hld_sqlite, docs_hld_fts, docs_hld_snapshot, docs_hld_news_feeds, docs_hld_llm_api [EXTRACTED 1.00]

## Communities (49 total, 25 thin omitted)

### Community 0 - "GraphStore"
Cohesion: 0.14
Nodes (10): GraphStore, Conversation, Event, IngestionJob, Message, get_event_detail(), clean_test_tables(), test_article_deduplication() (+2 more)

### Community 1 - "models.py"
Cohesion: 0.05
Nodes (20): 3. End-to-End Pipeline Review (Stage by Stage), Stage 5: Graph Persistence, Relations & Batching (`server/ingestion/writer.py`, `server/database.py`, `server/kuzu_store.py`), Stage 6: Query Engine, Retrieval, Synthesis & Frontend (`server/query/*`, `index.html`, `chat.html`), Stage 7: Legacy Drift, Packaging & Test Suite, Lever 5: Query & Graph RAG Cost Controls (`server/query/`), Citation, EntityType, GraphLink (+12 more)

### Community 3 - "GraphStore (server.database)"
Cohesion: 0.06
Nodes (43): Graph Chat Workspace (chat.html), CONVERSATIONS table, LLMExtractor, SQLite FTS5 Indexes, 3D Knowledge Graph Visualizer (index.html), INGESTION_JOBS table, LLM Provider (MiniMax-M3 / Anthropic API), MESSAGES table (+35 more)

### Community 4 - "DriftForge Implementation Plan"
Cohesion: 0.13
Nodes (21): Apple Touch Icon, Graph Chat Workspace HTML, DriftForge Docker Compose, DriftForge Favicon, Graph Chat Query Flow, Highlight URL Parameter Deep Link Flow, DriftForge Implementation Plan, Implementation Phase 10 — Production Hardening (+13 more)

### Community 5 - "cf_log_shipper.py"
Cohesion: 0.14
Nodes (15): alert_new_ip(), edge_to_city(), ensure_log_group(), is_bot(), lambda_handler(), load_known_ips(), parse_line(), save_known_ips() (+7 more)

### Community 6 - "resolver.py"
Cohesion: 0.14
Nodes (8): 1. Executive Summary & Production Readiness Verdict, 4. Prioritized Remediation Roadmap, DriftForge — Production-Grade End-to-End Code Review, Stage 4: Entity Resolution & Deduplication (`server/ingestion/resolver.py`), EntityResolver, slugify(), test_entity_resolver_aliases(), test_slugify()

### Community 7 - "test_kuzu.py"
Cohesion: 0.13
Nodes (7): close_db_connection(), format_compact_triples(), format_deduplicated_sources(), cleanup_test_db(), kuzu_temp_engine(), test_format_compact_triples(), test_format_deduplicated_sources()

### Community 8 - "app.py"
Cohesion: 0.13
Nodes (8): health_check(), lifespan(), serve_chat(), serve_graph_json(), serve_root(), serve_version_json(), HealthResponse, shutdown_scheduler()

### Community 9 - "DriftForge — Project Run & Execution Guide"
Cohesion: 0.10
Nodes (20): 1. Build and Run Container, 1. Clone & Enter Project Directory, 2. Check Container Logs & Health, 2. Create and Activate Virtual Environment, 3. Install Required Dependencies, 3. Stop or Restart Container, 4. Configure Environment Variables, 🌐 Application URLs (+12 more)

### Community 10 - "test_scraper.py"
Cohesion: 0.12
Nodes (11): 2. Verification of the 13 Reported Issues, _fetch_domain(), _parse_gnews_date(), _resolve_gnews_url(), test_discover_gnews_articles_mocked(), test_gnews_date_parsing_iso(), test_gnews_redirect_resolution(), test_newspaper_installed_and_scrapes_text() (+3 more)

### Community 12 - "CLAIMS table"
Cohesion: 0.28
Nodes (9): ARTICLES table, CLAIMS table, ENTITIES table, ENTITY_EVENT_LINKS table, EVENTS table, RELATIONSHIPS table, Claim Pydantic Model, Event Pydantic Model (+1 more)

### Community 13 - "LLMExtractor"
Cohesion: 0.13
Nodes (8): Stage 3: LLM Extraction & Chunk Merging (`server/ingestion/extractor.py`), LLMExtractor, _merge_entity_into_map(), _safe_int(), test_extractor_pauses_immediately_on_minimax_5h_limit(), test_batch_extraction_and_merging(), test_non_number_article_index_handled(), test_thinking_block_handling()

### Community 14 - "sources.py"
Cohesion: 0.13
Nodes (12): Stage 2: Source Discovery & Scraping (`server/ingestion/sources.py`, `server/ingestion/pipeline.py`), compute_sha256(), detect_publisher(), normalize_url(), parse_entry_timestamp(), scrape_article_body(), scrape_articles_parallel(), _worker() (+4 more)

### Community 32 - "Article"
Cohesion: 0.20
Nodes (8): discover_gnews_articles(), RSSConnector, Article, utc_now_iso(), test_discover_articles_interleaving(), mock_discover_gnews(), mock_fetch_feed(), test_extractor_offset_remapping()

### Community 33 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 34 - "Project Implementation Plan: Knowledge Graph & Intelligence Platform"
Cohesion: 0.29
Nodes (6): 1. System Architecture, 2. Core Modules & Responsibilities, 3. Detailed Development Schedule (Sept 1, 2026 – Oct 12, 2026), 4. Verification & Testing Checklist, Executive Summary, Project Implementation Plan: Knowledge Graph & Intelligence Platform

### Community 35 - "ingestion.py"
Cohesion: 0.09
Nodes (14): Stage 1: Scheduling, Triggers & Concurrency (`server/scheduler.py`, `server/routes/ingestion.py`), _to_iso(), IngestionPipeline, IngestRequest, IngestResponse, get_ingestion_history(), get_ingestion_pause_status(), pause_ingestion() (+6 more)

### Community 36 - "KuzuGraphEngine"
Cohesion: 0.11
Nodes (3): init_db(), seed_from_graph_json_if_empty(), KuzuGraphEngine

### Community 39 - "get_db"
Cohesion: 0.16
Nodes (8): _as_json_dict(), _as_json_list(), _escape_like(), get_db(), _serialize_row(), search_entities(), test_batched_writer_populates_entity_event_links_and_dedups_claims(), test_entity_crud_and_search()

### Community 41 - ".persist_extraction"
Cohesion: 0.17
Nodes (5): GraphWriter, Claim, Entity, Relationship, test_relationship_and_subgraph()

### Community 42 - "rate_limit.py"
Cohesion: 0.12
Nodes (8): _extract_error_code(), _extract_retry_after_seconds(), IngestionPausedError, inspect_rate_limit_error(), RateLimitInspection, MockMiniMaxFiveHourError, create(), test_inspect_rate_limit_detects_minimax_5h()

### Community 43 - "graph.py"
Cohesion: 0.16
Nodes (4): GraphResponse, get_entity_detail(), get_graph(), get_subgraph()

### Community 45 - "migrate_sqlite_to_postgres.py"
Cohesion: 0.33
Nodes (3): _loads(), main(), migrate()

### Community 46 - "2. High-Impact Cost Reduction Levers"
Cohesion: 0.22
Nodes (8): 1. Current Cost Drivers (Baseline Analysis), 2. High-Impact Cost Reduction Levers, 3. Recommended Rollout Order (Highest ROI First), DriftForge — Smart Cost Reduction & Token Optimization Strategy, Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss), Lever 2: Tiered / Hybrid Extraction (NLP Pre-Filter + Small Model Routing) (Est. 30%–50% Savings), Lever 3: Prompt & Payload Compression (Est. 20%–30% Token Reduction per Call), Lever 4: Smart Scheduling & Activity-Aware Ingestion (Est. 25%–50% Idle Savings)

## Knowledge Gaps
- **31 isolated node(s):** `Claim Pydantic Model`, `Event Pydantic Model`, `Relationship Pydantic Model`, `QueryRequest`, `QueryResponse` (+26 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 271 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **25 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `GraphStore` connect `GraphStore` to `Article`, `models.py`, `.perform_research`, `ingestion.py`, `KuzuGraphEngine`, `resolver.py`, `get_db`, `app.py`, `database.py`, `.persist_extraction`, `graph.py`, `test_rate_limit.py`, `LLMExtractor`, `.upsert_article`?**
  _High betweenness centrality (0.188) - this node is a cross-community bridge._
- **Are the 39 inferred relationships involving `GraphStore` (e.g. with `DriftForge — Production-Grade End-to-End Code Review` and `KuzuGraphEngine`) actually correct?**
  _`GraphStore` has 39 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Claim Pydantic Model`, `Event Pydantic Model`, `Relationship Pydantic Model` to the rest of the system?**
  _31 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `GraphStore` be split into smaller, more focused modules?**
  _Cohesion score 0.14333333333333334 - nodes in this community are weakly interconnected._
- **Why does `3D Knowledge Graph Visualizer (index.html)` connect `GraphStore (server.database)` to `cf_log_shipper.py`?**
  _High betweenness centrality (0.143) - this node is a cross-community bridge._
- **Are the 7 inferred relationships involving `Article` (e.g. with `Lever 1: Content & Near-Duplicate Pre-Filtering (Est. 20%–35% Savings, Zero Quality Loss)` and `GraphStore`) actually correct?**
  _`Article` has 7 INFERRED edges - model-reasoned connections that need verification._
- **Should `models.py` be split into smaller, more focused modules?**
  _Cohesion score 0.05325140809011777 - nodes in this community are weakly interconnected._