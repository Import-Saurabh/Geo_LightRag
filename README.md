<div align="center">

<div style="margin: 20px 0;">
  <img src="./assets/logo.png" width="120" height="120" alt="Geo_LightRag Logo" style="border-radius: 20px; box-shadow: 0 8px 32px rgba(0, 217, 255, 0.3);">
</div>

# 🌐 Geo_LightRag: Geopolitical & Global News Knowledge-Graph RAG

<p>
</p>
<div align="center">
  <div style="width: 100%; height: 2px; margin: 20px 0; background: linear-gradient(90deg, transparent, #00d9ff, transparent);"></div>
</div>

<div align="center">
  <div style="background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); border-radius: 15px; padding: 25px; text-align: center;">
    <p>
      <a href="https://github.com/Import-Saurabh/Geo_LightRag"><img src="https://img.shields.io/badge/🔥Project-Geo__LightRag-00d9ff?style=for-the-badge&logo=github&logoColor=white&labelColor=1a1a2e"></a>
      <a href="https://github.com/Import-Saurabh/Geo_LightRag/stargazers"><img src="https://img.shields.io/github/stars/Import-Saurabh/Geo_LightRag?color=00d9ff&style=for-the-badge&logo=star&logoColor=white&labelColor=1a1a2e" /></a>
      <img src="https://img.shields.io/badge/🐍Python-3.11+-4ecdc4?style=for-the-badge&logo=python&logoColor=white&labelColor=1a1a2e">
      <a href="https://arxiv.org/abs/2410.05779"><img src="https://img.shields.io/badge/📄Core%20Paper-arXiv%202410.05779-ff6b6b?style=for-the-badge&logo=arxiv&logoColor=white&labelColor=1a1a2e"></a>
    </p>
  </div>
</div>

</div>

<div align="center" style="margin: 30px 0;">
    <img src="./README.assets/geo_lightrag_architecture.png" width="850" alt="Geo_LightRag Architecture Diagram">
</div>

---

## About Geo_LightRag

### Adding a Geopolitical & News Intelligence Layer on Top of LightRAG

**Geo_LightRag** transforms the core graph-based Retrieval-Augmented Generation engine of LightRAG into a continuously updated **geopolitical and global news knowledge base**. Rather than rewriting core graph indexing or dual-level traversal (`ainsert`, `aquery`, vector/graph stores), **Geo_LightRag** wraps it with a dedicated news preprocessing, deduplication, metadata sidecar, NER filtering, and citation-resolution layer (`lightrag/news/`):

1. **Unified 16+ Newsroom Ingestion (`lightrag/news/sources.py`, `lightrag/news/config.py`)**:
   - Polls **12 global RSS/RDF feeds** (`BBC World`, `NPR`, `The Guardian`, `Al Jazeera`, `Deutsche Welle`, `France 24`, `The New York Times World`, `Euronews`, `The Moscow Times`, `The Times of India`, `Business Insider`, `Tehran Times`) alongside **4 GNews monitored domains** (`washingtonpost.com`, `reuters.com`, `bloomberg.com`, `globaltimes.cn`).
   - Extracts full article bodies via `Newspaper4k` with an automatic `httpx` + `BeautifulSoup` fallback, legacy base64 Google News URL decoding, and configurable retries so partial scrapes do not pollute the graph.
2. **Boilerplate Stripping & Temporal/Source Context Injection (`lightrag/news/cleaner.py`)**:
   - Canonicalizes URLs (stripping tracking query parameters like `utm_*`, `fbclid`, `gclid`), normalizes publication timestamps to ISO-8601 UTC, and strips cookie banners, paywall teasers, navbars, and "related articles" noise.
   - Prepends an explicit header block (`Source: <Outlet> | Published: <UTC> | URL: <Canonical URL>` and `Headline: <Title>`) to every document so entity/relation extraction preserves outlet attribution and event timelines.
3. **Two-Stage Wire-Story Deduplication (`lightrag/news/dedup.py`)**:
   - **Exact deduplication**: Assigns deterministic `news-<sha256>` document IDs from canonical URLs and normalized content hashes so repeated polling never re-indexes unchanged articles.
   - **Near-duplicate wire-story suppression**: Checks incoming articles against a 72-hour sliding window (`LIGHTRAG_NEWS_DEDUP_WINDOW_HOURS`) using blended headline similarity, 2-gram text shingle Jaccard similarity, and optional embedding cosine similarity so syndicated wire pickups do not bloat the graph or waste LLM tokens.
4. **News-Domain NER & Dual-Key RPM Rate Limiting (`prompts/entity_type/news_entity_prompt.yml`, `lightrag/news/llm_provider.py`, `lightrag/news/rate_limit.py`)**:
   - Guides entity extraction specifically toward geopolitical news types — **`Person`**, **`Organization`**, **`Location`**, and **`Event`** — while filtering out noisy `Date` and `UNKNOWN` nodes (preserving temporal details inside event/relationship descriptions instead).
   - Provides independent async RPM rate limiters (`LIGHTRAG_RPM_LIMIT`, default `36`) for separate LLM (`LLM_BINDING_API_KEY`) and Embedding (`EMBEDDING_BINDING_API_KEY`) credentials (tested with NVIDIA NIM `minimaxai/minimax-m3.1-flash` and `nvidia/nemotron-3.5-embed-1b`).
5. **Sidecar Metadata Store & Filtered Queries (`lightrag/news/sidecar.py`, `lightrag/news/api.py`)**:
   - Persists structured article metadata (`doc_id`, `published_at`, `source_name`, `canonical_url`, `url`, `category`, scrape failure counts, and feed checkpoints) in SQLite (WAL mode) or PostgreSQL alongside the vector and graph stores.
   - Powers `POST /news/query` with reliable date-range (`published_from` / `published_to`), outlet (`sources`), and category filtering (`doc_ids` scoping), plus `GET /news/articles`, `GET /news/sources`, `POST /news/ingest`, `POST /news/retry_failed`, and `GET /news/resolve_links`.
6. **Decoupled Background Worker & Clickable WebUI Citations (`lightrag/news/worker.py`, `lightrag_webui/`)**:
   - Separates RSS/GNews/Newspaper4k polling (`python -m lightrag.news.worker`) from the FastAPI query + WebUI server (`python -m lightrag.news.api`) so scraping bursts and extraction retries never block user queries.
   - Enriches prompt reference lists and automatically resolves `news-[0-9a-f]{24}` reference IDs in WebUI chat answers into clickable external article links (`target="_blank"`).

### Features & Advantages

- **Deep Contextual Understanding:** Graph-structured indexing captures semantic dependencies across outlets and dates, preserving cross-article geopolitical context instead of isolated text fragments.
- **Dual-Level Retrieval Efficiency:** Combines entity-level (`local`), theme-level (`global`), combined (`hybrid`), chunk vector (`naive`), and unified (`mix`) retrieval without expensive community report rebuilding on every incoming news cycle.
- **Incremental Updates & Selective Deletion:** Supports deterministic document tracking, incremental graph updates, failed-article retries (`/news/retry_failed`), and clean document removal with KG rebuild.
- **Multiple Chunking & Parsing Engines:** Works with `Fixed-length (F)`, `Recursive character (R)`, `Vector semantic (V)`, `Paragraph semantic (P)`, and custom chunking alongside Native, MinerU, and Docling document parsers.
- **Pluggable Storage Backends:** Ships with local file-backed stores (`JsonKVStorage`, `NanoVectorDBStorage`, `NetworkXStorage`, `JsonDocStatusStorage`) plus SQLite sidecar (`news_sidecar.db`) for rapid local testing, and supports **PostgreSQL**, **Neo4j**, **Memgraph**, **Milvus**, **Qdrant**, **Redis**, and **MongoDB** for production deployments.

### Multimodal Capability Upgrades

The underlying engine integrates multimodal processing into the document pipeline and query flow for PDFs, Office documents, images, tables, and formulas, linking visual/tabular artifacts directly into the knowledge graph.

### Geo_LightRag API Server & News Endpoints

Run the unified FastAPI + WebUI server (`python -m lightrag.news.api`) to explore interactive Knowledge Graph visualization, upload documents, monitor feed ingestion, and chat with clickable source citations. For full core server documentation, see [Server Guide](./docs/LightRAG-API-Server.md).

![Geo_LightRag WebUI](./README.assets/iShot_2025-03-23_12.40.08.png)

Key **News Layer** endpoints exposed under `/news`:

| Endpoint | Method | Purpose |
|---|---|---|
| `/news/query` | `POST` | Query with `mode` (`mix`, `hybrid`, `local`, `global`, `naive`) + `published_from`, `published_to`, `sources`, `categories` filters |
| `/news/articles` | `GET` | Inspect indexed, pending, duplicate, or failed articles stored in the sidecar DB |
| `/news/sources` | `GET` | View configured RSS feeds, GNews domains, checkpoints, and per-outlet counts |
| `/news/ingest` | `POST` | Push raw/normalized articles into the background ingestion queue |
| `/news/retry_failed` | `POST` | Re-queue failed scrapes/extractions from the sidecar store |
| `/news/resolve_links` | `GET` | Resolve comma-separated `news-...` document IDs to article titles, outlets, timestamps, and URLs |
| `/news/health` | `GET` | Report active LLM/embedding models, RPM limiters, sidecar DSN, and queue health |

### Geo_LightRag Client CLI

The `lightrag` command (`lightrag-cli`) interacts with the running server over REST and prints structured JSON for scripting and automation:

```bash
export LIGHTRAG_URL="http://127.0.0.1:9621"
export LIGHTRAG_API_KEY="your-api-key"

lightrag status
lightrag query "What recent trade policy events were reported in Brussels?" --mode mix
lightrag documents upload ./docs/paper.pdf
```

See [ClientCLI.md](./docs/ClientCLI.md) for all commands and `lightrag_cli` Python usage.

---

## Installation

**💡 Using uv for Package Management**: This project uses [uv](https://docs.astral.sh/uv/) for fast and reliable Python package management. Install `uv` first: `curl -LsSf https://astral.sh/uv/install.sh | sh` (Unix/macOS) or `powershell -c "irm https://astral.sh/uv/install.ps1 | iex"` (Windows).

> **📦 Offline Deployment**: For offline or air-gapped environments, see the [Offline Deployment Guide](./docs/OfflineDeployment.md).

> [!WARNING]
> **Secure the server before you start it on a shared network.** `lightrag-server` binds to all interfaces (`HOST=0.0.0.0`) unless configured otherwise (`HOST=127.0.0.1`). Set `LIGHTRAG_API_KEY`, or configure `AUTH_ACCOUNTS` and `TOKEN_SECRET` (`openssl rand -hex 32`), before exposing endpoints publicly.

### Install from Source

**Prerequisites**

| Tool | Used for | How to install |
|---|---|---|
| `git` | Cloning the repository | Your system package manager |
| [uv](https://docs.astral.sh/uv/) | Virtual environment & Python dependencies (3.11+) | See the `uv` note above |
| [bun](https://bun.sh/docs/installation) | Building the WebUI | `curl -fsSL https://bun.sh/install \| bash` (Windows: `powershell -c "irm bun.sh/install.ps1 \| iex"`) |
| `make` | Optional shortcuts (`make dev`, `make env-*`) | Your system package manager |

**Step 1 — Clone the repository**

```bash
git clone https://github.com/Import-Saurabh/Geo_LightRag.git
cd Geo_LightRag
```

**Step 2 — Install Python dependencies**

```bash
# Core server + API + WebUI dependencies
uv sync --extra api

# Install news scraping dependencies (if not already present in the venv)
uv pip install newspaper4k lxml_html_clean gnews feedparser beautifulsoup4 python-dateutil aiosqlite

# Optional: full dev/test toolchain + all offline storage/LLM integrations
# uv sync --extra test --extra offline
```

Activate the virtual environment (`source .venv/bin/activate` on Linux/macOS, `.venv\Scripts\activate` on Windows).

**Step 3 — Build the WebUI**

```bash
cd lightrag_webui
bun install --frozen-lockfile
bun run build
cd ..
```

**Step 4 — Configure `.env`**

```bash
cp env.example .env
```

Edit `.env` with your LLM, embedding, and news pipeline settings (see [Minimum `.env` Changes](#minimum-env-changes) below), or run the setup wizard (`make env-base`).

**Step 5 — Run the Geo_LightRag API Server & News Ingestion Worker**

Start the API + WebUI server (`http://127.0.0.1:9621/webui/`):

```bash
python -m lightrag.news.api
```

In a second terminal, start the decoupled background news ingestion worker:

```bash
python -m lightrag.news.worker --server-url http://127.0.0.1:9621
```

Open `http://127.0.0.1:9621/webui` for the Knowledge Graph & Chat UI, or `http://127.0.0.1:9621/docs` for interactive Swagger API docs.

### Launch with Docker Compose

```bash
git clone https://github.com/Import-Saurabh/Geo_LightRag.git
cd Geo_LightRag
cp env.example .env  # edit it first: see "Minimum .env Changes" below
docker compose up
```

### Minimum `.env` Changes

`env.example` works out of the box with local file storage and the SQLite news sidecar (`./rag_storage/news_sidecar.db`). Configure your LLM and embedding provider keys before starting:

| Variable | What to do |
|---|---|
| `LLM_BINDING` / `LLM_BINDING_HOST` | OpenAI-compatible binding (e.g., `openai` and `https://integrate.api.nvidia.com/v1`) |
| `LLM_MODEL` | Extraction & chat model (e.g., `minimaxai/minimax-m3.1-flash`) |
| `LLM_BINDING_API_KEY` | **Required.** API key for LLM calls (can use a dedicated key separate from embeddings to maximize RPM headroom) |
| `EMBEDDING_BINDING` / `EMBEDDING_BINDING_HOST` | Embedding provider (`nvidia_openai` / `openai`, host endpoint) |
| `EMBEDDING_MODEL` / `EMBEDDING_DIM` | Embedding model & exact dimension (e.g., `nvidia/nemotron-3.5-embed-1b`, `EMBEDDING_DIM=2048`) |
| `EMBEDDING_BINDING_API_KEY` | **Required.** Separate API key recommended for embedding calls |
| `ENTITY_TYPE_PROMPT_FILE` | Set to `news_entity_prompt.yml` to enforce `Person`, `Organization`, `Location`, `Event` extraction without `Date`/`UNKNOWN` |
| `LIGHTRAG_RPM_LIMIT` | Async RPM budget per API key (e.g., `36` for a 40 RPM provider tier) |
| `LIGHTRAG_NEWS_SIDECAR_DSN` | SQLite path (`sqlite:///./rag_storage/news_sidecar.db`) or `postgresql://...` DSN |

> **Settle the embedding model before your first upload.** Changing it later requires re-embedding existing vectors with `lightrag-rebuild-vdb` (see [Embedding Models](#embedding-models)).

### Create `.env` File With Setup Tool

```bash
make env-base            # Required first step: LLM, embedding, reranker
make env-storage         # Optional: storage backends and database services
make env-server          # Optional: server port, auth, and SSL
make env-security-check  # Optional: audit the current .env for security risks
```

See [docs/InteractiveSetup.md](./docs/InteractiveSetup.md) for full details.

### Optional: spaCy Models & libcairo

- **spaCy models (docx `smart_heading`)**: `lightrag-download-cache --spacy-install`
- **libcairo (SVG rasterization in markdown/textpack)**: install `libcairo2` (Debian/Ubuntu), `cairo` (RHEL/macOS), or GTK3 runtime (Windows).

---

## Key Configuration Guide

### Selecting LLM Models

Core graph indexing and retrieval use four configurable model roles:

- **Extraction LLM (`EXTRACT`)**: Runs on every text chunk; use a fast **non-thinking** model with `ENTITY_EXTRACTION_USE_JSON=true` and `MAX_GLEANING=0` for high-throughput news ingestion.
- **Query LLM (`QUERY`)**: Synthesizes final answers from retrieved entities, relations, and article chunks.
- **Keyword LLM (`KEYWORD`)**: Extracts high-level and low-level query keys with low latency.
- **VLM (`VLM`)**: Optional multimodal vision model for documents containing images/charts.

See [RoleSpecificLLMConfiguration.md](./docs/RoleSpecificLLMConfiguration.md).

### Selecting Query Modes

Five retrieval modes are supported:

- **`local`**: Entity-focused retrieval around specific people, organizations, or places.
- **`global`**: Cross-document thematic and geopolitical relationship reasoning.
- **`hybrid`**: Combines `local` and `global` graph retrieval.
- **`naive`**: Vector similarity directly over original article chunks.
- **`mix`** *(recommended default)*: Integrates knowledge graph traversal (`local` + `global`) with vector chunk retrieval (`naive`).

**Low-Latency Query Parameter Tips (for RPM-limited APIs):**

- Set `Query Mode` to `mix` (or `hybrid` for pure graph focus) with `KG Top K` around `20–40`, `Chunk Top K` around `10–20`, `Max Entity Tokens` ~`6000`, `Max Relation Tokens` ~`8000`, and `Max Total Tokens` ~`20000–30000`.
- Leave `Enable Rerank` off unless running a local/dedicated reranker, so query latency stays low and stays within your LLM/Embedding RPM budget.

### Embedding Models

Select an embedding model matching your multilingual coverage and `EMBEDDING_DIM` before indexing (e.g., `nvidia/nemotron-3.5-embed-1b` with `2048` dims, OpenAI `text-embedding-3-small`/`large`, or local `BAAI/bge-m3`). Switching embedding models later requires running `lightrag-rebuild-vdb`.

### Concurrency Optimization for Document Processing

Key environment variables to tune throughput within provider RPM limits:

```env
MAX_ASYNC_LLM=4
MAX_PARALLEL_INSERT=2
EMBEDDING_FUNC_MAX_ASYNC=8
EMBEDDING_BATCH_NUM=32
LIGHTRAG_RPM_LIMIT=36
```

### Selecting Backend Storage

- **Default local stack**: `JsonKVStorage`, `NanoVectorDBStorage`, `NetworkXStorage`, `JsonDocStatusStorage`, and SQLite sidecar (`news_sidecar.db`) — great for local development and evaluation.
- **Production stack**: **PostgreSQL** (`PG*` + `postgresql://...` for `LIGHTRAG_NEWS_SIDECAR_DSN`), or dedicated **Neo4j / Memgraph** (graph) and **Milvus / Qdrant** (vector). See [Storage Types Supported](./docs/LightRAG-API-Server.md#storage-types-supported).

### Resolving LLM & Embedding Timeouts

- **LLM Timeouts**: Adjust `LLM_TIMEOUT` / `EXTRACT_LLM_TIMEOUT` (effective execution budget is `2×` the configured seconds) and cap `OPENAI_LLM_MAX_TOKENS` (e.g., `8192`).
- **Embedding Timeouts**: Adjust `EMBEDDING_TIMEOUT`, `EMBEDDING_BATCH_NUM`, and `EMBEDDING_FUNC_MAX_ASYNC` so batch sizes match your embedding backend.

### WebUI Entries (`/webui` & `/workspace`)

- **`/webui`**: Full admin dashboard — document management, interactive Knowledge Graph explorer, query debugging panel, and citation-linked chat.
- **`/workspace`**: Clean chat-focused UI for everyday query users.

Control the root redirect with `LIGHTRAG_DEFAULT_UI` (`webui` or `workspace`) and configure protected auth via `AUTH_ACCOUNTS` + `TOKEN_SECRET`.

---

## Using Geo_LightRag As SDK

> ⚠️ For multi-process scraping and concurrent queries, run the FastAPI Server (`python -m lightrag.news.api`) together with the decoupled Worker (`python -m lightrag.news.worker`). Use the Python SDK directly for custom pipelines, embedded apps, or evaluation scripts.

```python
import asyncio
from lightrag.news import NewsConfig, NewsIngestionPipeline, create_news_lightrag, create_sidecar_store

async def main() -> None:
    cfg = NewsConfig.from_env()
    sidecar = create_sidecar_store(cfg.sidecar_dsn)
    await sidecar.initialize()

    rag = create_news_lightrag(working_dir="./rag_storage", news_config=cfg)
    await rag.initialize_storages()

    try:
        pipeline = await NewsIngestionPipeline.from_lightrag(rag, config=cfg, sidecar=sidecar)
        stats = await pipeline.poll_once()
        print("Ingested batch:", stats)
    finally:
        await rag.finalize_storages()
        await sidecar.close()

asyncio.run(main())
```

For lower-level core API details, see [docs/ProgramingWithCore.md](./docs/ProgramingWithCore.md) and `examples/`.

---

## 📚 Documentation and Tools

### Reference Documentation (`docs/`)

| Document | What it covers |
|---|---|
| [ExploreLightRAG.md](./docs/ExploreLightRAG.md) | Stepping from local file defaults to PostgreSQL, auth, role LLMs, reranking, and concurrency tuning |
| [InteractiveSetup.md](./docs/InteractiveSetup.md) | Using the `make env-*` setup wizard |
| [DockerDeployment.md](./docs/DockerDeployment.md) | Docker & Docker Compose deployment |
| [OfflineDeployment.md](./docs/OfflineDeployment.md) | Air-gapped installs and pre-cached tiktoken / spaCy assets |
| [LightRAG-API-Server.md](./docs/LightRAG-API-Server.md) | Core server startup, authentication, REST endpoints, and WebUI usage |
| [ClientCLI.md](./docs/ClientCLI.md) | The `lightrag` REST CLI client |
| [FileProcessingPipeline.md](./docs/FileProcessingPipeline.md) | Parser routing, multimodal extraction, and document status lifecycle |
| [RoleSpecificLLMConfiguration.md](./docs/RoleSpecificLLMConfiguration.md) | Per-role (`EXTRACT` / `QUERY` / `KEYWORD` / `VLM`) LLM setup |
| [ProgramingWithCore.md](./docs/ProgramingWithCore.md) | Python SDK usage and embedding model migration |

### Maintenance Tools (`lightrag/tools/`)

- **`rebuild_vdb.py`** (`lightrag-rebuild-vdb`): Rebuilds vector indexes from stored graph nodes/edges and `text_chunks` after changing embedding models.
- **`clear_storage.py`** (`lightrag-clear-storage`): Safely wipes all data storages of a workspace offline (preserving LLM cache).
- **`clean_llm_query_cache.py`** (`lightrag-clean-llmqc`): Clears query caches while retaining extraction caches.
- **`kg_integrity_repair.py`**: Audits and repairs recovery anchors across the knowledge graph.
- **`download_cache.py`**: Pre-downloads tiktoken encodings and spaCy models for offline environments.

---

## 📖 Citation & Acknowledgments

Special thanks to **Zirui Guo**, **Lianghao Xia**, **Yanhua Yu**, **Tu Ao**, and **Chao Huang** — the authors of the original **LightRAG** paper and open-source framework upon which **Geo_LightRag** builds its knowledge-graph indexing and dual-level retrieval core.

```bibtex
@article{guo2024lightrag,
  title={LightRAG: Simple and Fast Retrieval-Augmented Generation},
  author={Zirui Guo and Lianghao Xia and Yanhua Yu and Tu Ao and Chao Huang},
  year={2024},
  eprint={2410.05779},
  archivePrefix={arXiv},
  primaryClass={cs.IR}
}
```

---

<div align="center" style="background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); border-radius: 15px; padding: 30px; margin: 30px 0;">
  <div>
    <img src="https://user-images.githubusercontent.com/74038190/212284100-561aa473-3905-4a80-b561-0d28506553ee.gif" width="500">
  </div>
  <div style="margin-top: 20px;">
    <a href="https://github.com/Import-Saurabh/Geo_LightRag" style="text-decoration: none;">
      <img src="https://img.shields.io/badge/⭐%20Star%20on%20GitHub-1a1a2e?style=for-the-badge&logo=github&logoColor=white">
    </a>
    <a href="https://github.com/Import-Saurabh/Geo_LightRag/issues" style="text-decoration: none;">
      <img src="https://img.shields.io/badge/🐛%20Report%20Issues-ff6b6b?style=for-the-badge&logo=github&logoColor=white">
    </a>
    <a href="https://github.com/Import-Saurabh/Geo_LightRag/discussions" style="text-decoration: none;">
      <img src="https://img.shields.io/badge/💬%20Discussions-4ecdc4?style=for-the-badge&logo=github&logoColor=white">
    </a>
  </div>
</div>

<div align="center">
  <div style="width: 100%; max-width: 600px; margin: 20px auto; padding: 20px; background: linear-gradient(135deg, rgba(0, 217, 255, 0.1) 0%, rgba(0, 217, 255, 0.05) 100%); border-radius: 15px; border: 1px solid rgba(0, 217, 255, 0.2);">
    <div style="display: flex; justify-content: center; align-items: center; gap: 15px;">
      <span style="font-size: 24px;">⭐</span>
      <span style="color: #00d9ff; font-size: 18px;">Thank you for visiting Geo_LightRag!</span>
      <span style="font-size: 24px;">⭐</span>
    </div>
  </div>
</div>
