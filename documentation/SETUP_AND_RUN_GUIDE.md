# News Graph Intelligence Platform — Setup & Run Guide

This guide walks through setting up, configuring, running, and troubleshooting the **News Graph Intelligence Platform** natively or with Docker.

---

## 1. Prerequisites

| Requirement | Native Run | Docker Compose |
|---|---|---|
| **OS** | Windows 10/11, macOS, or Linux | Any OS with Docker Desktop / Engine |
| **Python** | Python **3.10+** (3.10 / 3.11 recommended) | Bundled in `Dockerfile` |
| **Database** | Zero-config embedded PostgreSQL (`pgserver`, installed via `requirements.txt`) **or** external PostgreSQL 15/16 | PostgreSQL 16 service included |
| **LLM API Key** | Free-tier **NVIDIA NIM** key (`nvapi-...`, 40 RPM) or Anthropic-compatible key | Same |
| **RAM** | 4 GB minimum (8 GB recommended) | 4 GB allocated |

---

## 2. Quick Start (Native Setup)

### Step 1: Clone & Enter the Repository
```bash
git clone https://github.com/Import-Saurabh/Knowledge_Graph.git
cd Knowledge_Graph
```

### Step 2: Create & Activate a Virtual Environment

- **Windows (PowerShell)**:
  ```powershell
  python -m venv .venv
  .venv\Scripts\Activate.ps1
  ```
- **Windows (CMD)**:
  ```cmd
  python -m venv .venv
  .venv\Scripts\activate.bat
  ```
- **macOS / Linux**:
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  ```

### Step 3: Install Dependencies
```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```
*(Optional, for development/testing extras)*:
```bash
pip install -r requirements-dev.txt
```

Verify core packages import cleanly:
```bash
python -c "import fastapi, psycopg, pgserver, kuzu, newspaper, gnews, httpx; print('Dependencies OK')"
```

### Step 4: Configure `.env`

Copy `.env.example` to `.env`:
- **Windows (PowerShell)**:
  ```powershell
  Copy-Item .env.example .env
  ```
- **macOS / Linux**:
  ```bash
  cp .env.example .env
  ```

Edit `.env` and insert your **NVIDIA NIM** API key (recommended free-tier setup, 40 RPM):

```env
# =============================================================================
# NVIDIA NIM (OpenAI-Compatible, 40 RPM Free Tier)
# =============================================================================
LLM_PROVIDER=openai
LLM_BASE_URL=https://integrate.api.nvidia.com/v1
LLM_API_KEY=nvapi-YOUR_KEY_HERE
LLM_MODEL=minimaxai/minimax-m3.1-flash

# Model & Latency Tuning
LLM_STREAM=true
LLM_MAX_TOKENS=16384
LLM_SYNTHESIS_MAX_TOKENS=2048
LLM_TEMPERATURE=0.6
EXTRACTION_TEMPERATURE=0.3
LLM_TOP_P=0.95
LLM_SEED=0
EXTRACTION_REASONING_EFFORT=none
SYNTHESIS_REASONING_EFFORT=none
LLM_TIMEOUT=120

# 40 RPM Rate Limiter & Graceful Retry Budget
LLM_RPM_LIMIT=38
LLM_MIN_INTERVAL_SECONDS=1.55
LLM_MAX_RETRIES=4
LLM_RETRY_BASE_DELAY=2.5
LLM_TRANSIENT_PAUSE_MINUTES=2
LLM_QUOTA_PAUSE_MINUTES=60

# Streaming Ingestion & 1-Minute Graph Refresh
EXTRACTOR_BATCH_SIZE=1
EXTRACTOR_MAX_CONCURRENCY=8
MAX_SCRAPE_WORKERS=20
MAX_ARTICLE_TEXT_CHARS=2400
MAX_PROCESS_PER_RUN=20
INGESTION_SCHEDULE_MINUTES=5
GRAPH_SNAPSHOT_INTERVAL_SECONDS=60

# Admin Security
ADMIN_API_KEY=newsgraph-admin-secret
```

> **Instant Demo Data (No Ingestion Required):** The repository includes a pre-populated compressed snapshot at `data/demo_seed.json.gz` (`1,868` entities, `2,903` relationships, `510` events, `258` extracted articles, and `1,086` claims). On first startup with an empty database, `init_db()` automatically loads this dataset (and syncs Kùzu) so Graph Chat and the 3D Knowledge Graph work immediately out of the box—even before setting up an LLM API key or running ingestion.

> **Database Note:** Leave `DATABASE_URL` commented out in `.env` for local development—the server automatically boots an isolated embedded PostgreSQL instance (`pgserver`) under `data/pgdata`. To use an external PostgreSQL server instead, set:
> ```env
> DATABASE_URL=postgresql://newsgraph:newsgraph@localhost:5432/newsgraph
> ```

> **Alternative Anthropic / MiniMax Provider:** If switching to an Anthropic-compatible endpoint, set `LLM_PROVIDER=anthropic`, `ANTHROPIC_BASE_URL=...`, `ANTHROPIC_API_KEY=...`, and `LLM_MODEL=...`.

---

## 3. Running the Application

### Option A: Native Uvicorn Server
```bash
python -m uvicorn server.app:app --host 127.0.0.1 --port 8080
```
*(Add `--reload` during active development.)*

### Option B: Docker Compose (App + PostgreSQL 16)
```bash
# 1. Ensure .env exists (set DATABASE_URL is overridden automatically by docker-compose.yml)
docker compose up --build -d

# 2. Follow logs
docker compose logs -f newsgraph

# 3. Stop containers
docker compose down
```

### Option C: Standalone Snapshot Script (`pipeline.py`)
To generate a one-off `graph.json` without starting the FastAPI server:
```bash
python pipeline.py
```

---

## 4. Accessing the Platform

Once running, open:

| Interface / Endpoint | URL | Purpose |
|---|---|---|
| **3D Knowledge Graph** | `http://127.0.0.1:8080` | Interactive WebGL 3D force-directed graph (auto-refreshes every 60s) |
| **Graph Chat** | `http://127.0.0.1:8080/chat` | Evidence-backed conversational Graph RAG with citations & 3D deep links |
| **API Docs (Swagger)** | `http://127.0.0.1:8080/docs` | Interactive OpenAPI schema & endpoint tester |
| **Health Check** | `http://127.0.0.1:8080/api/health` | Live DB health, entity/relationship/article counts |
| **Ingestion & Rate-Limit Status** | `http://127.0.0.1:8080/api/ingest/pause-status` | Pause state + live 40-RPM sliding-window telemetry |
| **Ingestion Job History** | `http://127.0.0.1:8080/api/ingest/status` | Per-run progress and article/entity stats |

---

## 5. Manual Ingestion & Admin Controls

All admin endpoints require `X-API-Key` or `Authorization: Bearer <ADMIN_API_KEY>` (query-string `?api_key=` is intentionally rejected).

- **Trigger Immediate Ingestion (PowerShell)**:
  ```powershell
  Invoke-RestMethod -Uri "http://127.0.0.1:8080/api/ingest" `
    -Method Post `
    -Headers @{"X-API-Key"="newsgraph-admin-secret"} `
    -Body '{"force": false, "background": true}' `
    -ContentType "application/json"
  ```
- **Trigger Immediate Ingestion (cURL)**:
  ```bash
  curl -X POST http://127.0.0.1:8080/api/ingest \
    -H "X-API-Key: newsgraph-admin-secret" \
    -H "Content-Type: application/json" \
    -d '{"force": false, "background": true}'
  ```
- **Pause / Resume Scheduled Ingestion**:
  ```bash
  curl -X POST http://127.0.0.1:8080/api/ingest/pause -H "X-API-Key: newsgraph-admin-secret"
  curl -X POST http://127.0.0.1:8080/api/ingest/resume -H "X-API-Key: newsgraph-admin-secret"
  ```

---

## 6. Running the Test Suite

All 76 unit and integration tests run offline using an isolated temporary `pgserver` database (`tests/conftest.py`) and mocked HTTP/LLM transports:

```bash
.venv/Scripts/python.exe -m pytest tests/ -v   # Windows
pytest tests/ -v                               # macOS / Linux (venv active)
```

---

## 7. Troubleshooting

| Issue | Cause & Resolution |
|---|---|
| **`401 Unauthorized` from LLM** | Verify `LLM_API_KEY` in `.env` starts with `nvapi-` and `LLM_PROVIDER=openai`. |
| **`429 Too Many Requests`** | Lower `LLM_RPM_LIMIT` (e.g. `34`) or `EXTRACTOR_MAX_CONCURRENCY` (e.g. `6`) in `.env`; the shared `RateLimiter` will automatically back off and resume. |
| **Kùzu file lock error when running CLI scripts** | Kùzu only allows one process to hold `data/kuzu_store` at a time. Stop the running Uvicorn server before running standalone scripts against `data/`, or set `USE_KUZU=false` in the CLI script. |
| **PostgreSQL WAL recovery message on Windows startup** | Happens after an abrupt terminal kill; `server/database.py` automatically runs `pg_ctl` WAL recovery and resets the `pgserver` cache (~20–30s on first restart). |
| **Chat returns generic overview instead of live wire** | Check the *"Force live RSS news discovery for this query"* toggle in `/chat` to force fresh Google News RSS + extraction even when local graph entities already exist. |
