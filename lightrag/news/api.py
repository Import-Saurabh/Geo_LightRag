"""Decoupled Query API with sidecar date/source/category filtering, rich citations, and WebUI."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any, Callable, Literal, Optional

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request, Security
from fastapi.responses import FileResponse, RedirectResponse, Response
from fastapi.security import APIKeyHeader
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from lightrag.base import QueryParam
from lightrag.news.config import NewsConfig
from lightrag.news.sidecar import NewsSidecarStore, create_sidecar_store


logger = logging.getLogger(__name__)
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)
_RUNTIME_CONFIG_PLACEHOLDER = b"<!-- __LIGHTRAG_RUNTIME_CONFIG__ -->"


def _normalize_filter_bound(value: str | None, *, end_of_day: bool = False) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    if _DATE_ONLY_RE.match(stripped):
        suffix = "T23:59:59Z" if end_of_day else "T00:00:00Z"
        return f"{stripped}{suffix}"
    return stripped


def _attach_chunk_contents(
    references: list[dict[str, Any]], chunks: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Attach chunk text and prompt positions to references by reference_id."""
    ref_id_to_indices: dict[str, list[int]] = {}
    for index, chunk in enumerate(chunks):
        ref_id = str(chunk.get("reference_id") or "")
        if ref_id and chunk.get("content"):
            ref_id_to_indices.setdefault(ref_id, []).append(index)

    enriched: list[dict[str, Any]] = []
    for ref in references:
        ref_copy = dict(ref)
        if indices := ref_id_to_indices.get(str(ref.get("reference_id") or "")):
            ref_copy["content"] = [chunks[i]["content"] for i in indices]
            ref_copy["chunk_indices"] = indices
        enriched.append(ref_copy)
    return enriched


def _build_auth_dependency(
    api_key: str | None, *, use_lightrag_auth: bool = False
) -> Callable[..., Any]:
    if use_lightrag_auth:
        from lightrag.api.utils_api import get_combined_auth_dependency

        return get_combined_auth_dependency(api_key)

    async def _verify_api_key(
        provided_key: Optional[str] = Security(_API_KEY_HEADER),
    ) -> None:
        if not api_key:
            return
        if not provided_key or not secrets.compare_digest(provided_key, api_key):
            raise HTTPException(status_code=403, detail="Invalid API key.")

    return _verify_api_key


class _WebUIStaticFiles(StaticFiles):
    """Serves built LightRAG WebUI assets with runtime config injection."""

    def __init__(
        self,
        *args: Any,
        index_file: str = "index.html",
        blocked_html: tuple[str, ...] = (),
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.index_file = index_file
        self.blocked_html = {name.lower() for name in blocked_html}
        payload = json.dumps({"apiPrefix": "", "webuiPrefix": "/webui/"}).replace(
            "</", "<\\/"
        )
        self._config_script = (
            f"<script>window.__LIGHTRAG_CONFIG__ = {payload};</script>".encode("utf-8")
        )

    async def get_response(self, path: str, scope: Any) -> Response:
        if path.lower() in self.blocked_html:
            raise HTTPException(status_code=404, detail="Not Found")
        if path in ("", "."):
            path = self.index_file

        response = await super().get_response(path, scope)
        is_html = (
            path.endswith(".html")
            or path == ""
            or path.endswith("/")
            or getattr(response, "media_type", None) == "text/html"
        )
        if (
            is_html
            and getattr(response, "status_code", 0) == 200
            and isinstance(response, FileResponse)
        ):
            try:
                content = Path(response.path).read_bytes()
                if _RUNTIME_CONFIG_PLACEHOLDER in content:
                    response = Response(
                        content=content.replace(
                            _RUNTIME_CONFIG_PLACEHOLDER, self._config_script
                        ),
                        media_type="text/html",
                    )
            except OSError as exc:
                logger.warning("Failed to inject WebUI config: %s", exc)

        if is_html:
            response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        if path.endswith(".js"):
            response.headers["Content-Type"] = "application/javascript"
        elif path.endswith(".css"):
            response.headers["Content-Type"] = "text/css"
        return response


class NewsQueryRequest(BaseModel):
    """Query payload supporting date-range, outlet, and category filters via the sidecar."""

    query: str = Field(min_length=1, description="User query.")
    mode: Literal["local", "global", "hybrid", "naive", "mix", "bypass"] = Field(
        default="mix", description="LightRAG retrieval mode."
    )
    published_from: Optional[str] = Field(
        default=None,
        description="Inclusive lower publication date/timestamp bound (e.g. 2026-12-10 or 2026-12-10T00:00:00Z).",
    )
    published_to: Optional[str] = Field(
        default=None,
        description="Inclusive upper publication date/timestamp bound (e.g. 2026-12-16 or 2026-12-16T23:59:59Z).",
    )
    sources: Optional[list[str]] = Field(
        default=None,
        description="Optional list of news outlets to restrict retrieval to (e.g. ['Reuters', 'BBC News']).",
    )
    categories: Optional[list[str]] = Field(
        default=None,
        description="Optional list of article categories (e.g. ['world', 'business']).",
    )
    top_k: Optional[int] = Field(default=None, ge=1, le=500)
    chunk_top_k: Optional[int] = Field(default=None, ge=1, le=500)
    include_references: bool = Field(default=True)
    include_chunk_content: bool = Field(default=False)
    user_prompt: Optional[str] = Field(default=None)


class NewsReference(BaseModel):
    """Citation item enriched with sidecar newsroom metadata."""

    reference_id: str
    file_path: str
    doc_id: Optional[str] = None
    title: Optional[str] = None
    source_name: Optional[str] = None
    published_at: Optional[str] = None
    url: Optional[str] = None
    canonical_url: Optional[str] = None
    category: Optional[str] = None
    author: Optional[str] = None
    content: Optional[list[str]] = None
    chunk_indices: Optional[list[int]] = None


class NewsQueryResponse(BaseModel):
    """Query response with filtered document count and enriched citations."""

    response: str
    references: Optional[list[NewsReference]] = None
    matched_articles: Optional[int] = None
    response_time_seconds: float


class NewsArticleItem(BaseModel):
    """Serialized sidecar article metadata."""

    doc_id: str
    title: str
    source_name: str
    published_at: str
    url: str
    canonical_url: str
    category: str
    author: Optional[str] = None
    ingest_source: str
    lightrag_status: str


class NewsIngestRequest(BaseModel):
    """Payload accepted by ``POST /news/ingest`` from the separate worker process."""

    texts: list[str] = Field(min_length=1)
    doc_ids: list[str] = Field(min_length=1)
    file_paths: Optional[list[str]] = None
    update_doc_ids: list[str] = Field(default_factory=list)


class NewsIngestResponse(BaseModel):
    """Ack returned when a preprocessed news batch is queued for LightRAG indexing."""

    status: str
    queued: int


def create_news_query_routes(
    rag: Any,
    sidecar: NewsSidecarStore,
    *,
    api_key: str | None = None,
    use_lightrag_auth: bool = False,
) -> APIRouter:
    """Create FastAPI routes for news-filtered RAG queries and sidecar inspection."""
    router = APIRouter(prefix="/news", tags=["news"])
    auth_dep = _build_auth_dependency(api_key, use_lightrag_auth=use_lightrag_auth)

    @router.post(
        "/query",
        response_model=NewsQueryResponse,
        dependencies=[Depends(auth_dep)],
    )
    async def query_news(
        request: NewsQueryRequest, http_request: Request
    ) -> NewsQueryResponse:
        active_rag = (
            rag if rag is not None else getattr(http_request.app.state, "rag", None)
        )
        if active_rag is None:
            raise HTTPException(
                status_code=503, detail="LightRAG instance is not configured."
            )

        start = time.perf_counter()
        has_filters = any(
            [
                request.published_from,
                request.published_to,
                request.sources,
                request.categories,
            ]
        )

        doc_ids: list[str] | None = None
        matched_count: int | None = None
        if has_filters and request.mode != "bypass":
            doc_ids = await sidecar.filter_doc_ids(
                published_from=_normalize_filter_bound(
                    request.published_from, end_of_day=False
                ),
                published_to=_normalize_filter_bound(
                    request.published_to, end_of_day=True
                ),
                sources=request.sources,
                categories=request.categories,
                status="indexed",
                limit=1000,
            )
            matched_count = len(doc_ids)
            if not doc_ids:
                return NewsQueryResponse(
                    response="No indexed news articles match the requested filters.",
                    references=[] if request.include_references else None,
                    matched_articles=0,
                    response_time_seconds=round(time.perf_counter() - start, 3),
                )

        param_kwargs: dict[str, Any] = {
            "mode": request.mode,
            "stream": False,
            "doc_ids": doc_ids,
        }
        if request.top_k is not None:
            param_kwargs["top_k"] = request.top_k
        if request.chunk_top_k is not None:
            param_kwargs["chunk_top_k"] = request.chunk_top_k
        if request.user_prompt is not None:
            param_kwargs["user_prompt"] = request.user_prompt

        result = await active_rag.aquery_llm(
            request.query, param=QueryParam(**param_kwargs)
        )
        llm_response = result.get("llm_response", {})
        data = result.get("data", {})
        raw_refs = list(data.get("references") or [])
        chunks = list(data.get("chunks") or [])

        enriched_refs: list[NewsReference] | None = None
        if request.include_references:
            if request.include_chunk_content and raw_refs and chunks:
                raw_refs = _attach_chunk_contents(raw_refs, chunks)

            ref_doc_ids = [
                str(ref.get("file_path") or "").strip()
                for ref in raw_refs
                if ref.get("file_path")
            ]
            records = await sidecar.get_articles_by_doc_ids(ref_doc_ids)
            enriched_refs = []
            for ref in raw_refs:
                fp = str(ref.get("file_path") or "")
                rec = records.get(fp)
                enriched_refs.append(
                    NewsReference(
                        reference_id=str(ref.get("reference_id") or ""),
                        file_path=fp,
                        doc_id=rec.doc_id if rec else None,
                        title=rec.title if rec else None,
                        source_name=rec.source_name if rec else None,
                        published_at=rec.published_at if rec else None,
                        url=rec.url if rec else None,
                        canonical_url=rec.canonical_url if rec else None,
                        category=rec.category if rec else None,
                        author=rec.author if rec else None,
                        content=ref.get("content"),
                        chunk_indices=ref.get("chunk_indices"),
                    )
                )

        return NewsQueryResponse(
            response=str(llm_response.get("content") or ""),
            references=enriched_refs,
            matched_articles=matched_count,
            response_time_seconds=round(time.perf_counter() - start, 3),
        )

    @router.get(
        "/articles",
        response_model=list[NewsArticleItem],
        dependencies=[Depends(auth_dep)],
    )
    async def list_news_articles(
        published_from: Optional[str] = Query(default=None),
        published_to: Optional[str] = Query(default=None),
        source: Optional[list[str]] = Query(default=None),
        category: Optional[list[str]] = Query(default=None),
        status: Optional[str] = Query(default=None),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> list[NewsArticleItem]:
        rows = await sidecar.list_articles(
            published_from=_normalize_filter_bound(published_from, end_of_day=False),
            published_to=_normalize_filter_bound(published_to, end_of_day=True),
            sources=source,
            categories=category,
            status=status,
            limit=limit,
            offset=offset,
        )
        return [
            NewsArticleItem(
                doc_id=r.doc_id,
                title=r.title,
                source_name=r.source_name,
                published_at=r.published_at,
                url=r.url,
                canonical_url=r.canonical_url,
                category=r.category,
                author=r.author,
                ingest_source=r.ingest_source,
                lightrag_status=r.lightrag_status,
            )
            for r in rows
        ]

    @router.get("/sources", dependencies=[Depends(auth_dep)])
    async def get_news_sources() -> dict[str, Any]:
        stats = await sidecar.get_stats()
        checkpoints = await sidecar.list_checkpoints()
        return {
            "stats": stats,
            "checkpoints": [
                {
                    "feed_key": cp.feed_key,
                    "feed_type": cp.feed_type,
                    "last_polled_at": cp.last_polled_at,
                    "last_success_at": cp.last_success_at,
                    "last_published_at": cp.last_published_at,
                    "consecutive_failures": cp.consecutive_failures,
                    "last_error": cp.last_error,
                }
                for cp in checkpoints
            ],
        }

    @router.post(
        "/ingest",
        response_model=NewsIngestResponse,
        status_code=202,
        dependencies=[Depends(auth_dep)],
    )
    async def ingest_news_batch(
        request: NewsIngestRequest, http_request: Request
    ) -> NewsIngestResponse:
        if len(request.texts) != len(request.doc_ids):
            raise HTTPException(
                status_code=422, detail="texts and doc_ids must have equal length."
            )
        active_rag = (
            rag if rag is not None else getattr(http_request.app.state, "rag", None)
        )
        if active_rag is None:
            raise HTTPException(
                status_code=503, detail="LightRAG instance is not configured."
            )

        ingest_queue: asyncio.Queue[Any] | None = getattr(
            http_request.app.state, "ingest_queue", None
        )
        file_paths = request.file_paths or request.doc_ids
        payload = (
            list(request.texts),
            list(request.doc_ids),
            list(file_paths),
            list(request.update_doc_ids),
        )
        if ingest_queue is not None:
            await ingest_queue.put(payload)
            return NewsIngestResponse(status="queued", queued=len(request.doc_ids))

        for doc_id in request.update_doc_ids:
            if hasattr(active_rag, "adelete_by_doc_id"):
                await active_rag.adelete_by_doc_id(doc_id)
        await active_rag.ainsert(
            payload[0], ids=payload[1], file_paths=payload[2]
        )
        return NewsIngestResponse(status="indexed", queued=len(request.doc_ids))

    @router.post("/retry_failed", dependencies=[Depends(auth_dep)])
    async def retry_failed_news(
        http_request: Request, limit: int = Query(default=50, ge=1, le=500)
    ) -> dict[str, Any]:
        """Re-queue any failed sidecar news articles into LightRAG."""
        ingest_queue: asyncio.Queue[Any] | None = getattr(
            http_request.app.state, "ingest_queue", None
        )
        if ingest_queue is None:
            raise HTTPException(status_code=503, detail="Ingest queue is not active.")
        from lightrag.news.cleaner import format_article_for_lightrag
        from lightrag.news.models import NewsArticle

        candidates = await sidecar.get_retry_candidates(
            statuses=("failed",), limit=limit
        )
        queued = 0
        for rec in candidates:
            article = NewsArticle(
                doc_id=rec.doc_id,
                title=rec.title,
                published_at=rec.published_at,
                source_name=rec.source_name,
                author=rec.author,
                url=rec.url,
                canonical_url=rec.canonical_url,
                body_text=rec.body_text,
                summary=rec.summary,
                category=rec.category,
                content_hash=rec.content_hash,
                ingest_source=rec.ingest_source,  # type: ignore[arg-type]
                fetched_at=rec.fetched_at,
                metadata=rec.metadata,
            )
            await sidecar.mark_status(rec.doc_id, "pending")
            await ingest_queue.put(
                ([format_article_for_lightrag(article)], [rec.doc_id], [rec.doc_id], [])
            )
            queued += 1
        return {"status": "queued", "queued": queued}

    @router.get("/resolve_links", dependencies=[Depends(auth_dep)])
    async def resolve_article_links(
        ids: str = Query(default="", description="Comma-separated news doc_ids."),
    ) -> dict[str, dict[str, str]]:
        """Resolve ``news-...`` document IDs to article title, source, date, and URL."""
        doc_ids = [item.strip() for item in ids.split(",") if item.strip()][:100]
        if not doc_ids:
            return {}
        records = await sidecar.get_articles_by_doc_ids(doc_ids)
        return {
            doc_id: {
                "title": rec.title,
                "url": rec.canonical_url or rec.url,
                "source_name": rec.source_name,
                "published_at": rec.published_at,
            }
            for doc_id, rec in records.items()
        }

    @router.get("/health")
    async def news_health() -> dict[str, Any]:
        stats = await sidecar.get_stats()
        checkpoints = await sidecar.list_checkpoints()
        return {
            "status": "ok",
            "articles": stats.get("total", 0),
            "indexed": stats.get("by_status", {}).get("indexed", 0),
            "checkpoints": len(checkpoints),
        }

    return router


def _mount_core_and_webui(
    app: FastAPI,
    rag: Any,
    *,
    api_key: str | None = None,
) -> tuple[bool, bool]:
    """Mount LightRAG Graph, Query, Document routes and compiled WebUI assets."""
    from lightrag import __version__ as core_version
    from lightrag.api import __api_version__
    from lightrag.api.config import initialize_config, parse_args

    initialize_config(args=parse_args([]))

    from lightrag.api.auth import auth_handler
    from lightrag.api.routers.document_routes import (
        DocumentManager,
        create_document_routes,
    )
    from lightrag.api.routers.graph_routes import create_graph_routes
    from lightrag.api.routers.query_routes import create_query_routes
    from lightrag.api.routers.ui_customization_routes import (
        create_ui_customization_routes,
    )
    from lightrag.api.ui_customization import resolve_ui_customization_snapshot

    input_dir = os.getenv("INPUT_DIR", "./inputs")
    doc_manager = DocumentManager(input_dir, workspace=getattr(rag, "workspace", ""))

    app.include_router(create_document_routes(rag, doc_manager, api_key))
    app.include_router(create_query_routes(rag, api_key, top_k=60))
    app.include_router(create_graph_routes(rag, api_key))

    ui_snapshot = resolve_ui_customization_snapshot(os.getenv("UI_TEMPLATES_DIR", ""))
    app.include_router(
        create_ui_customization_routes(
            ui_snapshot,
            os.getenv("WEBUI_TITLE", "LightRAG News KB"),
            os.getenv("WEBUI_DESCRIPTION", "News Knowledge Graph & Retrieval"),
        )
    )

    @app.get("/auth-status")
    async def get_auth_status() -> dict[str, Any]:
        guest_token = auth_handler.create_token(
            username="guest", role="guest", metadata={"auth_mode": "disabled"}
        )
        return {
            "auth_configured": False,
            "api_key_configured": bool(api_key),
            "access_token": guest_token,
            "token_type": "bearer",
            "auth_mode": "disabled",
            "message": "Authentication is disabled. Using guest access.",
            "core_version": core_version,
            "api_version": __api_version__,
            "webui_title": os.getenv("WEBUI_TITLE", "LightRAG News KB"),
            "webui_description": os.getenv(
                "WEBUI_DESCRIPTION", "News Knowledge Graph & Retrieval"
            ),
            "ai_content_notice_enabled": False,
        }

    webui_dir = Path(__file__).resolve().parents[1] / "api" / "webui"
    webui_available = (webui_dir / "index.html").is_file()
    workspace_available = (webui_dir / "workspace.html").is_file()

    if webui_available:
        app.mount(
            "/webui",
            _WebUIStaticFiles(
                directory=webui_dir,
                html=True,
                check_dir=True,
                index_file="index.html",
                blocked_html=("workspace.html",),
            ),
            name="webui",
        )
    if workspace_available:
        app.mount(
            "/workspace",
            _WebUIStaticFiles(
                directory=webui_dir,
                html=True,
                check_dir=True,
                index_file="workspace.html",
                blocked_html=("index.html",),
            ),
            name="workspace",
        )
    return webui_available, workspace_available


def create_news_app(
    *,
    rag: Any = None,
    sidecar: NewsSidecarStore | None = None,
    config: NewsConfig | None = None,
    api_key: str | None = None,
    include_webui: bool = False,
) -> FastAPI:
    """Build the News Query API app, optionally mounting LightRAG Graph UI & Chat WebUI."""
    cfg = config or NewsConfig.from_env()
    store = sidecar or create_sidecar_store(cfg.sidecar_dsn)
    owns_sidecar = sidecar is None
    owns_rag = False

    if rag is None and include_webui:
        from lightrag.news.pipeline import create_news_lightrag

        rag = create_news_lightrag(
            working_dir=os.getenv("WORKING_DIR", "./rag_storage"),
            news_config=cfg,
        )
        owns_rag = True

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        nonlocal rag, owns_rag
        await store.initialize()
        if rag is None and os.getenv("LIGHTRAG_NEWS_LAZY_RAG", "").lower() != "true":
            from lightrag.news.pipeline import create_news_lightrag

            rag = create_news_lightrag(
                working_dir=os.getenv("WORKING_DIR", "./rag_storage"),
                news_config=cfg,
            )
            owns_rag = True
        if owns_rag and rag is not None:
            await rag.initialize_storages()
        app.state.rag = rag
        app.state.background_tasks = set()

        ingest_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=128)
        app.state.ingest_queue = ingest_queue

        async def _ingest_consumer() -> None:
            from lightrag.exceptions import PipelineReservationConflictError

            while True:
                texts, doc_ids, file_paths, update_ids = await ingest_queue.get()
                try:
                    if app.state.rag is None:
                        continue
                    for attempt in range(5):
                        try:
                            for doc_id in update_ids:
                                if hasattr(app.state.rag, "adelete_by_doc_id"):
                                    await app.state.rag.adelete_by_doc_id(doc_id)
                            await app.state.rag.ainsert(
                                texts, ids=doc_ids, file_paths=file_paths
                            )
                            break
                        except PipelineReservationConflictError:
                            if attempt == 4:
                                raise
                            await asyncio.sleep(3.0)
                    for doc_id in doc_ids:
                        await store.mark_status(doc_id, "indexed")
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.exception("Background news ingest failed: %s", exc)
                    for doc_id in doc_ids:
                        await store.mark_status(
                            doc_id, "failed", error_message=str(exc)
                        )
                finally:
                    ingest_queue.task_done()

        consumer_task = asyncio.create_task(_ingest_consumer())
        try:
            yield
        finally:
            consumer_task.cancel()
            with suppress(asyncio.CancelledError):
                await consumer_task
            if owns_rag and rag is not None:
                await rag.finalize_storages()
            if owns_sidecar:
                await store.close()

    app = FastAPI(title="LightRAG News Query API", lifespan=lifespan)

    webui_available = False
    workspace_available = False
    if include_webui and rag is not None:
        webui_available, workspace_available = _mount_core_and_webui(
            app, rag, api_key=api_key
        )

    @app.get("/", include_in_schema=False)
    async def root_redirect() -> RedirectResponse:
        return RedirectResponse(url="/webui/" if webui_available else "/docs")

    @app.get("/health")
    async def root_health() -> dict[str, Any]:
        from lightrag import __version__ as core_version
        from lightrag.api import __api_version__

        stats = await store.get_stats()
        active_rag = app.state.rag
        llm_model = os.getenv("LLM_MODEL", "minimaxai/minimax-m3.1-flash")
        embed_model = os.getenv("EMBEDDING_MODEL", "nvidia/nemotron-3.5-embed-1b")
        return {
            "status": "healthy",
            "service": "lightrag-news-api",
            "auth_mode": "disabled",
            "core_version": core_version,
            "api_version": __api_version__,
            "webui_available": webui_available,
            "workspace_available": workspace_available,
            "api_docs_available": True,
            "pipeline_busy": False,
            "pipeline_active": False,
            "rag_ready": active_rag is not None,
            "llm_model": llm_model,
            "embedding_model": embed_model,
            "rpm_limit": int(os.getenv("LIGHTRAG_RPM_LIMIT", "36") or "36"),
            "articles": stats.get("total", 0),
            "indexed": stats.get("by_status", {}).get("indexed", 0),
            "working_directory": os.getenv("WORKING_DIR", "./rag_storage"),
            "input_directory": os.getenv("INPUT_DIR", "./inputs"),
            "configuration": {
                "llm_binding": os.getenv("LLM_BINDING", "openai"),
                "llm_binding_host": os.getenv(
                    "LLM_BINDING_HOST", "https://integrate.api.nvidia.com/v1"
                ),
                "llm_model": llm_model,
                "embedding_binding": os.getenv("EMBEDDING_BINDING", "nvidia_openai"),
                "embedding_binding_host": os.getenv(
                    "EMBEDDING_BINDING_HOST", "https://integrate.api.nvidia.com/v1"
                ),
                "embedding_model": embed_model,
                "kv_storage": getattr(active_rag, "kv_storage", "JsonKVStorage"),
                "doc_status_storage": getattr(
                    active_rag, "doc_status_storage", "JsonDocStatusStorage"
                ),
                "graph_storage": getattr(active_rag, "graph_storage", "NetworkXStorage"),
                "vector_storage": getattr(
                    active_rag, "vector_storage", "NanoVectorDBStorage"
                ),
                "workspace": getattr(active_rag, "workspace", "") or "default",
                "enable_llm_cache": True,
                "enable_llm_cache_for_extract": True,
                "max_graph_nodes": int(os.getenv("MAX_GRAPH_NODES", "1000") or "1000"),
                "enable_rerank": False,
            },
        }

    app.include_router(create_news_query_routes(rag, store, api_key=api_key))
    return app


def main() -> int:
    """Run the decoupled News Query API + LightRAG Graph/Chat WebUI via Uvicorn."""
    import uvicorn

    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "9621"))
    uvicorn.run(create_news_app(include_webui=True), host=host, port=port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
