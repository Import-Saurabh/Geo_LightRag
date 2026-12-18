"""News preprocessing & ingestion pipeline wrapping LightRAG."""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timezone
from typing import Any, Protocol, Sequence

import httpx

from lightrag import LightRAG
from lightrag.news.cleaner import format_article_for_lightrag, normalize_article
from lightrag.news.config import NewsConfig
from lightrag.news.dedup import NewsDeduplicator
from lightrag.news.models import (
    FeedCheckpoint,
    IngestionStats,
    NewsArticle,
    RawFeedItem,
)
from lightrag.news.sidecar import NewsSidecarStore, create_sidecar_store
from lightrag.news.sources import GNewsSource, NewspaperExtractor, RSSFeedSource


logger = logging.getLogger(__name__)


class LightRAGIndexer(Protocol):
    """Target sink for formatted news articles (in-process LightRAG or HTTP server)."""

    async def insert_batch(
        self,
        articles: Sequence[NewsArticle],
        formatted_texts: Sequence[str],
        *,
        update_doc_ids: Sequence[str] = (),
    ) -> None:
        """Index formatted news articles into LightRAG."""


class DirectLightRAGIndexer:
    """Indexes preprocessed articles directly via ``LightRAG.ainsert``."""

    def __init__(self, rag: LightRAG) -> None:
        self.rag = rag

    async def insert_batch(
        self,
        articles: Sequence[NewsArticle],
        formatted_texts: Sequence[str],
        *,
        update_doc_ids: Sequence[str] = (),
    ) -> None:
        for doc_id in update_doc_ids:
            if hasattr(self.rag, "adelete_by_doc_id"):
                await self.rag.adelete_by_doc_id(doc_id)

        ids = [article.doc_id for article in articles]
        file_paths = [article.doc_id for article in articles]
        await self.rag.ainsert(
            list(formatted_texts),
            ids=ids,
            file_paths=file_paths,
        )


class RemoteLightRAGIndexer:
    """Pushes preprocessed articles to a separate News Query API or LightRAG server."""

    def __init__(
        self,
        server_url: str,
        *,
        api_key: str | None = None,
        timeout_seconds: float = 60.0,
        ingest_path: str = "/news/ingest",
    ) -> None:
        self.server_url = server_url.rstrip("/")
        self.api_key = api_key
        self.timeout_seconds = timeout_seconds
        self.ingest_path = ingest_path if ingest_path.startswith("/") else f"/{ingest_path}"
        self.is_async_queue = self.ingest_path == "/news/ingest"

    async def insert_batch(
        self,
        articles: Sequence[NewsArticle],
        formatted_texts: Sequence[str],
        *,
        update_doc_ids: Sequence[str] = (),
    ) -> None:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key

        async with httpx.AsyncClient(
            timeout=self.timeout_seconds, headers=headers
        ) as client:
            if self.ingest_path == "/news/ingest":
                response = await client.post(
                    f"{self.server_url}{self.ingest_path}",
                    json={
                        "texts": list(formatted_texts),
                        "doc_ids": [article.doc_id for article in articles],
                        "file_paths": [article.doc_id for article in articles],
                        "update_doc_ids": list(update_doc_ids),
                    },
                )
                response.raise_for_status()
                return

            if update_doc_ids:
                await client.request(
                    "DELETE",
                    f"{self.server_url}/documents/delete_document",
                    json={"doc_ids": list(update_doc_ids), "delete_file": False},
                )

            response = await client.post(
                f"{self.server_url}{self.ingest_path}",
                json={
                    "texts": list(formatted_texts),
                    "file_sources": [article.doc_id for article in articles],
                },
            )
            response.raise_for_status()


def create_news_lightrag(
    *,
    working_dir: str = "./rag_storage",
    news_config: NewsConfig | None = None,
    addon_params: dict[str, Any] | None = None,
    **lightrag_kwargs: Any,
) -> LightRAG:
    """Construct a LightRAG instance configured with the news prompt profile and env bindings.

    Caller must still ``await rag.initialize_storages()`` before querying or inserting.
    """
    cfg = news_config or NewsConfig.from_env()
    merged_addon = dict(addon_params or {})
    merged_addon.setdefault("entity_type_prompt_file", cfg.news_prompt_file)
    kwargs = dict(lightrag_kwargs)

    if "llm_model_func" not in kwargs or "embedding_func" not in kwargs:
        from lightrag.news.llm_provider import build_env_llm_and_embedding

        env_llm, env_embed, _ = build_env_llm_and_embedding()
        kwargs.setdefault("llm_model_func", env_llm)
        kwargs.setdefault("embedding_func", env_embed)

    kwargs.setdefault(
        "llm_model_max_async",
        int(os.getenv("MAX_ASYNC_LLM", "1") or "1"),
    )
    kwargs.setdefault(
        "embedding_func_max_async",
        int(os.getenv("EMBEDDING_FUNC_MAX_ASYNC", "1") or "1"),
    )
    kwargs.setdefault(
        "max_parallel_insert",
        int(os.getenv("MAX_PARALLEL_INSERT", "1") or "1"),
    )
    return LightRAG(
        working_dir=working_dir,
        addon_params=merged_addon,
        **kwargs,
    )


class NewsIngestionPipeline:
    """Orchestrates normalization, boilerplate removal, dedup, sidecar sync, and LightRAG indexing."""

    def __init__(
        self,
        *,
        config: NewsConfig,
        sidecar: NewsSidecarStore,
        indexer: LightRAGIndexer,
        deduplicator: NewsDeduplicator | None = None,
        rss_source: RSSFeedSource | None = None,
        gnews_source: GNewsSource | None = None,
        extractor: NewspaperExtractor | None = None,
    ) -> None:
        self.config = config
        self.sidecar = sidecar
        self.indexer = indexer
        self.extractor = extractor or NewspaperExtractor(
            timeout_seconds=config.http_timeout_seconds,
            user_agent=config.user_agent,
            max_concurrency=config.max_concurrent_fetches,
        )
        self.deduplicator = deduplicator or NewsDeduplicator(
            sidecar,
            window_hours=config.dedup_window_hours,
            title_threshold=config.title_similarity_threshold,
            text_threshold=config.text_similarity_threshold,
            embedding_threshold=config.embedding_similarity_threshold,
            update_on_content_change=config.update_on_content_change,
        )
        self.rss_source = rss_source or RSSFeedSource(config, extractor=self.extractor)
        self.gnews_source = gnews_source or GNewsSource(config, extractor=self.extractor)

    @classmethod
    async def from_lightrag(
        cls,
        rag: LightRAG,
        config: NewsConfig | None = None,
        sidecar: NewsSidecarStore | None = None,
    ) -> NewsIngestionPipeline:
        """Create and initialize a pipeline attached to an initialized LightRAG instance."""
        cfg = config or NewsConfig.from_env()
        store = sidecar or create_sidecar_store(cfg.sidecar_dsn)
        await store.initialize()
        embedding_func = rag.embedding_func if cfg.use_embedding_dedup else None
        dedup = NewsDeduplicator(
            store,
            window_hours=cfg.dedup_window_hours,
            title_threshold=cfg.title_similarity_threshold,
            text_threshold=cfg.text_similarity_threshold,
            embedding_threshold=cfg.embedding_similarity_threshold,
            embedding_func=embedding_func,
            update_on_content_change=cfg.update_on_content_change,
        )
        return cls(
            config=cfg,
            sidecar=store,
            indexer=DirectLightRAGIndexer(rag),
            deduplicator=dedup,
        )

    async def ingest_raw_items(self, items: Sequence[RawFeedItem]) -> IngestionStats:
        """Normalize, deduplicate, record in sidecar, and index accepted articles."""
        stats = IngestionStats(fetched=len(items))
        accepted: list[tuple[NewsArticle, list[float] | None, bool]] = []
        in_flight: list[tuple[NewsArticle, list[float] | None]] = []

        for raw in items:
            article = normalize_article(raw)
            if not article.title or len(article.body_text) < self.config.min_article_chars:
                stats.skipped_empty += 1
                continue

            decision, embedding = await self.deduplicator.check(
                article, in_flight_articles=in_flight
            )
            if decision.is_duplicate:
                if decision.reason in (
                    "exact_url_and_hash",
                    "exact_canonical_url",
                    "exact_content_hash",
                    "batch_exact_duplicate",
                ):
                    stats.skipped_exact += 1
                else:
                    stats.skipped_near_dup += 1
                continue

            accepted.append((article, embedding, decision.is_update))
            in_flight.append((article, embedding))

        batch_size = max(1, self.config.ingest_batch_size)
        for idx in range(0, len(accepted), batch_size):
            batch = accepted[idx : idx + batch_size]
            articles = [entry[0] for entry in batch]
            formatted = [format_article_for_lightrag(article) for article in articles]
            update_ids = [entry[0].doc_id for entry in batch if entry[2]]

            for article, embedding, _ in batch:
                await self.sidecar.upsert_article(
                    article, status="pending", embedding=embedding
                )

            try:
                await self.indexer.insert_batch(
                    articles, formatted, update_doc_ids=update_ids
                )
            except Exception as exc:
                err_msg = str(exc)
                logger.exception("LightRAG batch insertion failed: %s", err_msg)
                for article, _, _ in batch:
                    await self.sidecar.mark_status(
                        article.doc_id, "failed", error_message=err_msg
                    )
                stats.failed += len(batch)
                stats.errors.append(err_msg)
                continue

            is_async = bool(getattr(self.indexer, "is_async_queue", False))
            for article, _, is_update in batch:
                if not is_async:
                    await self.sidecar.mark_status(article.doc_id, "indexed")
                if is_update:
                    stats.updated += 1
                else:
                    stats.indexed += 1

        return stats

    async def retry_failed_articles(self, *, limit: int = 50) -> IngestionStats:
        """Retry sidecar articles marked ``failed`` (re-scraping if scrape failed)."""
        stats = IngestionStats()
        candidates = await self.sidecar.get_retry_candidates(
            statuses=("failed",), limit=limit
        )
        if not candidates:
            return stats

        retry_batch: list[NewsArticle] = []
        for rec in candidates:
            meta = dict(rec.metadata or {})
            retry_count = int(meta.get("retry_count", 0) or 0)
            if retry_count >= self.config.max_article_retries:
                continue

            meta["retry_count"] = retry_count + 1
            raw = RawFeedItem(
                url=rec.url,
                canonical_url=rec.canonical_url,
                title=rec.title,
                source_name=rec.source_name,
                author=rec.author,
                published_at=rec.published_at,
                summary=rec.summary,
                body_text=rec.body_text,
                category=rec.category,
                ingest_source=rec.ingest_source,  # type: ignore[arg-type]
                metadata=meta,
            )
            if (
                meta.get("scrape_status") in {"failed", "snippet_fallback"}
                and "news.google.com" not in rec.url
            ):
                raw = await self.extractor.extract(rec.url, fallback_item=raw)
                raw.metadata["retry_count"] = retry_count + 1

            article = normalize_article(raw)
            article.doc_id = rec.doc_id
            retry_batch.append(article)

        stats.fetched = len(retry_batch)
        is_async = bool(getattr(self.indexer, "is_async_queue", False))
        batch_size = max(1, self.config.ingest_batch_size)
        for idx in range(0, len(retry_batch), batch_size):
            batch = retry_batch[idx : idx + batch_size]
            formatted = [format_article_for_lightrag(a) for a in batch]
            for article in batch:
                await self.sidecar.upsert_article(article, status="pending")
            try:
                await self.indexer.insert_batch(batch, formatted)
            except Exception as exc:
                err_msg = str(exc)
                logger.warning("Retry batch insertion failed: %s", err_msg)
                for article in batch:
                    await self.sidecar.mark_status(
                        article.doc_id, "failed", error_message=err_msg
                    )
                stats.failed += len(batch)
                stats.errors.append(err_msg)
                continue

            for article in batch:
                if not is_async:
                    await self.sidecar.mark_status(article.doc_id, "indexed")
                stats.indexed += 1

        return stats

    async def poll_rss_feed(self, feed_url: str) -> list[RawFeedItem]:
        """Poll a single RSS feed with retry/checkpoint bookkeeping."""
        checkpoint = await self.sidecar.get_checkpoint(feed_url)
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        last_exc: Exception | None = None

        for attempt in range(self.config.max_retries + 1):
            try:
                items, updated_cp = await self.rss_source.fetch_feed(
                    feed_url, checkpoint=checkpoint
                )
                await self.sidecar.upsert_checkpoint(updated_cp)
                return items
            except Exception as exc:
                last_exc = exc
                if attempt < self.config.max_retries:
                    delay = min(
                        self.config.retry_max_delay_seconds,
                        self.config.retry_base_delay_seconds * (2**attempt),
                    )
                    await asyncio.sleep(delay)

        failures = (checkpoint.consecutive_failures if checkpoint else 0) + 1
        await self.sidecar.upsert_checkpoint(
            FeedCheckpoint(
                feed_key=feed_url,
                feed_type="rss",
                etag=checkpoint.etag if checkpoint else None,
                last_modified=checkpoint.last_modified if checkpoint else None,
                last_polled_at=now_iso,
                last_success_at=checkpoint.last_success_at if checkpoint else None,
                last_published_at=checkpoint.last_published_at if checkpoint else None,
                consecutive_failures=failures,
                last_error=str(last_exc),
            )
        )
        raise RuntimeError(f"RSS feed failed after retries ({feed_url}): {last_exc}")

    async def poll_once(self) -> IngestionStats:
        """Retry failed articles, then poll all RSS feeds and GNews targets."""
        semaphore = asyncio.Semaphore(max(1, self.config.max_concurrent_fetches))
        ingest_lock = asyncio.Lock()
        total = IngestionStats()

        try:
            retry_stats = await self.retry_failed_articles()
            total.indexed += retry_stats.indexed
            total.failed += retry_stats.failed
            total.errors.extend(retry_stats.errors)
        except Exception as exc:
            logger.warning("Failed-article retry pass errored: %s", exc)
            total.errors.append(str(exc))

        async def _poll_rss_bounded(url: str) -> tuple[str, list[RawFeedItem]]:
            async with semaphore:
                return url, await self.poll_rss_feed(url)

        async def _poll_gnews() -> tuple[str, list[RawFeedItem]]:
            return "gnews", await self.gnews_source.fetch_all()

        tasks = [
            asyncio.create_task(_poll_rss_bounded(url))
            for url in self.config.rss_feeds
        ]
        tasks.append(asyncio.create_task(_poll_gnews()))

        for completed in asyncio.as_completed(tasks):
            try:
                _label, raw_items = await completed
            except Exception as exc:
                msg = str(exc)
                logger.warning("Feed poll error (%s)", msg)
                total.errors.append(msg)
                continue

            if not raw_items:
                continue

            async with ingest_lock:
                batch_stats = await self.ingest_raw_items(raw_items)
            total.fetched += batch_stats.fetched
            total.indexed += batch_stats.indexed
            total.updated += batch_stats.updated
            total.skipped_exact += batch_stats.skipped_exact
            total.skipped_near_dup += batch_stats.skipped_near_dup
            total.skipped_empty += batch_stats.skipped_empty
            total.failed += batch_stats.failed
            total.errors.extend(batch_stats.errors)

        return total
