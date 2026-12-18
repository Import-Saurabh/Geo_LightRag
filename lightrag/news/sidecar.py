"""Sidecar relational metadata store (SQLite WAL / PostgreSQL) for news articles."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import aiosqlite

from lightrag.news.models import (
    FeedCheckpoint,
    LightRAGIndexStatus,
    NewsArticle,
    NewsArticleRecord,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso_window(published_at: str, window_hours: int) -> tuple[str, str]:
    try:
        dt = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
    except ValueError:
        dt = datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    delta = timedelta(hours=max(1, window_hours))
    start = (dt - delta).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = (dt + delta).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return start, end


class NewsSidecarStore(ABC):
    """Abstract sidecar metadata & checkpoint store alongside LightRAG."""

    @abstractmethod
    async def initialize(self) -> None:
        """Create tables/indexes if missing and ready connections."""

    @abstractmethod
    async def close(self) -> None:
        """Release database connections cleanly."""

    @abstractmethod
    async def get_by_doc_id(self, doc_id: str) -> NewsArticleRecord | None:
        """Fetch an article record by deterministic doc_id."""

    @abstractmethod
    async def get_by_canonical_url(self, canonical_url: str) -> NewsArticleRecord | None:
        """Fetch an article record by canonical URL."""

    @abstractmethod
    async def find_by_content_hash(self, content_hash: str) -> NewsArticleRecord | None:
        """Fetch an existing article with an identical content hash."""

    @abstractmethod
    async def get_recent_articles(
        self,
        published_at: str,
        window_hours: int = 72,
        limit: int = 250,
    ) -> list[NewsArticleRecord]:
        """Fetch recent indexed/pending articles within +/- window_hours for near-dup checks."""

    @abstractmethod
    async def upsert_article(
        self,
        article: NewsArticle,
        *,
        status: LightRAGIndexStatus = "pending",
        error_message: str | None = None,
        embedding: list[float] | None = None,
    ) -> None:
        """Insert or update an article metadata row."""

    @abstractmethod
    async def mark_status(
        self,
        doc_id: str,
        status: LightRAGIndexStatus,
        *,
        error_message: str | None = None,
    ) -> None:
        """Update LightRAG indexing status for an article."""

    @abstractmethod
    async def filter_doc_ids(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = "indexed",
        limit: int = 1000,
    ) -> list[str]:
        """Return LightRAG doc_ids matching date-range, outlet, and category filters."""

    @abstractmethod
    async def get_articles_by_doc_ids(
        self, doc_ids: Sequence[str]
    ) -> dict[str, NewsArticleRecord]:
        """Fetch article metadata keyed by doc_id for citation enrichment."""

    @abstractmethod
    async def list_articles(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[NewsArticleRecord]:
        """List articles matching optional filters, newest first."""

    @abstractmethod
    async def get_stats(self) -> dict[str, Any]:
        """Return aggregate counts by status, source_name, and category."""

    @abstractmethod
    async def get_checkpoint(self, feed_key: str) -> FeedCheckpoint | None:
        """Read polling checkpoint state for a feed or GNews target."""

    @abstractmethod
    async def upsert_checkpoint(self, checkpoint: FeedCheckpoint) -> None:
        """Persist polling checkpoint state."""

    @abstractmethod
    async def list_checkpoints(self) -> list[FeedCheckpoint]:
        """Return all stored feed checkpoints."""

    @abstractmethod
    async def get_retry_candidates(
        self,
        *,
        statuses: Sequence[str] = ("failed",),
        limit: int = 50,
    ) -> list[NewsArticleRecord]:
        """Return articles needing indexing or scrape retry."""


def _row_to_article(row: Any) -> NewsArticleRecord:
    embedding_raw = row["embedding_json"]
    metadata_raw = row["metadata_json"]
    return NewsArticleRecord(
        doc_id=row["doc_id"],
        canonical_url=row["canonical_url"],
        url=row["url"],
        title=row["title"],
        source_name=row["source_name"],
        author=row["author"],
        category=row["category"],
        published_at=row["published_at"],
        fetched_at=row["fetched_at"],
        content_hash=row["content_hash"],
        body_text=row["body_text"],
        summary=row["summary"],
        ingest_source=row["ingest_source"],
        lightrag_status=row["lightrag_status"],
        error_message=row["error_message"],
        embedding=json.loads(embedding_raw) if embedding_raw else None,
        metadata=json.loads(metadata_raw) if metadata_raw else {},
        updated_at=row["updated_at"],
    )


def _row_to_checkpoint(row: Any) -> FeedCheckpoint:
    return FeedCheckpoint(
        feed_key=row["feed_key"],
        feed_type=row["feed_type"],
        etag=row["etag"],
        last_modified=row["last_modified"],
        last_polled_at=row["last_polled_at"],
        last_success_at=row["last_success_at"],
        last_published_at=row["last_published_at"],
        consecutive_failures=int(row["consecutive_failures"] or 0),
        last_error=row["last_error"],
    )


class SQLiteNewsSidecarStore(NewsSidecarStore):
    """Async SQLite (WAL mode) sidecar store safe for concurrent worker + query API."""

    def __init__(self, db_path: str | Path) -> None:
        raw = str(db_path)
        if raw.startswith("sqlite:///"):
            raw = raw[len("sqlite:///") :]
        self.db_path = Path(raw)
        self._conn: aiosqlite.Connection | None = None

    async def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            await self.initialize()
        assert self._conn is not None
        return self._conn

    async def initialize(self) -> None:
        if self._conn is not None:
            return
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(str(self.db_path))
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA journal_mode=WAL")
        await conn.execute("PRAGMA synchronous=NORMAL")
        await conn.execute("PRAGMA busy_timeout=10000")
        await conn.execute("PRAGMA foreign_keys=ON")
        await conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS news_articles (
                doc_id TEXT PRIMARY KEY,
                canonical_url TEXT NOT NULL UNIQUE,
                url TEXT NOT NULL,
                title TEXT NOT NULL,
                source_name TEXT NOT NULL,
                author TEXT,
                category TEXT NOT NULL,
                published_at TEXT NOT NULL,
                fetched_at TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                body_text TEXT NOT NULL,
                summary TEXT NOT NULL DEFAULT '',
                ingest_source TEXT NOT NULL,
                lightrag_status TEXT NOT NULL DEFAULT 'pending',
                error_message TEXT,
                embedding_json TEXT,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_news_published_at
                ON news_articles (published_at DESC);
            CREATE INDEX IF NOT EXISTS idx_news_source_published
                ON news_articles (source_name, published_at DESC);
            CREATE INDEX IF NOT EXISTS idx_news_category_published
                ON news_articles (category, published_at DESC);
            CREATE INDEX IF NOT EXISTS idx_news_content_hash
                ON news_articles (content_hash);
            CREATE INDEX IF NOT EXISTS idx_news_status
                ON news_articles (lightrag_status);

            CREATE TABLE IF NOT EXISTS feed_checkpoints (
                feed_key TEXT PRIMARY KEY,
                feed_type TEXT NOT NULL,
                etag TEXT,
                last_modified TEXT,
                last_polled_at TEXT,
                last_success_at TEXT,
                last_published_at TEXT,
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            );
            """
        )
        await conn.commit()
        self._conn = conn

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def get_by_doc_id(self, doc_id: str) -> NewsArticleRecord | None:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT * FROM news_articles WHERE doc_id = ?", (doc_id,)
        ) as cur:
            row = await cur.fetchone()
            return _row_to_article(row) if row else None

    async def get_by_canonical_url(self, canonical_url: str) -> NewsArticleRecord | None:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT * FROM news_articles WHERE canonical_url = ?", (canonical_url,)
        ) as cur:
            row = await cur.fetchone()
            return _row_to_article(row) if row else None

    async def find_by_content_hash(self, content_hash: str) -> NewsArticleRecord | None:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT * FROM news_articles WHERE content_hash = ? AND lightrag_status IN ('indexed', 'pending') LIMIT 1",
            (content_hash,),
        ) as cur:
            row = await cur.fetchone()
            return _row_to_article(row) if row else None

    async def get_recent_articles(
        self,
        published_at: str,
        window_hours: int = 72,
        limit: int = 250,
    ) -> list[NewsArticleRecord]:
        conn = await self._require_conn()
        start, end = _parse_iso_window(published_at, window_hours)
        async with conn.execute(
            """
            SELECT * FROM news_articles
            WHERE published_at >= ? AND published_at <= ?
              AND lightrag_status IN ('indexed', 'pending')
            ORDER BY published_at DESC
            LIMIT ?
            """,
            (start, end, limit),
        ) as cur:
            rows = await cur.fetchall()
            return [_row_to_article(row) for row in rows]

    async def upsert_article(
        self,
        article: NewsArticle,
        *,
        status: LightRAGIndexStatus = "pending",
        error_message: str | None = None,
        embedding: list[float] | None = None,
    ) -> None:
        conn = await self._require_conn()
        now = _utc_now_iso()
        await conn.execute(
            """
            INSERT INTO news_articles (
                doc_id, canonical_url, url, title, source_name, author, category,
                published_at, fetched_at, content_hash, body_text, summary,
                ingest_source, lightrag_status, error_message, embedding_json,
                metadata_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(doc_id) DO UPDATE SET
                canonical_url = excluded.canonical_url,
                url = excluded.url,
                title = excluded.title,
                source_name = excluded.source_name,
                author = excluded.author,
                category = excluded.category,
                published_at = excluded.published_at,
                fetched_at = excluded.fetched_at,
                content_hash = excluded.content_hash,
                body_text = excluded.body_text,
                summary = excluded.summary,
                ingest_source = excluded.ingest_source,
                lightrag_status = excluded.lightrag_status,
                error_message = excluded.error_message,
                embedding_json = COALESCE(excluded.embedding_json, news_articles.embedding_json),
                metadata_json = excluded.metadata_json,
                updated_at = excluded.updated_at
            """,
            (
                article.doc_id,
                article.canonical_url,
                article.url,
                article.title,
                article.source_name,
                article.author,
                article.category,
                article.published_at,
                article.fetched_at or now,
                article.content_hash,
                article.body_text,
                article.summary,
                article.ingest_source,
                status,
                error_message,
                json.dumps(embedding) if embedding is not None else None,
                json.dumps(article.metadata or {}),
                now,
            ),
        )
        await conn.commit()

    async def mark_status(
        self,
        doc_id: str,
        status: LightRAGIndexStatus,
        *,
        error_message: str | None = None,
    ) -> None:
        conn = await self._require_conn()
        await conn.execute(
            """
            UPDATE news_articles
            SET lightrag_status = ?, error_message = ?, updated_at = ?
            WHERE doc_id = ?
            """,
            (status, error_message, _utc_now_iso(), doc_id),
        )
        await conn.commit()

    def _build_filter_clause(
        self,
        *,
        published_from: str | None,
        published_to: str | None,
        sources: Sequence[str] | None,
        categories: Sequence[str] | None,
        status: str | None,
    ) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []

        if status:
            clauses.append("lightrag_status = ?")
            params.append(status)
        if published_from:
            clauses.append("published_at >= ?")
            params.append(published_from)
        if published_to:
            clauses.append("published_at <= ?")
            params.append(published_to)
        if sources:
            lowered = [s.strip().lower() for s in sources if s.strip()]
            if lowered:
                placeholders = ", ".join("?" for _ in lowered)
                clauses.append(f"LOWER(source_name) IN ({placeholders})")
                params.extend(lowered)
        if categories:
            lowered_cats = [c.strip().lower() for c in categories if c.strip()]
            if lowered_cats:
                placeholders = ", ".join("?" for _ in lowered_cats)
                clauses.append(f"LOWER(category) IN ({placeholders})")
                params.extend(lowered_cats)

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where, params

    async def filter_doc_ids(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = "indexed",
        limit: int = 1000,
    ) -> list[str]:
        conn = await self._require_conn()
        where, params = self._build_filter_clause(
            published_from=published_from,
            published_to=published_to,
            sources=sources,
            categories=categories,
            status=status,
        )
        params.append(limit)
        async with conn.execute(
            f"SELECT doc_id FROM news_articles {where} ORDER BY published_at DESC LIMIT ?",
            params,
        ) as cur:
            rows = await cur.fetchall()
            return [row["doc_id"] for row in rows]

    async def get_articles_by_doc_ids(
        self, doc_ids: Sequence[str]
    ) -> dict[str, NewsArticleRecord]:
        cleaned = [d for d in doc_ids if d]
        if not cleaned:
            return {}
        conn = await self._require_conn()
        placeholders = ", ".join("?" for _ in cleaned)
        async with conn.execute(
            f"SELECT * FROM news_articles WHERE doc_id IN ({placeholders})",
            cleaned,
        ) as cur:
            rows = await cur.fetchall()
            return {row["doc_id"]: _row_to_article(row) for row in rows}

    async def list_articles(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[NewsArticleRecord]:
        conn = await self._require_conn()
        where, params = self._build_filter_clause(
            published_from=published_from,
            published_to=published_to,
            sources=sources,
            categories=categories,
            status=status,
        )
        params.extend([limit, offset])
        async with conn.execute(
            f"SELECT * FROM news_articles {where} ORDER BY published_at DESC LIMIT ? OFFSET ?",
            params,
        ) as cur:
            rows = await cur.fetchall()
            return [_row_to_article(row) for row in rows]

    async def get_stats(self) -> dict[str, Any]:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT lightrag_status, COUNT(*) AS cnt FROM news_articles GROUP BY lightrag_status"
        ) as cur:
            status_counts = {row["lightrag_status"]: row["cnt"] for row in await cur.fetchall()}

        async with conn.execute(
            "SELECT source_name, COUNT(*) AS cnt FROM news_articles GROUP BY source_name ORDER BY cnt DESC"
        ) as cur:
            source_counts = {row["source_name"]: row["cnt"] for row in await cur.fetchall()}

        async with conn.execute(
            "SELECT category, COUNT(*) AS cnt FROM news_articles GROUP BY category ORDER BY cnt DESC"
        ) as cur:
            category_counts = {row["category"]: row["cnt"] for row in await cur.fetchall()}

        return {
            "total": sum(status_counts.values()),
            "by_status": status_counts,
            "by_source": source_counts,
            "by_category": category_counts,
        }

    async def get_checkpoint(self, feed_key: str) -> FeedCheckpoint | None:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT * FROM feed_checkpoints WHERE feed_key = ?", (feed_key,)
        ) as cur:
            row = await cur.fetchone()
            return _row_to_checkpoint(row) if row else None

    async def upsert_checkpoint(self, checkpoint: FeedCheckpoint) -> None:
        conn = await self._require_conn()
        await conn.execute(
            """
            INSERT INTO feed_checkpoints (
                feed_key, feed_type, etag, last_modified, last_polled_at,
                last_success_at, last_published_at, consecutive_failures, last_error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(feed_key) DO UPDATE SET
                feed_type = excluded.feed_type,
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                last_polled_at = excluded.last_polled_at,
                last_success_at = excluded.last_success_at,
                last_published_at = excluded.last_published_at,
                consecutive_failures = excluded.consecutive_failures,
                last_error = excluded.last_error
            """,
            (
                checkpoint.feed_key,
                checkpoint.feed_type,
                checkpoint.etag,
                checkpoint.last_modified,
                checkpoint.last_polled_at,
                checkpoint.last_success_at,
                checkpoint.last_published_at,
                checkpoint.consecutive_failures,
                checkpoint.last_error,
            ),
        )
        await conn.commit()

    async def list_checkpoints(self) -> list[FeedCheckpoint]:
        conn = await self._require_conn()
        async with conn.execute(
            "SELECT * FROM feed_checkpoints ORDER BY feed_key ASC"
        ) as cur:
            rows = await cur.fetchall()
            return [_row_to_checkpoint(row) for row in rows]

    async def get_retry_candidates(
        self,
        *,
        statuses: Sequence[str] = ("failed",),
        limit: int = 50,
    ) -> list[NewsArticleRecord]:
        cleaned = [s.strip() for s in statuses if s.strip()]
        if not cleaned:
            return []
        conn = await self._require_conn()
        placeholders = ", ".join("?" for _ in cleaned)
        async with conn.execute(
            f"""
            SELECT * FROM news_articles
            WHERE lightrag_status IN ({placeholders})
            ORDER BY updated_at ASC
            LIMIT ?
            """,
            [*cleaned, limit],
        ) as cur:
            rows = await cur.fetchall()
            return [_row_to_article(row) for row in rows]


class PostgresNewsSidecarStore(NewsSidecarStore):
    """Async PostgreSQL sidecar store using asyncpg when ``postgresql://`` DSN is used."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._pool: Any = None

    async def _require_pool(self) -> Any:
        if self._pool is None:
            await self.initialize()
        return self._pool

    async def initialize(self) -> None:
        if self._pool is not None:
            return
        try:
            import asyncpg
        except ImportError as exc:
            raise ImportError(
                "asyncpg is required for PostgreSQL news sidecar storage. "
                "Install it with `pip install asyncpg` or use a sqlite:/// DSN."
            ) from exc

        self._pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=10)
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS news_articles (
                    doc_id TEXT PRIMARY KEY,
                    canonical_url TEXT NOT NULL UNIQUE,
                    url TEXT NOT NULL,
                    title TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    author TEXT,
                    category TEXT NOT NULL,
                    published_at TEXT NOT NULL,
                    fetched_at TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    body_text TEXT NOT NULL,
                    summary TEXT NOT NULL DEFAULT '',
                    ingest_source TEXT NOT NULL,
                    lightrag_status TEXT NOT NULL DEFAULT 'pending',
                    error_message TEXT,
                    embedding_json TEXT,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_news_published_at
                    ON news_articles (published_at DESC);
                CREATE INDEX IF NOT EXISTS idx_news_source_published
                    ON news_articles (source_name, published_at DESC);
                CREATE INDEX IF NOT EXISTS idx_news_category_published
                    ON news_articles (category, published_at DESC);
                CREATE INDEX IF NOT EXISTS idx_news_content_hash
                    ON news_articles (content_hash);
                CREATE INDEX IF NOT EXISTS idx_news_status
                    ON news_articles (lightrag_status);

                CREATE TABLE IF NOT EXISTS feed_checkpoints (
                    feed_key TEXT PRIMARY KEY,
                    feed_type TEXT NOT NULL,
                    etag TEXT,
                    last_modified TEXT,
                    last_polled_at TEXT,
                    last_success_at TEXT,
                    last_published_at TEXT,
                    consecutive_failures INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT
                );
                """
            )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def get_by_doc_id(self, doc_id: str) -> NewsArticleRecord | None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM news_articles WHERE doc_id = $1", doc_id
            )
            return _row_to_article(row) if row else None

    async def get_by_canonical_url(self, canonical_url: str) -> NewsArticleRecord | None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM news_articles WHERE canonical_url = $1", canonical_url
            )
            return _row_to_article(row) if row else None

    async def find_by_content_hash(self, content_hash: str) -> NewsArticleRecord | None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM news_articles WHERE content_hash = $1 AND lightrag_status IN ('indexed', 'pending') LIMIT 1",
                content_hash,
            )
            return _row_to_article(row) if row else None

    async def get_recent_articles(
        self,
        published_at: str,
        window_hours: int = 72,
        limit: int = 250,
    ) -> list[NewsArticleRecord]:
        pool = await self._require_pool()
        start, end = _parse_iso_window(published_at, window_hours)
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM news_articles
                WHERE published_at >= $1 AND published_at <= $2
                  AND lightrag_status IN ('indexed', 'pending')
                ORDER BY published_at DESC
                LIMIT $3
                """,
                start,
                end,
                limit,
            )
            return [_row_to_article(row) for row in rows]

    async def upsert_article(
        self,
        article: NewsArticle,
        *,
        status: LightRAGIndexStatus = "pending",
        error_message: str | None = None,
        embedding: list[float] | None = None,
    ) -> None:
        pool = await self._require_pool()
        now = _utc_now_iso()
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO news_articles (
                    doc_id, canonical_url, url, title, source_name, author, category,
                    published_at, fetched_at, content_hash, body_text, summary,
                    ingest_source, lightrag_status, error_message, embedding_json,
                    metadata_json, updated_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
                ON CONFLICT(doc_id) DO UPDATE SET
                    canonical_url = EXCLUDED.canonical_url,
                    url = EXCLUDED.url,
                    title = EXCLUDED.title,
                    source_name = EXCLUDED.source_name,
                    author = EXCLUDED.author,
                    category = EXCLUDED.category,
                    published_at = EXCLUDED.published_at,
                    fetched_at = EXCLUDED.fetched_at,
                    content_hash = EXCLUDED.content_hash,
                    body_text = EXCLUDED.body_text,
                    summary = EXCLUDED.summary,
                    ingest_source = EXCLUDED.ingest_source,
                    lightrag_status = EXCLUDED.lightrag_status,
                    error_message = EXCLUDED.error_message,
                    embedding_json = COALESCE(EXCLUDED.embedding_json, news_articles.embedding_json),
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = EXCLUDED.updated_at
                """,
                article.doc_id,
                article.canonical_url,
                article.url,
                article.title,
                article.source_name,
                article.author,
                article.category,
                article.published_at,
                article.fetched_at or now,
                article.content_hash,
                article.body_text,
                article.summary,
                article.ingest_source,
                status,
                error_message,
                json.dumps(embedding) if embedding is not None else None,
                json.dumps(article.metadata or {}),
                now,
            )

    async def mark_status(
        self,
        doc_id: str,
        status: LightRAGIndexStatus,
        *,
        error_message: str | None = None,
    ) -> None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE news_articles
                SET lightrag_status = $1, error_message = $2, updated_at = $3
                WHERE doc_id = $4
                """,
                status,
                error_message,
                _utc_now_iso(),
                doc_id,
            )

    def _build_pg_filter(
        self,
        *,
        published_from: str | None,
        published_to: str | None,
        sources: Sequence[str] | None,
        categories: Sequence[str] | None,
        status: str | None,
    ) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        idx = 1

        if status:
            clauses.append(f"lightrag_status = ${idx}")
            params.append(status)
            idx += 1
        if published_from:
            clauses.append(f"published_at >= ${idx}")
            params.append(published_from)
            idx += 1
        if published_to:
            clauses.append(f"published_at <= ${idx}")
            params.append(published_to)
            idx += 1
        if sources:
            lowered = [s.strip().lower() for s in sources if s.strip()]
            if lowered:
                clauses.append(f"LOWER(source_name) = ANY(${idx}::text[])")
                params.append(lowered)
                idx += 1
        if categories:
            lowered_cats = [c.strip().lower() for c in categories if c.strip()]
            if lowered_cats:
                clauses.append(f"LOWER(category) = ANY(${idx}::text[])")
                params.append(lowered_cats)
                idx += 1

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where, params

    async def filter_doc_ids(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = "indexed",
        limit: int = 1000,
    ) -> list[str]:
        pool = await self._require_pool()
        where, params = self._build_pg_filter(
            published_from=published_from,
            published_to=published_to,
            sources=sources,
            categories=categories,
            status=status,
        )
        limit_param = f"${len(params) + 1}"
        params.append(limit)
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT doc_id FROM news_articles {where} ORDER BY published_at DESC LIMIT {limit_param}",
                *params,
            )
            return [row["doc_id"] for row in rows]

    async def get_articles_by_doc_ids(
        self, doc_ids: Sequence[str]
    ) -> dict[str, NewsArticleRecord]:
        cleaned = [d for d in doc_ids if d]
        if not cleaned:
            return {}
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM news_articles WHERE doc_id = ANY($1::text[])",
                cleaned,
            )
            return {row["doc_id"]: _row_to_article(row) for row in rows}

    async def list_articles(
        self,
        *,
        published_from: str | None = None,
        published_to: str | None = None,
        sources: Sequence[str] | None = None,
        categories: Sequence[str] | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[NewsArticleRecord]:
        pool = await self._require_pool()
        where, params = self._build_pg_filter(
            published_from=published_from,
            published_to=published_to,
            sources=sources,
            categories=categories,
            status=status,
        )
        p_limit = f"${len(params) + 1}"
        p_offset = f"${len(params) + 2}"
        params.extend([limit, offset])
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT * FROM news_articles {where} ORDER BY published_at DESC LIMIT {p_limit} OFFSET {p_offset}",
                *params,
            )
            return [_row_to_article(row) for row in rows]

    async def get_stats(self) -> dict[str, Any]:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            status_rows = await conn.fetch(
                "SELECT lightrag_status, COUNT(*) AS cnt FROM news_articles GROUP BY lightrag_status"
            )
            source_rows = await conn.fetch(
                "SELECT source_name, COUNT(*) AS cnt FROM news_articles GROUP BY source_name ORDER BY cnt DESC"
            )
            category_rows = await conn.fetch(
                "SELECT category, COUNT(*) AS cnt FROM news_articles GROUP BY category ORDER BY cnt DESC"
            )
        status_counts = {row["lightrag_status"]: row["cnt"] for row in status_rows}
        return {
            "total": sum(status_counts.values()),
            "by_status": status_counts,
            "by_source": {row["source_name"]: row["cnt"] for row in source_rows},
            "by_category": {row["category"]: row["cnt"] for row in category_rows},
        }

    async def get_checkpoint(self, feed_key: str) -> FeedCheckpoint | None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM feed_checkpoints WHERE feed_key = $1", feed_key
            )
            return _row_to_checkpoint(row) if row else None

    async def upsert_checkpoint(self, checkpoint: FeedCheckpoint) -> None:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO feed_checkpoints (
                    feed_key, feed_type, etag, last_modified, last_polled_at,
                    last_success_at, last_published_at, consecutive_failures, last_error
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT(feed_key) DO UPDATE SET
                    feed_type = EXCLUDED.feed_type,
                    etag = EXCLUDED.etag,
                    last_modified = EXCLUDED.last_modified,
                    last_polled_at = EXCLUDED.last_polled_at,
                    last_success_at = EXCLUDED.last_success_at,
                    last_published_at = EXCLUDED.last_published_at,
                    consecutive_failures = EXCLUDED.consecutive_failures,
                    last_error = EXCLUDED.last_error
                """,
                checkpoint.feed_key,
                checkpoint.feed_type,
                checkpoint.etag,
                checkpoint.last_modified,
                checkpoint.last_polled_at,
                checkpoint.last_success_at,
                checkpoint.last_published_at,
                checkpoint.consecutive_failures,
                checkpoint.last_error,
            )

    async def list_checkpoints(self) -> list[FeedCheckpoint]:
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM feed_checkpoints ORDER BY feed_key ASC"
            )
            return [_row_to_checkpoint(row) for row in rows]

    async def get_retry_candidates(
        self,
        *,
        statuses: Sequence[str] = ("failed",),
        limit: int = 50,
    ) -> list[NewsArticleRecord]:
        cleaned = [s.strip() for s in statuses if s.strip()]
        if not cleaned:
            return []
        pool = await self._require_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM news_articles
                WHERE lightrag_status = ANY($1::text[])
                ORDER BY updated_at ASC
                LIMIT $2
                """,
                cleaned,
                limit,
            )
            return [_row_to_article(row) for row in rows]


def create_sidecar_store(dsn: str) -> NewsSidecarStore:
    """Create a SQLite or PostgreSQL sidecar store from a DSN or filesystem path."""
    lowered = (dsn or "").strip().lower()
    if lowered.startswith(("postgresql://", "postgres://")):
        return PostgresNewsSidecarStore(dsn)
    return SQLiteNewsSidecarStore(dsn or "sqlite:///./rag_storage/news_sidecar.db")
