"""PostgreSQL persistent database layer with connection pooling, GIN full-text search, batching, and graph traversal."""
from __future__ import annotations

import gzip
import json
import logging
import re
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Generator, Optional

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from server.config import settings
from server.models import (
    Article,
    Claim,
    Conversation,
    Entity,
    Event,
    IngestionJob,
    Message,
    Relationship,
    utc_now_iso,
)

logger = logging.getLogger(__name__)

_pool: Optional[ConnectionPool] = None
_pool_dsn: Optional[str] = None
_pool_lock = threading.Lock()
_ingestion_thread_lock = threading.Lock()
_pg_server: Any = None
_pg_server_dir: Optional[str] = None

INGESTION_ADVISORY_LOCK_ID = 74829103


def _get_effective_dsn() -> str:
    """Resolve active PostgreSQL DSN from settings or embedded pgserver (dev/tests)."""
    global _pg_server, _pg_server_dir
    if settings.database_url:
        return settings.database_url

    target_dir = str(settings.pg_data_dir)
    if _pg_server is None or _pg_server_dir != target_dir:
        try:
            import pgserver
        except ImportError as exc:
            raise RuntimeError(
                "DATABASE_URL is not set and pgserver is not installed. "
                "Set DATABASE_URL=postgresql://... in your environment."
            ) from exc

        if _pg_server is not None:
            try:
                _pg_server.cleanup()
            except Exception:
                pass
        Path(target_dir).mkdir(parents=True, exist_ok=True)
        try:
            _pg_server = pgserver.get_server(target_dir)
        except Exception as exc:
            # On Windows, pg_ctl -l log collides with WAL crash recovery after an abrupt kill.
            # Running pg_ctl start+stop without -l recovers the WAL cleanly, and clearing pgserver's
            # cached failed instance allows get_server() to reinitialize cleanly on the same path.
            import subprocess
            from pgserver.postgres_server import PostgresServer

            pg_ctl_bin = Path(pgserver.__file__).resolve().parent / "pginstall" / "bin" / ("pg_ctl.exe" if Path(pgserver.__file__).anchor else "pg_ctl")
            if pg_ctl_bin.exists():
                logger.warning(f"Embedded PostgreSQL startup failed ({exc}); running WAL recovery...")
                subprocess.run([str(pg_ctl_bin), "-D", target_dir, "-w", "start"], check=False, capture_output=True)
                subprocess.run([str(pg_ctl_bin), "-D", target_dir, "-w", "stop"], check=False, capture_output=True)
                PostgresServer._instances.pop(Path(target_dir), None)
                PostgresServer._instances.pop(Path(target_dir).resolve(), None)
                _pg_server = pgserver.get_server(target_dir)
            else:
                raise
        _pg_server_dir = target_dir
    return _pg_server.get_uri()


def get_pool() -> ConnectionPool:
    """Return the thread-safe PostgreSQL ConnectionPool, creating or rotating if config changed."""
    global _pool, _pool_dsn
    dsn = _get_effective_dsn()
    if _pool is None or _pool_dsn != dsn:
        with _pool_lock:
            dsn = _get_effective_dsn()
            if _pool is None or _pool_dsn != dsn:
                if _pool is not None:
                    try:
                        _pool.close()
                    except Exception:
                        pass
                _pool = ConnectionPool(
                    conninfo=dsn,
                    min_size=max(1, settings.db_pool_min_size),
                    max_size=max(2, settings.db_pool_max_size),
                    kwargs={"row_factory": dict_row},
                    open=True,
                )
                _pool_dsn = dsn
    return _pool


def close_db_connection() -> None:
    """Close the PostgreSQL connection pool and any embedded pgserver."""
    global _pool, _pool_dsn, _pg_server, _pg_server_dir
    with _pool_lock:
        if _pool is not None:
            try:
                _pool.close()
            except Exception:
                pass
            _pool = None
            _pool_dsn = None
        if _pg_server is not None:
            try:
                _pg_server.cleanup()
            except Exception:
                pass
            _pg_server = None
            _pg_server_dir = None


@contextmanager
def get_db() -> Generator[psycopg.Connection, None, None]:
    """Checkout a pooled PostgreSQL connection with automatic commit/rollback."""
    pool = get_pool()
    with pool.connection() as conn:
        try:
            yield conn
            if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                conn.commit()
        except Exception:
            try:
                if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                    conn.rollback()
            except Exception:
                pass
            raise


def _to_iso(val: Any) -> Any:
    if isinstance(val, datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc).isoformat()
    return val


def _as_json_list(val: Any) -> list:
    if val is None:
        return []
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            return []
    return []


def _as_json_dict(val: Any) -> dict:
    if val is None:
        return {}
    if isinstance(val, dict):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Normalize datetime and JSONB fields to API-compatible primitives."""
    out: dict[str, Any] = {}
    for k, v in row.items():
        if k == "search_vector":
            continue
        out[k] = _to_iso(v)
    return out


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS entities (
        id TEXT PRIMARY KEY,
        entity_type TEXT NOT NULL,
        canonical_name TEXT NOT NULL,
        description TEXT,
        aliases JSONB NOT NULL DEFAULT '[]'::jsonb,
        external_ids JSONB NOT NULL DEFAULT '{}'::jsonb,
        first_observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        search_vector TSVECTOR GENERATED ALWAYS AS (
            to_tsvector(
                'english',
                coalesce(canonical_name, '') || ' ' ||
                coalesce(description, '') || ' ' ||
                coalesce(aliases::text, '')
            )
        ) STORED
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        event_type TEXT NOT NULL,
        summary TEXT NOT NULL,
        event_time TEXT,
        event_time_precision TEXT DEFAULT 'day',
        location TEXT,
        status TEXT DEFAULT 'reported',
        confidence DOUBLE PRECISION DEFAULT 0.8,
        first_observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        search_vector TSVECTOR GENERATED ALWAYS AS (
            to_tsvector('english', coalesce(summary, '') || ' ' || coalesce(location, ''))
        ) STORED
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS articles (
        id TEXT PRIMARY KEY,
        url TEXT NOT NULL UNIQUE,
        url_hash TEXT NOT NULL,
        publisher TEXT,
        headline TEXT,
        summary TEXT,
        content_excerpt TEXT,
        content_hash TEXT,
        author TEXT,
        language TEXT DEFAULT 'en',
        published_at TEXT,
        ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        feed_source TEXT,
        extraction_status TEXT DEFAULT 'pending',
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS claims (
        id TEXT PRIMARY KEY,
        claim_text TEXT NOT NULL,
        subject_entity_id TEXT REFERENCES entities(id) ON DELETE SET NULL,
        predicate TEXT,
        object_entity_id TEXT REFERENCES entities(id) ON DELETE SET NULL,
        source_article_id TEXT NOT NULL REFERENCES articles(id) ON DELETE CASCADE,
        attribution TEXT,
        claim_type TEXT DEFAULT 'media_report',
        confidence DOUBLE PRECISION DEFAULT 0.8,
        event_id TEXT REFERENCES events(id) ON DELETE SET NULL,
        observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS relationships (
        id TEXT PRIMARY KEY,
        source_id TEXT NOT NULL,
        target_id TEXT NOT NULL,
        relationship_type TEXT NOT NULL,
        description TEXT,
        source_article_id TEXT REFERENCES articles(id) ON DELETE SET NULL,
        first_observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        UNIQUE (source_id, target_id, relationship_type)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS entity_event_links (
        entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
        event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
        role TEXT DEFAULT 'participant',
        source_article_id TEXT,
        PRIMARY KEY (entity_id, event_id, role)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS conversations (
        id TEXT PRIMARY KEY,
        title TEXT DEFAULT 'New Conversation',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
        role TEXT NOT NULL,
        content TEXT NOT NULL,
        citations JSONB NOT NULL DEFAULT '[]'::jsonb,
        entity_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
        event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
        research_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_jobs (
        id TEXT PRIMARY KEY,
        job_type TEXT NOT NULL,
        status TEXT NOT NULL,
        started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at TIMESTAMPTZ,
        trigger TEXT,
        articles_discovered INTEGER DEFAULT 0,
        articles_processed INTEGER DEFAULT 0,
        articles_skipped INTEGER DEFAULT 0,
        articles_failed INTEGER DEFAULT 0,
        entities_created INTEGER DEFAULT 0,
        entities_updated INTEGER DEFAULT 0,
        events_created INTEGER DEFAULT 0,
        relationships_created INTEGER DEFAULT 0,
        error_details TEXT,
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ingestion_control (
        id TEXT PRIMARY KEY,
        is_paused BOOLEAN NOT NULL DEFAULT FALSE,
        paused_at TIMESTAMPTZ,
        paused_until TIMESTAMPTZ,
        pause_reason TEXT,
        error_code TEXT,
        last_error TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    INSERT INTO ingestion_control (id, is_paused)
    VALUES ('default', FALSE)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    CREATE TABLE IF NOT EXISTS feed_cache (
        feed_url TEXT PRIMARY KEY,
        etag TEXT,
        last_modified TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS query_cache (
        cache_key TEXT PRIMARY KEY,
        answer TEXT NOT NULL,
        citations JSONB NOT NULL DEFAULT '[]'::jsonb,
        entity_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
        event_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
        research_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        expires_at TIMESTAMPTZ NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_entities_type ON entities(entity_type)",
    "CREATE INDEX IF NOT EXISTS idx_entities_name ON entities(canonical_name)",
    "CREATE INDEX IF NOT EXISTS idx_entities_name_lower ON entities(LOWER(canonical_name))",
    "CREATE INDEX IF NOT EXISTS idx_entities_search_gin ON entities USING GIN(search_vector)",
    "CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)",
    "CREATE INDEX IF NOT EXISTS idx_events_time ON events(event_time)",
    "CREATE INDEX IF NOT EXISTS idx_events_search_gin ON events USING GIN(search_vector)",
    "CREATE INDEX IF NOT EXISTS idx_articles_url_hash ON articles(url_hash)",
    "CREATE INDEX IF NOT EXISTS idx_articles_content_hash ON articles(content_hash)",
    "CREATE INDEX IF NOT EXISTS idx_articles_published_at ON articles(published_at)",
    "CREATE INDEX IF NOT EXISTS idx_articles_status ON articles(extraction_status)",
    "CREATE INDEX IF NOT EXISTS idx_relationships_source ON relationships(source_id)",
    "CREATE INDEX IF NOT EXISTS idx_relationships_target ON relationships(target_id)",
    "CREATE INDEX IF NOT EXISTS idx_relationships_type ON relationships(relationship_type)",
    "CREATE INDEX IF NOT EXISTS idx_messages_conv ON messages(conversation_id)",
    "CREATE INDEX IF NOT EXISTS idx_claims_article ON claims(source_article_id)",
    "CREATE INDEX IF NOT EXISTS idx_claims_subject ON claims(subject_entity_id)",
    "CREATE INDEX IF NOT EXISTS idx_claims_object ON claims(object_entity_id)",
    "CREATE INDEX IF NOT EXISTS idx_claims_event ON claims(event_id)",
]


def init_db(database_url: Optional[str] = None, seed: bool = True) -> None:
    """Initialize PostgreSQL schema, indexes, and optional graph.json seed."""
    if database_url is not None:
        settings.database_url = database_url

    with get_db() as conn:
        for stmt in SCHEMA_STATEMENTS:
            conn.execute(stmt)
        # Recover any stale 'running' jobs left behind by crashes/restarts
        conn.execute(
            """
            UPDATE ingestion_jobs
            SET status = 'interrupted',
                completed_at = NOW(),
                error_details = COALESCE(error_details, 'Interrupted by server restart')
            WHERE status = 'running'
            """
        )

    if seed:
        if not seed_from_demo_if_empty():
            seed_from_graph_json_if_empty()

    if getattr(settings, "use_kuzu", True):
        try:
            from server.kuzu_store import KuzuGraphEngine

            KuzuGraphEngine.get_database(settings.kuzu_db_path)
            with get_db() as conn:
                KuzuGraphEngine.sync_from_postgres(conn)
        except Exception as e:
            logger.warning(f"Could not init Kuzu: {e}")


def seed_from_demo_if_empty() -> bool:
    """If database has 0 entities, seed full demo dataset (entities, events, articles, claims, rels) from data/demo_seed.json.gz."""
    seed_file = settings.data_dir / "demo_seed.json.gz"
    if not seed_file.exists():
        return False

    with get_db() as conn:
        count = conn.execute("SELECT COUNT(*) AS cnt FROM entities").fetchone()["cnt"]
        if count > 0:
            return True

        try:
            with gzip.open(seed_file, "rt", encoding="utf-8") as gz:
                data = json.load(gz)

            entities = data.get("entities") or []
            events = data.get("events") or []
            articles = data.get("articles") or []
            relationships = data.get("relationships") or []
            claims = data.get("claims") or []
            eel = data.get("entity_event_links") or []

            with conn.cursor() as cur:
                if entities:
                    cur.executemany(
                        """
                        INSERT INTO entities (id, entity_type, canonical_name, description, aliases, external_ids, first_observed_at, updated_at, metadata)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        [
                            (
                                e["id"],
                                e.get("entity_type", "concept"),
                                e.get("canonical_name") or e["id"],
                                e.get("description") or "",
                                Jsonb(_as_json_list(e.get("aliases"))),
                                Jsonb(_as_json_dict(e.get("external_ids"))),
                                e.get("first_observed_at") or utc_now_iso(),
                                e.get("updated_at") or utc_now_iso(),
                                Jsonb(_as_json_dict(e.get("metadata"))),
                            )
                            for e in entities
                            if e.get("id")
                        ],
                    )
                if events:
                    cur.executemany(
                        """
                        INSERT INTO events (id, event_type, summary, event_time, event_time_precision, location, status, confidence, first_observed_at, updated_at, metadata)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        [
                            (
                                ev["id"],
                                ev.get("event_type", "incident"),
                                ev.get("summary") or "",
                                ev.get("event_time"),
                                ev.get("event_time_precision") or "day",
                                ev.get("location"),
                                ev.get("status") or "reported",
                                float(ev.get("confidence") or 0.8),
                                ev.get("first_observed_at") or utc_now_iso(),
                                ev.get("updated_at") or utc_now_iso(),
                                Jsonb(_as_json_dict(ev.get("metadata"))),
                            )
                            for ev in events
                            if ev.get("id")
                        ],
                    )
                if articles:
                    cur.executemany(
                        """
                        INSERT INTO articles (id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash, author, language, published_at, ingested_at, feed_source, extraction_status, metadata)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (url) DO NOTHING
                        """,
                        [
                            (
                                a["id"],
                                a["url"],
                                a.get("url_hash") or "",
                                a.get("publisher"),
                                a.get("headline"),
                                a.get("summary"),
                                a.get("content_excerpt"),
                                a.get("content_hash"),
                                a.get("author"),
                                a.get("language") or "en",
                                a.get("published_at"),
                                a.get("ingested_at") or utc_now_iso(),
                                a.get("feed_source"),
                                a.get("extraction_status") or "extracted",
                                Jsonb(_as_json_dict(a.get("metadata"))),
                            )
                            for a in articles
                            if a.get("id") and a.get("url")
                        ],
                    )
                if relationships:
                    cur.executemany(
                        """
                        INSERT INTO relationships (id, source_id, target_id, relationship_type, description, source_article_id, first_observed_at, updated_at, metadata)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (source_id, target_id, relationship_type) DO NOTHING
                        """,
                        [
                            (
                                r["id"],
                                r["source_id"],
                                r["target_id"],
                                r.get("relationship_type", "RELATED_TO"),
                                r.get("description") or "",
                                r.get("source_article_id"),
                                r.get("first_observed_at") or utc_now_iso(),
                                r.get("updated_at") or utc_now_iso(),
                                Jsonb(_as_json_dict(r.get("metadata"))),
                            )
                            for r in relationships
                            if r.get("id") and r.get("source_id") and r.get("target_id")
                        ],
                    )
                if claims:
                    cur.executemany(
                        """
                        INSERT INTO claims (id, claim_text, subject_entity_id, predicate, object_entity_id, source_article_id, attribution, claim_type, confidence, event_id, observed_at, metadata)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        [
                            (
                                c["id"],
                                c["claim_text"],
                                c.get("subject_entity_id"),
                                c.get("predicate"),
                                c.get("object_entity_id"),
                                c["source_article_id"],
                                c.get("attribution"),
                                c.get("claim_type") or "media_report",
                                float(c.get("confidence") or 0.8),
                                c.get("event_id"),
                                c.get("observed_at") or utc_now_iso(),
                                Jsonb(_as_json_dict(c.get("metadata"))),
                            )
                            for c in claims
                            if c.get("id") and c.get("source_article_id") and c.get("claim_text")
                        ],
                    )
                if eel:
                    cur.executemany(
                        """
                        INSERT INTO entity_event_links (entity_id, event_id, role, source_article_id)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (entity_id, event_id, role) DO NOTHING
                        """,
                        [
                            (
                                link["entity_id"],
                                link["event_id"],
                                link.get("role") or "participant",
                                link.get("source_article_id"),
                            )
                            for link in eel
                            if link.get("entity_id") and link.get("event_id")
                        ],
                    )

            logger.info(
                f"PostgreSQL seeded from demo_seed.json.gz: {len(entities)} entities, "
                f"{len(relationships)} relationships, {len(articles)} articles, {len(claims)} claims."
            )
            return True
        except Exception as e:
            logger.warning(f"Notice: Could not seed from demo_seed.json.gz: {e}")
            return False


def seed_from_graph_json_if_empty() -> None:
    """If database has 0 entities, seed from existing graph.json to preserve historical baseline."""
    with get_db() as conn:
        count = conn.execute("SELECT COUNT(*) AS cnt FROM entities").fetchone()["cnt"]
        if count > 0:
            return

        graph_file = settings.data_dir.parent / "graph.json"
        if not graph_file.exists():
            return

        try:
            with open(graph_file, "r", encoding="utf-8") as f:
                data = json.load(f)

            now = data.get("generated_at", utc_now_iso())
            nodes = data.get("nodes", [])
            links = data.get("links", [])

            entity_params = [
                (
                    node["id"],
                    node.get("type", "concept"),
                    node.get("label", node["id"]),
                    node.get("description", ""),
                    Jsonb([node.get("label", node["id"])]),
                    now,
                    now,
                )
                for node in nodes
                if node.get("id")
            ]

            rel_params = [
                (
                    f"{link['source']}_{link.get('type', 'RELATED_TO')}_{link['target']}",
                    link["source"],
                    link["target"],
                    link.get("type", "RELATED_TO"),
                    link.get("description", ""),
                    now,
                    now,
                )
                for link in links
                if link.get("source") and link.get("target") and link["source"] != link["target"]
            ]

            with conn.cursor() as cur:
                if entity_params:
                    cur.executemany(
                        """
                        INSERT INTO entities (id, entity_type, canonical_name, description, aliases, first_observed_at, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        entity_params,
                    )
                if rel_params:
                    cur.executemany(
                        """
                        INSERT INTO relationships (id, source_id, target_id, relationship_type, description, first_observed_at, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (source_id, target_id, relationship_type) DO NOTHING
                        """,
                        rel_params,
                    )
            logger.info(
                f"PostgreSQL seeded from graph.json: {len(entity_params)} entities, {len(rel_params)} relationships."
            )
        except Exception as e:
            logger.warning(f"Notice: Could not seed from graph.json: {e}")


# ---------------------------------------------------------------------------
# Data Access Methods
# ---------------------------------------------------------------------------


class GraphStore:
    """Data access repository for entities, events, relationships, articles, chat, and ingestion state."""

    # -----------------------------------------------------------------------
    # Entities
    # -----------------------------------------------------------------------

    @staticmethod
    def upsert_entity(entity: Entity, conn: Optional[psycopg.Connection] = None) -> None:
        GraphStore.upsert_entities_batch([entity], conn=conn)

    @staticmethod
    def upsert_entities_batch(
        entities: list[Entity],
        conn: Optional[psycopg.Connection] = None,
        sync_kuzu: bool = True,
    ) -> None:
        if not entities:
            return

        sql = """
            INSERT INTO entities (id, entity_type, canonical_name, description, aliases, external_ids, first_observed_at, updated_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                entity_type = EXCLUDED.entity_type,
                canonical_name = EXCLUDED.canonical_name,
                description = COALESCE(NULLIF(EXCLUDED.description, ''), entities.description),
                aliases = EXCLUDED.aliases,
                external_ids = EXCLUDED.external_ids,
                updated_at = EXCLUDED.updated_at,
                metadata = EXCLUDED.metadata
        """
        params = [
            (
                e.id,
                e.entity_type,
                e.canonical_name,
                e.description,
                Jsonb(e.aliases),
                Jsonb(e.external_ids),
                e.first_observed_at,
                e.updated_at,
                Jsonb(e.metadata),
            )
            for e in entities
        ]

        if conn is not None:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
        else:
            with get_db() as c:
                with c.cursor() as cur:
                    cur.executemany(sql, params)

        if sync_kuzu and getattr(settings, "use_kuzu", True):
            try:
                from server.kuzu_store import KuzuGraphEngine

                KuzuGraphEngine.upsert_entities_batch(
                    [
                        {
                            "entity_id": e.id,
                            "canonical_name": e.canonical_name,
                            "entity_type": e.entity_type,
                            "description": e.description or "",
                        }
                        for e in entities
                    ]
                )
            except Exception as e:
                logger.warning(f"[GraphStore] Kuzu batch entity sync warning: {e}")

    @staticmethod
    def get_entity(entity_id: str, conn: Optional[psycopg.Connection] = None) -> Optional[dict]:
        sql = "SELECT * FROM entities WHERE id = %s"
        if conn is not None:
            row = conn.execute(sql, (entity_id,)).fetchone()
        else:
            with get_db() as c:
                row = c.execute(sql, (entity_id,)).fetchone()
        if not row:
            return None
        d = _serialize_row(row)
        d["aliases"] = _as_json_list(d.get("aliases"))
        d["external_ids"] = _as_json_dict(d.get("external_ids"))
        d["metadata"] = _as_json_dict(d.get("metadata"))
        return d

    @staticmethod
    def get_entities_by_ids(
        entity_ids: list[str],
        conn: Optional[psycopg.Connection] = None,
    ) -> dict[str, dict]:
        """Batch-fetch entities by ID in a single query."""
        if not entity_ids:
            return {}
        unique_ids = list(dict.fromkeys(entity_ids))
        sql = "SELECT * FROM entities WHERE id = ANY(%s)"
        if conn is not None:
            rows = conn.execute(sql, (unique_ids,)).fetchall()
        else:
            with get_db() as c:
                rows = c.execute(sql, (unique_ids,)).fetchall()

        result: dict[str, dict] = {}
        for row in rows:
            d = _serialize_row(row)
            d["aliases"] = _as_json_list(d.get("aliases"))
            d["external_ids"] = _as_json_dict(d.get("external_ids"))
            d["metadata"] = _as_json_dict(d.get("metadata"))
            result[d["id"]] = d
        return result

    @staticmethod
    def get_top_entities(limit: int = 10) -> list[dict]:
        """Return top entities ordered by relationship degree."""
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT e.* FROM entities e
                LEFT JOIN (
                    SELECT entity_id, COUNT(*) AS deg FROM (
                        SELECT source_id AS entity_id FROM relationships
                        UNION ALL
                        SELECT target_id AS entity_id FROM relationships
                    ) AS all_edges
                    GROUP BY entity_id
                ) AS d ON e.id = d.entity_id
                ORDER BY COALESCE(d.deg, 0) DESC, e.updated_at DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
            res = []
            for r in rows:
                d = _serialize_row(r)
                d["aliases"] = _as_json_list(d.get("aliases"))
                d["external_ids"] = _as_json_dict(d.get("external_ids"))
                d["metadata"] = _as_json_dict(d.get("metadata"))
                res.append(d)
            return res


    @staticmethod
    def search_entities(
        query: str,
        limit: int = 20,
        conn: Optional[psycopg.Connection] = None,
    ) -> list[dict]:
        clean = (query or "").strip()
        if not clean:
            return []

        def _run(c: psycopg.Connection) -> list[dict]:
            # 1. PostgreSQL full-text search via GIN-indexed search_vector
            rows = c.execute(
                """
                SELECT *, ts_rank(search_vector, plainto_tsquery('english', %s)) AS rank
                FROM entities
                WHERE search_vector @@ plainto_tsquery('english', %s)
                ORDER BY rank DESC, updated_at DESC
                LIMIT %s
                """,
                (clean, clean, limit),
            ).fetchall()

            if not rows:
                # 2. Fallback to case-insensitive substring matching
                escaped = _escape_like(clean)
                pattern = f"%{escaped}%"
                rows = c.execute(
                    """
                    SELECT * FROM entities
                    WHERE id ILIKE %s ESCAPE '\\'
                       OR canonical_name ILIKE %s ESCAPE '\\'
                       OR aliases::text ILIKE %s ESCAPE '\\'
                    ORDER BY updated_at DESC
                    LIMIT %s
                    """,
                    (pattern, pattern, pattern, limit),
                ).fetchall()

            res = []
            for r in rows:
                d = _serialize_row(r)
                d.pop("rank", None)
                d["aliases"] = _as_json_list(d.get("aliases"))
                d["external_ids"] = _as_json_dict(d.get("external_ids"))
                d["metadata"] = _as_json_dict(d.get("metadata"))
                res.append(d)
            return res

        if conn is not None:
            return _run(conn)
        with get_db() as c:
            return _run(c)

    @staticmethod
    def search_entities_batch(
        phrases: list[str],
        limit: int = 15,
        conn: Optional[psycopg.Connection] = None,
    ) -> list[dict]:
        """Batch-search entities across candidate phrases, ranked by exact/alias/FTS relevance."""
        clean_phrases = [p.strip() for p in phrases if p and p.strip()]
        if not clean_phrases:
            return []

        lower_phrases = list(dict.fromkeys(p.lower() for p in clean_phrases))
        slug_phrases = list(dict.fromkeys(re.sub(r"[-\s]+", "-", re.sub(r"[^\w\s-]", "", p.lower())).strip("-") for p in clean_phrases))
        slug_phrases = [s for s in slug_phrases if s]
        prefix_patterns = [f"{_escape_like(p)}%" for p in clean_phrases if len(p) >= 3]
        word_patterns = [f"% {_escape_like(p)}%" for p in clean_phrases if len(p) >= 3]
        substr_patterns = [f"%{_escape_like(p)}%" for p in clean_phrases if len(p) >= 5]

        def _run(c: psycopg.Connection) -> list[dict]:
            rows = c.execute(
                """
                WITH matched AS (
                    SELECT e.*,
                           CASE
                               WHEN e.id = ANY(%s) OR LOWER(e.canonical_name) = ANY(%s) THEN 100
                               WHEN EXISTS (
                                   SELECT 1 FROM jsonb_array_elements_text(e.aliases) AS a
                                   WHERE LOWER(a) = ANY(%s)
                               ) THEN 90
                               WHEN EXISTS (
                                   SELECT 1 FROM unnest(%s::text[]) AS q
                                   WHERE e.search_vector @@ plainto_tsquery('english', q)
                               ) THEN 75
                               WHEN LOWER(e.canonical_name) LIKE ANY(%s)
                                 OR LOWER(e.canonical_name) LIKE ANY(%s) THEN 55
                               WHEN cardinality(%s::text[]) > 0
                                AND (e.canonical_name ILIKE ANY(%s) OR e.aliases::text ILIKE ANY(%s)) THEN 25
                               ELSE 0
                           END AS match_score
                    FROM entities e
                    WHERE e.id = ANY(%s)
                       OR LOWER(e.canonical_name) = ANY(%s)
                       OR EXISTS (
                           SELECT 1 FROM jsonb_array_elements_text(e.aliases) AS a
                           WHERE LOWER(a) = ANY(%s)
                       )
                       OR EXISTS (
                           SELECT 1 FROM unnest(%s::text[]) AS q
                           WHERE e.search_vector @@ plainto_tsquery('english', q)
                       )
                       OR (cardinality(%s::text[]) > 0 AND (LOWER(e.canonical_name) LIKE ANY(%s) OR LOWER(e.canonical_name) LIKE ANY(%s)))
                       OR (cardinality(%s::text[]) > 0 AND (e.canonical_name ILIKE ANY(%s) OR e.aliases::text ILIKE ANY(%s)))
                )
                SELECT m.*
                FROM matched m
                WHERE m.match_score > 0
                ORDER BY m.match_score DESC, m.updated_at DESC
                LIMIT %s
                """,
                (
                    slug_phrases,
                    lower_phrases,
                    lower_phrases,
                    lower_phrases,
                    prefix_patterns or ["__never__"],
                    word_patterns or ["__never__"],
                    substr_patterns,
                    substr_patterns or ["__never__"],
                    substr_patterns or ["__never__"],
                    slug_phrases,
                    lower_phrases,
                    lower_phrases,
                    lower_phrases,
                    prefix_patterns,
                    prefix_patterns or ["__never__"],
                    word_patterns or ["__never__"],
                    substr_patterns,
                    substr_patterns or ["__never__"],
                    substr_patterns or ["__never__"],
                    limit,
                ),
            ).fetchall()

            res = []
            for r in rows:
                d = _serialize_row(r)
                d.pop("match_score", None)
                d["aliases"] = _as_json_list(d.get("aliases"))
                d["external_ids"] = _as_json_dict(d.get("external_ids"))
                d["metadata"] = _as_json_dict(d.get("metadata"))
                res.append(d)
            return res

        if conn is not None:
            return _run(conn)
        with get_db() as c:
            return _run(c)

    @staticmethod
    def search_graph_evidence_by_text(keywords: list[str], limit: int = 8) -> dict[str, Any]:
        """Search events, claims, and articles via GIN FTS / keywords when entity lookup needs enrichment."""
        clean_kw = [k.strip() for k in keywords if k and len(k.strip()) >= 3][:8]
        if not clean_kw:
            return {"events": [], "claims": [], "articles": [], "entity_ids": []}

        ts_query = " OR ".join(re.sub(r"[^\w\s-]", "", k) for k in clean_kw if re.sub(r"[^\w\s-]", "", k))
        like_patterns = [f"%{_escape_like(k)}%" for k in clean_kw]

        with get_db() as conn:
            ev_rows = conn.execute(
                """
                SELECT ev.*, ts_rank(ev.search_vector, websearch_to_tsquery('english', %s)) AS rank
                FROM events ev
                WHERE ev.search_vector @@ websearch_to_tsquery('english', %s)
                   OR ev.summary ILIKE ANY(%s)
                ORDER BY rank DESC, ev.updated_at DESC
                LIMIT %s
                """,
                (ts_query, ts_query, like_patterns, limit),
            ).fetchall() if ts_query else []

            claim_rows = conn.execute(
                """
                SELECT c.*, a.headline, a.publisher, a.url, a.published_at
                FROM claims c
                JOIN articles a ON c.source_article_id = a.id
                WHERE c.claim_text ILIKE ANY(%s)
                ORDER BY c.observed_at DESC
                LIMIT %s
                """,
                (like_patterns, limit),
            ).fetchall()

            art_rows = conn.execute(
                """
                SELECT a.*, ts_rank(
                    to_tsvector('english', COALESCE(a.headline, '') || ' ' || COALESCE(a.summary, '')),
                    websearch_to_tsquery('english', %s)
                ) AS rank
                FROM articles a
                WHERE a.extraction_status = 'extracted'
                  AND (
                      to_tsvector('english', COALESCE(a.headline, '') || ' ' || COALESCE(a.summary, '')) @@ websearch_to_tsquery('english', %s)
                      OR a.headline ILIKE ANY(%s)
                  )
                ORDER BY rank DESC, a.ingested_at DESC
                LIMIT %s
                """,
                (ts_query, ts_query, like_patterns, limit),
            ).fetchall() if ts_query else []

            events = []
            for r in ev_rows:
                d = _serialize_row(r)
                d.pop("rank", None)
                events.append(d)

            claims = [_serialize_row(r) for r in claim_rows]

            articles = []
            for r in art_rows:
                d = _serialize_row(r)
                d.pop("rank", None)
                articles.append(d)

            linked_eids: list[str] = []
            for c in claims:
                for col in ("subject_entity_id", "object_entity_id"):
                    if c.get(col) and c[col] not in linked_eids:
                        linked_eids.append(c[col])

            if events:
                ev_ids = [e["id"] for e in events]
                eel_rows = conn.execute(
                    "SELECT DISTINCT entity_id FROM entity_event_links WHERE event_id = ANY(%s) LIMIT 12",
                    (ev_ids,),
                ).fetchall()
                for row in eel_rows:
                    if row["entity_id"] not in linked_eids:
                        linked_eids.append(row["entity_id"])

            return {
                "events": events,
                "claims": claims,
                "articles": articles,
                "entity_ids": linked_eids[:12],
            }

    @staticmethod
    def get_latest_graph_timestamp() -> str:
        """Return latest mutation timestamp across entities, events, and relationships."""
        with get_db() as conn:
            row = conn.execute(
                """
                SELECT MAX(ts) AS latest_ts FROM (
                    SELECT MAX(updated_at) AS ts FROM entities
                    UNION ALL
                    SELECT MAX(updated_at) AS ts FROM events
                    UNION ALL
                    SELECT MAX(updated_at) AS ts FROM relationships
                ) AS t
                """
            ).fetchone()
            ts = row["latest_ts"] if row and row["latest_ts"] else utc_now_iso()
            return str(_to_iso(ts))

    @staticmethod
    def get_cached_query(cache_key: str) -> Optional[dict]:
        with get_db() as conn:
            row = conn.execute(
                """
                SELECT * FROM query_cache
                WHERE cache_key = %s AND expires_at > NOW()
                """,
                (cache_key,),
            ).fetchone()
            if not row:
                return None
            d = _serialize_row(row)
            d["citations"] = _as_json_list(d.get("citations"))
            d["entity_ids"] = _as_json_list(d.get("entity_ids"))
            d["event_ids"] = _as_json_list(d.get("event_ids"))
            d["research_metadata"] = _as_json_dict(d.get("research_metadata"))
            return d

    @staticmethod
    def set_cached_query(
        cache_key: str,
        answer: str,
        citations: list[dict],
        entity_ids: list[str],
        event_ids: list[str],
        research_metadata: dict,
        ttl_seconds: int = 900,
    ) -> None:
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=max(60, ttl_seconds))
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO query_cache (cache_key, answer, citations, entity_ids, event_ids, research_metadata, created_at, expires_at)
                VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s)
                ON CONFLICT (cache_key) DO UPDATE SET
                    answer = EXCLUDED.answer,
                    citations = EXCLUDED.citations,
                    entity_ids = EXCLUDED.entity_ids,
                    event_ids = EXCLUDED.event_ids,
                    research_metadata = EXCLUDED.research_metadata,
                    created_at = NOW(),
                    expires_at = EXCLUDED.expires_at
                """,
                (
                    cache_key,
                    answer,
                    Jsonb(citations),
                    Jsonb(entity_ids),
                    Jsonb(event_ids),
                    Jsonb(research_metadata),
                    expires_at,
                ),
            )


    # -----------------------------------------------------------------------
    # Events & Entity-Event Links
    # -----------------------------------------------------------------------

    @staticmethod
    def upsert_event(event: Event, conn: Optional[psycopg.Connection] = None) -> None:
        GraphStore.upsert_events_batch([event], conn=conn)

    @staticmethod
    def upsert_events_batch(
        events: list[Event],
        conn: Optional[psycopg.Connection] = None,
    ) -> None:
        if not events:
            return

        sql = """
            INSERT INTO events (id, event_type, summary, event_time, event_time_precision, location, status, confidence, first_observed_at, updated_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                event_type = EXCLUDED.event_type,
                summary = EXCLUDED.summary,
                event_time = COALESCE(EXCLUDED.event_time, events.event_time),
                event_time_precision = EXCLUDED.event_time_precision,
                location = COALESCE(EXCLUDED.location, events.location),
                status = EXCLUDED.status,
                confidence = EXCLUDED.confidence,
                updated_at = EXCLUDED.updated_at,
                metadata = EXCLUDED.metadata
        """
        params = [
            (
                ev.id,
                ev.event_type,
                ev.summary,
                ev.event_time,
                ev.event_time_precision,
                ev.location,
                ev.status,
                ev.confidence,
                ev.first_observed_at,
                ev.updated_at,
                Jsonb(ev.metadata),
            )
            for ev in events
        ]

        if conn is not None:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
        else:
            with get_db() as c:
                with c.cursor() as cur:
                    cur.executemany(sql, params)

    @staticmethod
    def upsert_entity_event_links_batch(
        links: list[tuple[str, str, str, Optional[str]]],
        conn: Optional[psycopg.Connection] = None,
    ) -> None:
        if not links:
            return
        sql = """
            INSERT INTO entity_event_links (entity_id, event_id, role, source_article_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (entity_id, event_id, role) DO NOTHING
        """
        if conn is not None:
            with conn.cursor() as cur:
                cur.executemany(sql, links)
        else:
            with get_db() as c:
                with c.cursor() as cur:
                    cur.executemany(sql, links)

    @staticmethod
    def get_event(event_id: str) -> Optional[dict]:
        with get_db() as conn:
            row = conn.execute("SELECT * FROM events WHERE id = %s", (event_id,)).fetchone()
            if not row:
                return None
            d = _serialize_row(row)
            d["metadata"] = _as_json_dict(d.get("metadata"))
            return d

    @staticmethod
    def get_recent_events(
        days: int = 7,
        limit: int = 200,
        conn: Optional[psycopg.Connection] = None,
    ) -> list[dict]:
        """Fetch recent events for cross-outlet event deduplication."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, days))
        sql = """
            SELECT id, event_type, summary, event_time, location
            FROM events
            WHERE updated_at >= %s
            ORDER BY updated_at DESC
            LIMIT %s
        """
        if conn is not None:
            rows = conn.execute(sql, (cutoff, limit)).fetchall()
        else:
            with get_db() as c:
                rows = c.execute(sql, (cutoff, limit)).fetchall()
        return [_serialize_row(r) for r in rows]

    @staticmethod
    def get_events_for_entities(entity_ids: list[str], limit: int = 10) -> list[dict]:
        if not entity_ids:
            return []
        like_patterns = [f"%{_escape_like(eid)}%" for eid in entity_ids[:5]]
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT ev.*
                FROM events ev
                LEFT JOIN entity_event_links eel ON ev.id = eel.event_id
                WHERE eel.entity_id = ANY(%s)
                   OR ev.summary ILIKE ANY(%s)
                ORDER BY ev.updated_at DESC
                LIMIT %s
                """,
                (entity_ids, like_patterns, limit),
            ).fetchall()
            res = []
            for r in rows:
                d = _serialize_row(r)
                d["metadata"] = _as_json_dict(d.get("metadata"))
                res.append(d)
            return res


    # -----------------------------------------------------------------------
    # Relationships
    # -----------------------------------------------------------------------

    @staticmethod
    def upsert_relationship(rel: Relationship, conn: Optional[psycopg.Connection] = None) -> None:
        GraphStore.upsert_relationships_batch([rel], conn=conn)

    @staticmethod
    def upsert_relationships_batch(
        rels: list[Relationship],
        conn: Optional[psycopg.Connection] = None,
        sync_kuzu: bool = True,
    ) -> None:
        if not rels:
            return

        sql = """
            INSERT INTO relationships (id, source_id, target_id, relationship_type, description, source_article_id, first_observed_at, updated_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_id, target_id, relationship_type) DO UPDATE SET
                description = COALESCE(NULLIF(EXCLUDED.description, ''), relationships.description),
                source_article_id = COALESCE(EXCLUDED.source_article_id, relationships.source_article_id),
                updated_at = EXCLUDED.updated_at,
                metadata = EXCLUDED.metadata
        """
        params = [
            (
                r.id,
                r.source_id,
                r.target_id,
                r.relationship_type,
                r.description,
                r.source_article_id,
                r.first_observed_at,
                r.updated_at,
                Jsonb(r.metadata),
            )
            for r in rels
        ]

        if conn is not None:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
        else:
            with get_db() as c:
                with c.cursor() as cur:
                    cur.executemany(sql, params)

        if sync_kuzu and getattr(settings, "use_kuzu", True):
            try:
                from server.kuzu_store import KuzuGraphEngine

                KuzuGraphEngine.upsert_relationships_batch(
                    [
                        {
                            "source_id": r.source_id,
                            "target_id": r.target_id,
                            "relationship_type": r.relationship_type,
                            "description": r.description or "",
                        }
                        for r in rels
                    ]
                )
            except Exception as e:
                logger.warning(f"[GraphStore] Kuzu batch relationship sync warning: {e}")

    @staticmethod
    def get_relationships_for_entity(entity_id: str) -> list[dict]:
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT r.*,
                       e1.canonical_name AS source_name, e1.entity_type AS source_type,
                       e2.canonical_name AS target_name, e2.entity_type AS target_type
                FROM relationships r
                LEFT JOIN entities e1 ON r.source_id = e1.id
                LEFT JOIN entities e2 ON r.target_id = e2.id
                WHERE r.source_id = %s OR r.target_id = %s
                ORDER BY r.updated_at DESC
                """,
                (entity_id, entity_id),
            ).fetchall()
            return [_serialize_row(r) for r in rows]

    # -----------------------------------------------------------------------
    # Claims
    # -----------------------------------------------------------------------

    @staticmethod
    def insert_claims_batch(
        claims: list[Claim],
        conn: Optional[psycopg.Connection] = None,
    ) -> None:
        if not claims:
            return
        sql = """
            INSERT INTO claims (id, claim_text, subject_entity_id, predicate, object_entity_id, source_article_id, attribution, claim_type, confidence, event_id, observed_at, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
        """
        params = [
            (
                c.id,
                c.claim_text,
                c.subject_entity_id,
                c.predicate,
                c.object_entity_id,
                c.source_article_id,
                c.attribution,
                c.claim_type,
                c.confidence,
                c.event_id,
                c.observed_at,
                Jsonb(c.metadata),
            )
            for c in claims
        ]
        if conn is not None:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
        else:
            with get_db() as c:
                with c.cursor() as cur:
                    cur.executemany(sql, params)

    @staticmethod
    def get_claims_and_evidence(entity_ids: list[str], limit: int = 15) -> list[dict]:
        if not entity_ids:
            return []
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT c.*, a.headline, a.publisher, a.url, a.published_at
                FROM claims c
                JOIN articles a ON c.source_article_id = a.id
                WHERE c.subject_entity_id = ANY(%s)
                   OR c.object_entity_id = ANY(%s)
                ORDER BY c.observed_at DESC
                LIMIT %s
                """,
                (entity_ids, entity_ids, limit),
            ).fetchall()
            return [_serialize_row(r) for r in rows]

    # -----------------------------------------------------------------------
    # Articles
    # -----------------------------------------------------------------------

    @staticmethod
    def upsert_article(article: Article, conn: Optional[psycopg.Connection] = None) -> bool:
        """Insert new article or update extraction_status if existing. Returns True if inserted."""

        def _run(c: psycopg.Connection) -> bool:
            existing = c.execute(
                "SELECT id FROM articles WHERE url = %s",
                (article.url,),
            ).fetchone()
            if existing:
                article.id = existing["id"]
                c.execute(
                    """
                    UPDATE articles
                    SET extraction_status = %s,
                        content_excerpt = COALESCE(NULLIF(%s, ''), content_excerpt),
                        content_hash = COALESCE(%s, content_hash),
                        metadata = %s
                    WHERE url = %s
                    """,
                    (
                        article.extraction_status,
                        article.content_excerpt or "",
                        article.content_hash,
                        Jsonb(article.metadata),
                        article.url,
                    ),
                )
                return False

            c.execute(
                """
                INSERT INTO articles (id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash, author, language, published_at, ingested_at, feed_source, extraction_status, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    article.id,
                    article.url,
                    article.url_hash,
                    article.publisher,
                    article.headline,
                    article.summary,
                    article.content_excerpt,
                    article.content_hash,
                    article.author,
                    article.language,
                    article.published_at,
                    article.ingested_at,
                    article.feed_source,
                    article.extraction_status,
                    Jsonb(article.metadata),
                ),
            )
            return True

        if conn is not None:
            return _run(conn)
        with get_db() as c:
            return _run(c)

    @staticmethod
    def upsert_articles_batch(
        articles: list[Article],
        conn: Optional[psycopg.Connection] = None,
    ) -> dict[str, str]:
        """Batch upsert articles, returning mapping of url -> persisted article.id."""
        if not articles:
            return {}

        urls = [a.url for a in articles]

        def _run(c: psycopg.Connection) -> dict[str, str]:
            existing_rows = c.execute(
                "SELECT id, url FROM articles WHERE url = ANY(%s)",
                (urls,),
            ).fetchall()
            url_to_id = {r["url"]: r["id"] for r in existing_rows}
            for a in articles:
                if a.url in url_to_id:
                    a.id = url_to_id[a.url]

            sql = """
                INSERT INTO articles (id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash, author, language, published_at, ingested_at, feed_source, extraction_status, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (url) DO UPDATE SET
                    extraction_status = EXCLUDED.extraction_status,
                    content_excerpt = COALESCE(NULLIF(EXCLUDED.content_excerpt, ''), articles.content_excerpt),
                    content_hash = COALESCE(EXCLUDED.content_hash, articles.content_hash),
                    metadata = EXCLUDED.metadata
            """
            params = [
                (
                    a.id,
                    a.url,
                    a.url_hash,
                    a.publisher,
                    a.headline,
                    a.summary,
                    a.content_excerpt,
                    a.content_hash,
                    a.author,
                    a.language,
                    a.published_at,
                    a.ingested_at,
                    a.feed_source,
                    a.extraction_status,
                    Jsonb(a.metadata),
                )
                for a in articles
            ]
            with c.cursor() as cur:
                cur.executemany(sql, params)
            return {a.url: a.id for a in articles}

        if conn is not None:
            return _run(conn)
        with get_db() as c:
            return _run(c)

    @staticmethod
    def get_article(article_id: str) -> Optional[dict]:
        with get_db() as conn:
            row = conn.execute("SELECT * FROM articles WHERE id = %s", (article_id,)).fetchone()
            return _serialize_row(row) if row else None

    @staticmethod
    def article_exists_by_url(url: str) -> bool:
        with get_db() as conn:
            row = conn.execute("SELECT 1 AS ok FROM articles WHERE url = %s", (url,)).fetchone()
            return row is not None

    @staticmethod
    def article_extracted_by_url(url: str) -> bool:
        with get_db() as conn:
            row = conn.execute(
                "SELECT 1 AS ok FROM articles WHERE url = %s AND extraction_status = 'extracted'",
                (url,),
            ).fetchone()
            return row is not None

    @staticmethod
    def get_extracted_urls(urls: list[str]) -> set[str]:
        """Batch check which URLs are already processed or exhausted extraction retries."""
        if not urls:
            return set()
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT url FROM articles
                WHERE url = ANY(%s)
                  AND (
                      extraction_status IN ('extracted', 'dedup_skipped', 'skipped_low_content')
                      OR (
                          extraction_status = 'failed'
                          AND COALESCE((metadata->>'extraction_attempts')::int, 0) >= 3
                      )
                  )
                """,
                (urls,),
            ).fetchall()
            return {r["url"] for r in rows}

    @staticmethod
    def insert_pending_articles_batch(articles: list[Article]) -> int:
        """Persist newly discovered articles as 'pending' without overwriting already processed ones."""
        if not articles:
            return 0
        sql = """
            INSERT INTO articles (id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash, author, language, published_at, ingested_at, feed_source, extraction_status, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (url) DO NOTHING
        """
        params = [
            (
                a.id,
                a.url,
                a.url_hash,
                a.publisher,
                a.headline,
                a.summary,
                a.content_excerpt,
                a.content_hash,
                a.author,
                a.language,
                a.published_at,
                a.ingested_at,
                a.feed_source,
                "pending",
                Jsonb(a.metadata),
            )
            for a in articles
        ]
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
            return len(articles)

    @staticmethod
    def get_pending_articles_fair(limit: int = 50) -> list[Article]:
        """Select pending/retryable articles round-robin across feed_source, prioritizing pending over failed."""
        with get_db() as conn:
            rows = conn.execute(
                """
                WITH ranked AS (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY COALESCE(feed_source, '')
                               ORDER BY
                                   (CASE WHEN extraction_status = 'pending' THEN 0 ELSE 1 END) ASC,
                                   published_at DESC NULLS LAST,
                                   ingested_at DESC
                           ) AS feed_rank
                    FROM articles
                    WHERE extraction_status = 'pending'
                       OR (
                           extraction_status = 'failed'
                           AND COALESCE((metadata->>'extraction_attempts')::int, 0) < 3
                       )
                )
                SELECT id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash,
                       author, language, published_at, ingested_at, feed_source, extraction_status, metadata
                FROM ranked
                ORDER BY
                    feed_rank ASC,
                    (CASE WHEN extraction_status = 'pending' THEN 0 ELSE 1 END) ASC,
                    published_at DESC NULLS LAST,
                    ingested_at DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
            result: list[Article] = []
            for r in rows:
                d = _serialize_row(r)
                d["metadata"] = _as_json_dict(d.get("metadata"))
                result.append(Article(**d))
            return result

    @staticmethod
    def get_existing_content_hashes(hashes: list[str]) -> dict[str, str]:
        """Return mapping of content_hash -> existing extracted article ID."""
        clean_hashes = [h for h in hashes if h]
        if not clean_hashes:
            return {}
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT content_hash, id
                FROM articles
                WHERE content_hash = ANY(%s)
                  AND extraction_status = 'extracted'
                """,
                (clean_hashes,),
            ).fetchall()
            return {r["content_hash"]: r["id"] for r in rows if r.get("content_hash")}

    @staticmethod
    def get_recent_extracted_summaries(hours: int = 48, limit: int = 200) -> list[dict]:
        """Fetch recent extracted articles for near-duplicate syndication detection."""
        cutoff = datetime.now(timezone.utc) - timedelta(hours=max(1, hours))
        with get_db() as conn:
            rows = conn.execute(
                """
                SELECT id, headline, content_excerpt
                FROM articles
                WHERE extraction_status = 'extracted'
                  AND ingested_at >= %s
                ORDER BY ingested_at DESC
                LIMIT %s
                """,
                (cutoff, limit),
            ).fetchall()
            return [_serialize_row(r) for r in rows]

    @staticmethod
    def get_feed_cache(feed_url: str) -> Optional[dict]:
        with get_db() as conn:
            row = conn.execute(
                "SELECT feed_url, etag, last_modified FROM feed_cache WHERE feed_url = %s",
                (feed_url,),
            ).fetchone()
            return dict(row) if row else None

    @staticmethod
    def upsert_feed_cache(feed_url: str, etag: Optional[str], last_modified: Optional[str]) -> None:
        if not etag and not last_modified:
            return
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO feed_cache (feed_url, etag, last_modified, updated_at)
                VALUES (%s, %s, %s, NOW())
                ON CONFLICT (feed_url) DO UPDATE SET
                    etag = COALESCE(EXCLUDED.etag, feed_cache.etag),
                    last_modified = COALESCE(EXCLUDED.last_modified, feed_cache.last_modified),
                    updated_at = NOW()
                """,
                (feed_url, etag, last_modified),
            )

    @staticmethod
    def get_recent_articles_for_entities(entity_ids: list[str], limit: int = 10) -> list[dict]:
        with get_db() as conn:
            if not entity_ids:
                rows = conn.execute(
                    "SELECT * FROM articles ORDER BY ingested_at DESC LIMIT %s",
                    (limit,),
                ).fetchall()
                return [_serialize_row(r) for r in rows]

            rows = conn.execute(
                """
                SELECT DISTINCT a.*
                FROM articles a
                LEFT JOIN claims c ON a.id = c.source_article_id
                LEFT JOIN relationships r ON a.id = r.source_article_id
                WHERE c.subject_entity_id = ANY(%s)
                   OR c.object_entity_id = ANY(%s)
                   OR r.source_id = ANY(%s)
                   OR r.target_id = ANY(%s)
                ORDER BY a.ingested_at DESC
                LIMIT %s
                """,
                (entity_ids, entity_ids, entity_ids, entity_ids, limit),
            ).fetchall()
            return [_serialize_row(r) for r in rows]

    # -----------------------------------------------------------------------
    # Graph Queries
    # -----------------------------------------------------------------------

    @staticmethod
    def get_all_graph_data(limit_nodes: int = 500) -> dict:
        """Return top-degree nodes and connecting links formatted for 3D force graph visualization."""
        with get_db() as conn:
            total_entities = conn.execute("SELECT COUNT(*) AS cnt FROM entities").fetchone()["cnt"]
            total_rels = conn.execute("SELECT COUNT(*) AS cnt FROM relationships").fetchone()["cnt"]

            top_rows = conn.execute(
                """
                SELECT e.id, e.canonical_name, e.entity_type, e.description, e.first_observed_at,
                       COALESCE(d.deg, 0) AS deg
                FROM entities e
                LEFT JOIN (
                    SELECT entity_id, COUNT(*) AS deg FROM (
                        SELECT source_id AS entity_id FROM relationships
                        UNION ALL
                        SELECT target_id AS entity_id FROM relationships
                    ) AS all_edges
                    GROUP BY entity_id
                ) AS d ON e.id = d.entity_id
                ORDER BY COALESCE(d.deg, 0) DESC, e.updated_at DESC
                LIMIT %s
                """,
                (limit_nodes,),
            ).fetchall()

            nodes = []
            active_ids: list[str] = []
            for r in top_rows:
                deg = int(r["deg"] or 0)
                active_ids.append(r["id"])
                nodes.append({
                    "id": r["id"],
                    "label": r["canonical_name"],
                    "canonical_name": r["canonical_name"],
                    "type": r["entity_type"],
                    "entity_type": r["entity_type"],
                    "description": r["description"] or "",
                    "val": max(4, deg ** 2 + 4),
                    "connection_count": deg,
                    "first_observed_at": _to_iso(r["first_observed_at"]),
                })

            links = []
            if active_ids:
                rel_rows = conn.execute(
                    """
                    SELECT source_id, target_id, relationship_type, description
                    FROM relationships
                    WHERE source_id = ANY(%s) AND target_id = ANY(%s)
                    """,
                    (active_ids, active_ids),
                ).fetchall()
                for r in rel_rows:
                    links.append({
                        "source": r["source_id"],
                        "target": r["target_id"],
                        "type": r["relationship_type"],
                        "description": r["description"] or "",
                    })

            latest_row = conn.execute(
                """
                SELECT MAX(ts) AS latest_ts FROM (
                    SELECT MAX(updated_at) AS ts FROM entities
                    UNION ALL
                    SELECT MAX(ingested_at) AS ts FROM articles
                    UNION ALL
                    SELECT MAX(completed_at) AS ts FROM ingestion_jobs WHERE status = 'completed'
                ) AS timestamps
                """
            ).fetchone()
            latest_ts = latest_row["latest_ts"] if latest_row and latest_row["latest_ts"] else utc_now_iso()

            return {
                "nodes": nodes,
                "links": links,
                "generated_at": _to_iso(latest_ts),
                "entity_count": int(total_entities),
                "relationship_count": int(total_rels),
            }

    @staticmethod
    def get_subgraph(entity_ids: list[str], max_hops: int = 1) -> dict:
        """Retrieve the neighborhood subgraph centered on a set of entity IDs."""
        if not entity_ids:
            return {"nodes": [], "links": []}

        if getattr(settings, "use_kuzu", True):
            try:
                from server.kuzu_store import KuzuGraphEngine

                res = KuzuGraphEngine.get_subgraph(entity_ids, max_hops=max_hops)
                if res and (res.get("nodes") or res.get("links")):
                    return res

            except Exception:
                pass

        with get_db() as conn:
            rows = conn.execute(
                """
                WITH RECURSIVE neighborhood(node_id, depth) AS (
                    SELECT id, 0 FROM entities WHERE id = ANY(%s)
                    UNION
                    SELECT CASE WHEN r.source_id = n.node_id THEN r.target_id ELSE r.source_id END,
                           n.depth + 1
                    FROM relationships r
                    JOIN neighborhood n ON (r.source_id = n.node_id OR r.target_id = n.node_id)
                    WHERE n.depth < %s
                )
                SELECT node_id, MIN(depth) AS min_depth
                FROM neighborhood
                GROUP BY node_id
                ORDER BY min_depth ASC
                LIMIT 80
                """,
                (entity_ids, max_hops),
            ).fetchall()
            sub_node_ids = [r["node_id"] for r in rows] or list(entity_ids)

            node_rows = conn.execute(
                "SELECT id, canonical_name, entity_type, description FROM entities WHERE id = ANY(%s)",
                (sub_node_ids,),
            ).fetchall()

            rel_rows = conn.execute(
                """
                SELECT source_id, target_id, relationship_type, description
                FROM relationships
                WHERE source_id = ANY(%s) AND target_id = ANY(%s)
                """,
                (sub_node_ids, sub_node_ids),
            ).fetchall()

            nodes = [
                {
                    "id": r["id"],
                    "label": r["canonical_name"],
                    "type": r["entity_type"],
                    "description": r["description"] or "",
                }
                for r in node_rows
            ]
            links = [
                {
                    "source": r["source_id"],
                    "target": r["target_id"],
                    "type": r["relationship_type"],
                    "description": r["description"] or "",
                }
                for r in rel_rows
            ]
            return {"nodes": nodes, "links": links}

    # -----------------------------------------------------------------------
    # Conversations & Messages
    # -----------------------------------------------------------------------

    @staticmethod
    def create_conversation(conv_id: str, title: str = "New Conversation") -> Conversation:
        now = utc_now_iso()
        with get_db() as conn:
            conn.execute(
                "INSERT INTO conversations (id, title, created_at, updated_at) VALUES (%s, %s, %s, %s)",
                (conv_id, title, now, now),
            )
        return Conversation(id=conv_id, title=title, created_at=now, updated_at=now)

    @staticmethod
    def get_conversation(conv_id: str) -> Optional[dict]:
        with get_db() as conn:
            row = conn.execute("SELECT * FROM conversations WHERE id = %s", (conv_id,)).fetchone()
            if not row:
                return None
            conv = _serialize_row(row)
            msg_rows = conn.execute(
                "SELECT * FROM messages WHERE conversation_id = %s ORDER BY created_at ASC",
                (conv_id,),
            ).fetchall()
            messages = []
            for m in msg_rows:
                md = _serialize_row(m)
                md["citations"] = _as_json_list(md.get("citations"))
                md["entity_ids"] = _as_json_list(md.get("entity_ids"))
                md["event_ids"] = _as_json_list(md.get("event_ids"))
                md["research_metadata"] = _as_json_dict(md.get("research_metadata"))
                messages.append(md)
            conv["messages"] = messages
            return conv

    @staticmethod
    def list_conversations(limit: int = 50) -> list[dict]:
        with get_db() as conn:
            rows = conn.execute(
                "SELECT * FROM conversations ORDER BY updated_at DESC LIMIT %s",
                (limit,),
            ).fetchall()
            return [_serialize_row(r) for r in rows]

    @staticmethod
    def save_message(message: Message) -> None:
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO messages (id, conversation_id, role, content, citations, entity_ids, event_ids, research_metadata, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    message.id,
                    message.conversation_id,
                    message.role,
                    message.content,
                    Jsonb(message.citations),
                    Jsonb(message.entity_ids),
                    Jsonb(message.event_ids),
                    Jsonb(message.research_metadata),
                    message.created_at,
                ),
            )
            conn.execute(
                "UPDATE conversations SET updated_at = %s WHERE id = %s",
                (message.created_at, message.conversation_id),
            )

    @staticmethod
    def save_turn_messages(user_msg: Message, asst_msg: Message) -> None:
        """Persist user and assistant messages atomically in a single transaction."""
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO messages (id, conversation_id, role, content, citations, entity_ids, event_ids, research_metadata, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            m.id,
                            m.conversation_id,
                            m.role,
                            m.content,
                            Jsonb(m.citations),
                            Jsonb(m.entity_ids),
                            Jsonb(m.event_ids),
                            Jsonb(m.research_metadata),
                            m.created_at,
                        )
                        for m in (user_msg, asst_msg)
                    ],
                )
            conn.execute(
                "UPDATE conversations SET updated_at = %s WHERE id = %s",
                (asst_msg.created_at, asst_msg.conversation_id),
            )

    # -----------------------------------------------------------------------
    # Ingestion Jobs & Pause Control
    # -----------------------------------------------------------------------

    @staticmethod
    def record_job(job: IngestionJob) -> None:
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_jobs (
                    id, job_type, status, started_at, completed_at, trigger,
                    articles_discovered, articles_processed, articles_skipped, articles_failed,
                    entities_created, entities_updated, events_created, relationships_created,
                    error_details, metadata
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    status = EXCLUDED.status,
                    completed_at = EXCLUDED.completed_at,
                    articles_discovered = EXCLUDED.articles_discovered,
                    articles_processed = EXCLUDED.articles_processed,
                    articles_skipped = EXCLUDED.articles_skipped,
                    articles_failed = EXCLUDED.articles_failed,
                    entities_created = EXCLUDED.entities_created,
                    entities_updated = EXCLUDED.entities_updated,
                    events_created = EXCLUDED.events_created,
                    relationships_created = EXCLUDED.relationships_created,
                    error_details = EXCLUDED.error_details,
                    metadata = EXCLUDED.metadata
                """,
                (
                    job.id,
                    job.job_type,
                    job.status,
                    job.started_at,
                    job.completed_at,
                    job.trigger,
                    job.articles_discovered,
                    job.articles_processed,
                    job.articles_skipped,
                    job.articles_failed,
                    job.entities_created,
                    job.entities_updated,
                    job.events_created,
                    job.relationships_created,
                    job.error_details,
                    Jsonb(job.metadata),
                ),
            )

    @staticmethod
    def list_jobs(limit: int = 20) -> list[dict]:
        with get_db() as conn:
            rows = conn.execute(
                "SELECT * FROM ingestion_jobs ORDER BY started_at DESC LIMIT %s",
                (limit,),
            ).fetchall()
            res = []
            for r in rows:
                d = _serialize_row(r)
                d["metadata"] = _as_json_dict(d.get("metadata"))
                res.append(d)
            return res


    @staticmethod
    def pause_ingestion(
        reason: str,
        duration_seconds: int = 18000,
        error_code: Optional[str] = None,
        last_error: Optional[str] = None,
    ) -> dict[str, Any]:
        """Persist ingestion pause state (e.g., when MiniMax 5-hour limit is hit)."""
        now_dt = datetime.now(timezone.utc)
        until_dt = now_dt + timedelta(seconds=max(1, int(duration_seconds)))
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_control (id, is_paused, paused_at, paused_until, pause_reason, error_code, last_error, updated_at)
                VALUES ('default', TRUE, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    is_paused = TRUE,
                    paused_at = EXCLUDED.paused_at,
                    paused_until = GREATEST(COALESCE(ingestion_control.paused_until, EXCLUDED.paused_until), EXCLUDED.paused_until),
                    pause_reason = EXCLUDED.pause_reason,
                    error_code = EXCLUDED.error_code,
                    last_error = EXCLUDED.last_error,
                    updated_at = EXCLUDED.updated_at
                """,
                (now_dt, until_dt, reason, error_code, last_error, now_dt),
            )
        return GraphStore.get_ingestion_pause_state()

    @staticmethod
    def resume_ingestion(reason: str = "Resumed") -> dict[str, Any]:
        """Clear ingestion pause state."""
        now_dt = datetime.now(timezone.utc)
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_control (id, is_paused, paused_at, paused_until, pause_reason, error_code, last_error, updated_at)
                VALUES ('default', FALSE, NULL, NULL, %s, NULL, NULL, %s)
                ON CONFLICT (id) DO UPDATE SET
                    is_paused = FALSE,
                    paused_at = NULL,
                    paused_until = NULL,
                    pause_reason = EXCLUDED.pause_reason,
                    error_code = NULL,
                    last_error = NULL,
                    updated_at = EXCLUDED.updated_at
                """,
                (reason, now_dt),
            )
        return GraphStore.get_ingestion_pause_state()

    @staticmethod
    def get_ingestion_pause_state(auto_resume_expired: bool = False) -> dict[str, Any]:
        """Return current ingestion pause state and optionally clear expired cooldowns."""
        with get_db() as conn:
            row = conn.execute(
                "SELECT * FROM ingestion_control WHERE id = 'default'"
            ).fetchone()
            if not row:
                return {
                    "is_paused": False,
                    "paused_at": None,
                    "paused_until": None,
                    "pause_reason": None,
                    "error_code": None,
                    "last_error": None,
                    "remaining_seconds": 0,
                }

            now_dt = datetime.now(timezone.utc)
            is_paused = bool(row["is_paused"])
            paused_until_dt = row.get("paused_until")
            if paused_until_dt and paused_until_dt.tzinfo is None:
                paused_until_dt = paused_until_dt.replace(tzinfo=timezone.utc)

            remaining = 0
            if is_paused and paused_until_dt:
                remaining = max(0, int((paused_until_dt - now_dt).total_seconds()))
                if remaining <= 0 and auto_resume_expired:
                    conn.execute(
                        """
                        UPDATE ingestion_control
                        SET is_paused = FALSE,
                            paused_at = NULL,
                            paused_until = NULL,
                            pause_reason = 'Cooldown window expired; auto-resumed',
                            error_code = NULL,
                            last_error = NULL,
                            updated_at = %s
                        WHERE id = 'default'
                        """,
                        (now_dt,),
                    )
                    is_paused = False
                    paused_until_dt = None
                    row["paused_at"] = None
                    row["pause_reason"] = "Cooldown window expired; auto-resumed"
                    row["error_code"] = None
                    row["last_error"] = None

            return {
                "is_paused": is_paused,
                "paused_at": _to_iso(row.get("paused_at")),
                "paused_until": _to_iso(paused_until_dt),
                "pause_reason": row.get("pause_reason"),
                "error_code": row.get("error_code"),
                "last_error": row.get("last_error"),
                "remaining_seconds": remaining,
            }

    @staticmethod
    def is_ingestion_paused(auto_resume: bool = True) -> bool:
        state = GraphStore.get_ingestion_pause_state(auto_resume_expired=auto_resume)
        return bool(state["is_paused"])

    @staticmethod
    @contextmanager
    def ingestion_lock() -> Generator[bool, None, None]:
        """Acquire both an in-process lock and a PostgreSQL advisory lock (non-blocking)."""
        if not _ingestion_thread_lock.acquire(blocking=False):
            yield False
            return

        pool = get_pool()
        lock_conn = None
        acquired_pg = False
        try:
            lock_conn = pool.getconn()
            row = lock_conn.execute(
                "SELECT pg_try_advisory_lock(%s) AS locked",
                (INGESTION_ADVISORY_LOCK_ID,),
            ).fetchone()
            lock_conn.commit()
            acquired_pg = bool(row and row["locked"])
            yield acquired_pg
        finally:
            if lock_conn is not None:
                if acquired_pg:
                    try:
                        lock_conn.execute(
                            "SELECT pg_advisory_unlock(%s)",
                            (INGESTION_ADVISORY_LOCK_ID,),
                        )
                        lock_conn.commit()
                    except Exception:
                        pass
                try:
                    pool.putconn(lock_conn)
                except Exception:
                    pass
            _ingestion_thread_lock.release()
