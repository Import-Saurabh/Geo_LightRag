"""Data models for the LightRAG news ingestion and sidecar metadata layer."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal


IngestSource = Literal["rss", "gnews", "newspaper4k", "direct"]
LightRAGIndexStatus = Literal["pending", "indexed", "failed", "skipped"]


@dataclass(slots=True)
class RawFeedItem:
    """Intermediate article payload collected from RSS, GNews, or Newspaper4k."""

    url: str
    title: str = ""
    source_name: str = ""
    author: str | None = None
    published_at: Any = None
    summary: str = ""
    body_text: str = ""
    canonical_url: str | None = None
    category: str = "world"
    ingest_source: IngestSource = "rss"
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class NewsArticle:
    """Normalized, boilerplate-free article ready for deduplication and indexing."""

    doc_id: str
    title: str
    published_at: str
    source_name: str
    author: str | None
    url: str
    canonical_url: str
    body_text: str
    summary: str
    category: str
    content_hash: str
    ingest_source: IngestSource = "rss"
    fetched_at: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class DeduplicationDecision:
    """Outcome of exact and near-duplicate checks before LightRAG insertion."""

    is_duplicate: bool
    reason: str
    matched_doc_id: str | None = None
    similarity_score: float = 0.0
    is_update: bool = False


@dataclass(slots=True)
class NewsArticleRecord:
    """Stored sidecar record for filtering, deduplication, and citation enrichment."""

    doc_id: str
    canonical_url: str
    url: str
    title: str
    source_name: str
    author: str | None
    category: str
    published_at: str
    fetched_at: str
    content_hash: str
    body_text: str
    summary: str
    ingest_source: str
    lightrag_status: LightRAGIndexStatus
    error_message: str | None = None
    embedding: list[float] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    updated_at: str = ""


@dataclass(slots=True)
class FeedCheckpoint:
    """Persistent polling checkpoint for an RSS feed or GNews query/domain."""

    feed_key: str
    feed_type: Literal["rss", "gnews"]
    etag: str | None = None
    last_modified: str | None = None
    last_polled_at: str | None = None
    last_success_at: str | None = None
    last_published_at: str | None = None
    consecutive_failures: int = 0
    last_error: str | None = None


@dataclass(slots=True)
class IngestionStats:
    """Summary counts from one ingestion batch or worker poll cycle."""

    fetched: int = 0
    indexed: int = 0
    updated: int = 0
    skipped_exact: int = 0
    skipped_near_dup: int = 0
    skipped_empty: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)
