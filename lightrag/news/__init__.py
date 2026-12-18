"""News preprocessing, deduplication, sidecar metadata, and worker layer for LightRAG."""

from lightrag.news.cleaner import (
    canonicalize_url,
    clean_article_text,
    compute_content_hash,
    compute_doc_id,
    format_article_for_lightrag,
    infer_source_name,
    normalize_article,
    normalize_published_at,
)
from lightrag.news.config import (
    DEFAULT_GNEWS_MONITORED_DOMAINS,
    DEFAULT_NEWS_PROMPT_FILE,
    DEFAULT_RSS_FEEDS,
    NewsConfig,
)
from lightrag.news.dedup import (
    NewsDeduplicator,
    compute_cosine_similarity,
    compute_text_similarity,
    compute_title_similarity,
)
from lightrag.news.llm_provider import build_env_llm_and_embedding
from lightrag.news.models import (
    DeduplicationDecision,
    FeedCheckpoint,
    IngestionStats,
    NewsArticle,
    NewsArticleRecord,
    RawFeedItem,
)
from lightrag.news.pipeline import (
    DirectLightRAGIndexer,
    LightRAGIndexer,
    NewsIngestionPipeline,
    RemoteLightRAGIndexer,
    create_news_lightrag,
)
from lightrag.news.rate_limit import AsyncRPMLimiter
from lightrag.news.sidecar import (
    NewsSidecarStore,
    PostgresNewsSidecarStore,
    SQLiteNewsSidecarStore,
    create_sidecar_store,
)
from lightrag.news.sources import GNewsSource, NewspaperExtractor, RSSFeedSource

__all__ = [
    "AsyncRPMLimiter",
    "DEFAULT_GNEWS_MONITORED_DOMAINS",
    "DEFAULT_NEWS_PROMPT_FILE",
    "DEFAULT_RSS_FEEDS",
    "DeduplicationDecision",
    "DirectLightRAGIndexer",
    "FeedCheckpoint",
    "GNewsSource",
    "IngestionStats",
    "LightRAGIndexer",
    "NewsArticle",
    "NewsArticleRecord",
    "NewsConfig",
    "NewsDeduplicator",
    "NewsIngestionPipeline",
    "NewsSidecarStore",
    "NewspaperExtractor",
    "PostgresNewsSidecarStore",
    "RSSFeedSource",
    "RawFeedItem",
    "RemoteLightRAGIndexer",
    "SQLiteNewsSidecarStore",
    "build_env_llm_and_embedding",
    "canonicalize_url",
    "clean_article_text",
    "compute_content_hash",
    "compute_cosine_similarity",
    "compute_doc_id",
    "compute_text_similarity",
    "compute_title_similarity",
    "create_news_lightrag",
    "create_sidecar_store",
    "format_article_for_lightrag",
    "infer_source_name",
    "normalize_article",
    "normalize_published_at",
]
