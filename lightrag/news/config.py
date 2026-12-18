"""Configuration for the news ingestion pipeline, feeds, deduplication, and worker."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


DEFAULT_RSS_FEEDS: tuple[str, ...] = (
    "http://feeds.bbci.co.uk/news/world/rss.xml",
    "https://feeds.npr.org/1001/rss.xml",
    "https://www.theguardian.com/world/rss",
    "https://www.aljazeera.com/xml/rss/all.xml",
    "https://rss.dw.com/rdf/rss-en-world",
    "https://www.france24.com/en/rss",
    "https://rss.nytimes.com/services/xml/rss/nyt/World.xml",
    "https://www.euronews.com/rss?level=theme&name=news",
    "https://www.themoscowtimes.com/rss/news",
    "https://timesofindia.indiatimes.com/rssfeeds/296589292.cms",
    "https://www.businessinsider.com/rss",
    "https://www.tehrantimes.com/rss",
)

DEFAULT_GNEWS_MONITORED_DOMAINS: tuple[str, ...] = (
    "washingtonpost.com",
    "reuters.com",
    "bloomberg.com",
    "globaltimes.cn",
)

DEFAULT_NEWS_PROMPT_FILE = "news_entity_prompt.yml"


@dataclass(slots=True)
class NewsConfig:
    """Typed configuration for LightRAG news ingestion and query sidecar."""

    # Ingestion & Feeds (16+ Newsrooms: 12 RSS + 4 GNews monitored domains)
    rss_feeds: list[str] = field(default_factory=lambda: list(DEFAULT_RSS_FEEDS))
    gnews_monitored_domains: list[str] = field(
        default_factory=lambda: list(DEFAULT_GNEWS_MONITORED_DOMAINS)
    )
    gnews_topics: list[str] = field(default_factory=lambda: ["WORLD"])
    gnews_queries: list[str] = field(default_factory=list)
    gnews_language: str = "en"
    gnews_country: str = "US"
    gnews_period: str = "24h"
    gnews_max_results: int = 20

    # Full-text extraction (Newspaper4k)
    fetch_full_text_for_rss: bool = True
    fetch_full_text_for_gnews: bool = True
    min_body_chars_skip_fetch: int = 600
    min_article_chars: int = 40
    scrape_max_retries: int = 2
    scrape_retry_delay_seconds: float = 1.5
    max_article_retries: int = 5
    http_timeout_seconds: float = 20.0
    user_agent: str = (
        "Mozilla/5.0 (compatible; LightRAG-NewsBot/1.0; +https://github.com/HKUDS/LightRAG)"
    )

    # Deduplication
    dedup_window_hours: int = 72
    title_similarity_threshold: float = 0.80
    text_similarity_threshold: float = 0.72
    embedding_similarity_threshold: float = 0.88
    use_embedding_dedup: bool = True
    update_on_content_change: bool = False

    # Sidecar metadata store (SQLite path/URL or postgresql:// DSN)
    sidecar_dsn: str = "sqlite:///./rag_storage/news_sidecar.db"

    # LightRAG prompt profile
    news_prompt_file: str = DEFAULT_NEWS_PROMPT_FILE

    # Background worker scheduling & retries
    poll_interval_seconds: float = 300.0
    max_concurrent_fetches: int = 6
    ingest_batch_size: int = 10
    max_retries: int = 3
    retry_base_delay_seconds: float = 2.0
    retry_max_delay_seconds: float = 60.0

    @classmethod
    def from_env(cls) -> NewsConfig:
        """Build a NewsConfig overlaid with ``LIGHTRAG_NEWS_*`` environment variables."""
        cfg = cls()
        if rss_env := os.getenv("LIGHTRAG_NEWS_RSS_FEEDS", "").strip():
            cfg.rss_feeds = [item.strip() for item in rss_env.split(",") if item.strip()]
        if domains_env := os.getenv("LIGHTRAG_NEWS_GNEWS_DOMAINS", "").strip():
            cfg.gnews_monitored_domains = [
                item.strip() for item in domains_env.split(",") if item.strip()
            ]
        if topics_env := os.getenv("LIGHTRAG_NEWS_GNEWS_TOPICS", "").strip():
            cfg.gnews_topics = [
                item.strip() for item in topics_env.split(",") if item.strip()
            ]
        if queries_env := os.getenv("LIGHTRAG_NEWS_GNEWS_QUERIES", "").strip():
            cfg.gnews_queries = [
                item.strip() for item in queries_env.split(",") if item.strip()
            ]
        if dsn := os.getenv("LIGHTRAG_NEWS_SIDECAR_DSN", "").strip():
            cfg.sidecar_dsn = dsn
        if prompt_file := os.getenv("LIGHTRAG_NEWS_PROMPT_FILE", "").strip():
            cfg.news_prompt_file = prompt_file
        if poll := os.getenv("LIGHTRAG_NEWS_POLL_INTERVAL", "").strip():
            cfg.poll_interval_seconds = float(poll)
        if window := os.getenv("LIGHTRAG_NEWS_DEDUP_WINDOW_HOURS", "").strip():
            cfg.dedup_window_hours = int(window)
        if conc := os.getenv("LIGHTRAG_NEWS_MAX_CONCURRENT_FETCHES", "").strip():
            cfg.max_concurrent_fetches = int(conc)
        if batch := os.getenv("LIGHTRAG_NEWS_INGEST_BATCH_SIZE", "").strip():
            cfg.ingest_batch_size = int(batch)
        return cfg
