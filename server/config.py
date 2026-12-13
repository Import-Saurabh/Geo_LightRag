"""Configuration management for News Graph Intelligence Platform."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Optional
from pydantic import BaseModel, Field

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)


class Settings(BaseModel):
    # App & Server
    app_name: str = "News Graph Intelligence Platform"
    version: str = "2.0.0"
    host: str = Field(default_factory=lambda: os.environ.get("HOST", "0.0.0.0"))
    port: int = Field(default_factory=lambda: int(os.environ.get("PORT", "8080")))
    data_dir: Path = DATA_DIR

    # PostgreSQL Database
    database_url: Optional[str] = Field(
        default_factory=lambda: os.environ.get("DATABASE_URL") or None
    )
    pg_data_dir: Path = Field(
        default_factory=lambda: Path(os.environ.get("PG_DATA_DIR", str(DATA_DIR / "pgdata")))
    )
    db_pool_min_size: int = Field(
        default_factory=lambda: int(os.environ.get("DB_POOL_MIN_SIZE", "2"))
    )
    db_pool_max_size: int = Field(
        default_factory=lambda: int(os.environ.get("DB_POOL_MAX_SIZE", "10"))
    )

    # Embedded Kuzu Graph Store
    kuzu_db_path: Path = Field(
        default_factory=lambda: Path(os.environ.get("KUZU_DB_PATH", str(DATA_DIR / "kuzu_store")))
    )
    use_kuzu: bool = Field(
        default_factory=lambda: os.environ.get("USE_KUZU", "true").lower() in ("true", "1", "yes")
    )

    # LLM Provider Settings (OpenAI-compatible / NVIDIA NIM default, or Anthropic-compatible)
    llm_provider: str = Field(
        default_factory=lambda: (
            os.environ.get("LLM_PROVIDER")
            or ("openai" if (
                os.environ.get("LLM_API_KEY")
                or os.environ.get("NVIDIA_API_KEY")
                or os.environ.get("OPENAI_API_KEY")
                or os.environ.get("LLM_BASE_URL")
                or os.environ.get("OPENAI_BASE_URL")
                or not os.environ.get("ANTHROPIC_BASE_URL")
            ) else "anthropic")
        ).strip().lower()
    )
    llm_base_url: str = Field(
        default_factory=lambda: (
            os.environ.get("LLM_BASE_URL")
            or os.environ.get("OPENAI_BASE_URL")
            or "https://integrate.api.nvidia.com/v1"
        )
    )
    llm_api_key: str = Field(
        default_factory=lambda: (
            os.environ.get("LLM_API_KEY")
            or os.environ.get("NVIDIA_API_KEY")
            or os.environ.get("OPENAI_API_KEY")
            or os.environ.get("ANTHROPIC_API_KEY")
            or os.environ.get("MINIMAX_API_KEY", "")
        )
    )
    anthropic_base_url: str = Field(
        default_factory=lambda: os.environ.get("ANTHROPIC_BASE_URL", "https://api.minimax.io/anthropic")
    )
    anthropic_api_key: str = Field(
        default_factory=lambda: os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("MINIMAX_API_KEY", "")
    )
    llm_model: str = Field(
        default_factory=lambda: os.environ.get("LLM_MODEL", "minimaxai/minimax-m3.1-flash")
    )
    extraction_model: Optional[str] = Field(
        default_factory=lambda: os.environ.get("EXTRACTION_MODEL") or None
    )
    synthesis_model: Optional[str] = Field(
        default_factory=lambda: os.environ.get("SYNTHESIS_MODEL") or None
    )
    llm_stream: bool = Field(
        default_factory=lambda: os.environ.get("LLM_STREAM", "true").lower() in ("true", "1", "yes")
    )
    llm_max_tokens: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_MAX_TOKENS", "16384"))
    )
    llm_synthesis_max_tokens: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_SYNTHESIS_MAX_TOKENS", "2048"))
    )
    llm_temperature: float = Field(
        default_factory=lambda: float(os.environ.get("LLM_TEMPERATURE", "0.6"))
    )
    extraction_temperature: float = Field(
        default_factory=lambda: float(os.environ.get("EXTRACTION_TEMPERATURE", "0.3"))
    )
    llm_top_p: float = Field(
        default_factory=lambda: float(os.environ.get("LLM_TOP_P", "0.95"))
    )
    llm_seed: Optional[int] = Field(
        default_factory=lambda: int(os.environ["LLM_SEED"]) if os.environ.get("LLM_SEED") not in (None, "") else 0
    )
    extraction_reasoning_effort: Optional[str] = Field(
        default_factory=lambda: os.environ.get("EXTRACTION_REASONING_EFFORT", "none") or None
    )
    synthesis_reasoning_effort: Optional[str] = Field(
        default_factory=lambda: os.environ.get("SYNTHESIS_REASONING_EFFORT", "none") or None
    )
    extraction_prompt_caching: bool = Field(
        default_factory=lambda: os.environ.get("EXTRACTION_PROMPT_CACHING", "true").lower() in ("true", "1", "yes")
    )
    llm_timeout: int = Field(default_factory=lambda: int(os.environ.get("LLM_TIMEOUT", "120")))
    graph_snapshot_interval_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("GRAPH_SNAPSHOT_INTERVAL_SECONDS", "60"))
    )

    # Rate Limiting & Graceful Retry Settings (NVIDIA NIM free tier: 40 RPM)
    llm_rpm_limit: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_RPM_LIMIT", "38"))
    )
    llm_min_interval_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("LLM_MIN_INTERVAL_SECONDS", "1.55"))
    )
    llm_max_retries: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_MAX_RETRIES", "4"))
    )
    llm_retry_base_delay: float = Field(
        default_factory=lambda: float(os.environ.get("LLM_RETRY_BASE_DELAY", "2.5"))
    )
    llm_transient_pause_minutes: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_TRANSIENT_PAUSE_MINUTES", "2"))
    )
    llm_quota_pause_minutes: int = Field(
        default_factory=lambda: int(os.environ.get("LLM_QUOTA_PAUSE_MINUTES", "60"))
    )

    # Legacy MiniMax 5-hour rolling window / quota pause settings (kept for backwards compatibility)
    minimax_rate_limit_pause_minutes: int = Field(
        default_factory=lambda: int(os.environ.get("MINIMAX_RATE_LIMIT_PAUSE_MINUTES", "300"))
    )
    minimax_transient_pause_minutes: int = Field(
        default_factory=lambda: int(os.environ.get("MINIMAX_TRANSIENT_PAUSE_MINUTES", "15"))
    )

    # Security & Auth
    admin_api_key: str = Field(
        default_factory=lambda: os.environ.get("ADMIN_API_KEY", "newsgraph-admin-secret")
    )
    cors_origins: list[str] = ["*"]

    # Ingestion & Feeds (16+ Newsrooms)
    rss_feeds: list[str] = [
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
    ]
    gnews_monitored_domains: list[str] = [
        "washingtonpost.com",
        "reuters.com",
        "bloomberg.com",
        "globaltimes.cn",
    ]
    gnews_max_per_domain: int = Field(
        default_factory=lambda: int(os.environ.get("GNEWS_MAX_PER_DOMAIN", "10"))
    )
    max_articles_per_feed: int = Field(
        default_factory=lambda: int(os.environ.get("MAX_ARTICLES_PER_FEED", "30"))
    )

    # Low-Latency Performance Settings
    feed_timeout_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("FEED_TIMEOUT_SECONDS", "4.0"))
    )
    scrape_timeout_seconds: float = Field(
        default_factory=lambda: float(os.environ.get("SCRAPE_TIMEOUT_SECONDS", "3.5"))
    )
    max_scrape_workers: int = Field(
        default_factory=lambda: int(os.environ.get("MAX_SCRAPE_WORKERS", "10"))
    )
    max_article_text_chars: int = Field(
        default_factory=lambda: int(os.environ.get("MAX_ARTICLE_TEXT_CHARS", "3500"))
    )
    extractor_batch_size: int = Field(
        default_factory=lambda: int(os.environ.get("EXTRACTOR_BATCH_SIZE", "5"))
    )
    extractor_max_concurrency: int = Field(
        default_factory=lambda: int(os.environ.get("EXTRACTOR_MAX_CONCURRENCY", "2"))
    )
    max_process_per_run: int = Field(
        default_factory=lambda: int(os.environ.get("MAX_PROCESS_PER_RUN", "50"))
    )

    # Scheduling
    ingestion_schedule_minutes: int = Field(
        default_factory=lambda: int(os.environ.get("INGESTION_SCHEDULE_MINUTES", "5"))
    )
    ingestion_schedule_hours: Optional[int] = Field(
        default_factory=lambda: int(os.environ.get("INGESTION_SCHEDULE_HOURS")) if os.environ.get("INGESTION_SCHEDULE_HOURS") else None
    )
    scheduler_enabled: bool = Field(
        default_factory=lambda: os.environ.get("SCHEDULER_ENABLED", "true").lower() in ("true", "1", "yes")
    )
    timezone: str = Field(
        default_factory=lambda: os.environ.get("TIMEZONE", "UTC")
    )

    # Research budgets
    research_max_subqueries: int = 3
    research_max_articles: int = 12
    research_timeout_seconds: int = 45


settings = Settings()
