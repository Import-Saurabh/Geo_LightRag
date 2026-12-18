"""Unified async news source adapters for Newspaper4k, RSS/RDF feeds, and GNews."""

from __future__ import annotations

import asyncio
import base64
import logging
import re
from datetime import datetime, timezone
from typing import Any, Callable, Sequence
from urllib.parse import urlparse

import feedparser
import httpx
from bs4 import BeautifulSoup

from lightrag.news.cleaner import (
    clean_article_text,
    infer_source_name,
    normalize_published_at,
)
from lightrag.news.config import NewsConfig
from lightrag.news.models import FeedCheckpoint, RawFeedItem


logger = logging.getLogger(__name__)
_EMBEDDED_HTTP_URL_RE = re.compile(rb"https?://[^\s\x00-\x1f\x7f-\xff]+")


def decode_google_news_url_sync(url: str) -> str:
    """Best-effort decode of legacy base64 Google News article URLs without network calls."""
    if "news.google.com" not in (url or ""):
        return url
    try:
        token = url.split("/articles/", 1)[1].split("?", 1)[0]
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded)
        match = _EMBEDDED_HTTP_URL_RE.search(raw)
        if match:
            decoded = match.group(0).decode("utf-8", errors="ignore")
            if decoded.startswith(("http://", "https://")) and "news.google.com" not in decoded:
                return decoded
    except Exception:
        pass
    return url


def _is_non_retryable_http_error(exc: Exception) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in {401, 403, 404, 410, 451}
    msg = str(exc).lower()
    return any(code in msg for code in ("status code 403", "status code 404", "status code 401", "status code 410"))


class NewspaperExtractor:
    """Async wrapper around Newspaper4k with retries and HTTP + BeautifulSoup fallback."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 20.0,
        user_agent: str = "Mozilla/5.0 (compatible; LightRAG-NewsBot/1.0)",
        max_concurrency: int = 6,
        max_retries: int = 2,
        retry_delay_seconds: float = 1.5,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.user_agent = user_agent
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self.max_retries = max(0, int(max_retries))
        self.retry_delay_seconds = max(0.1, float(retry_delay_seconds))

    def _extract_sync(self, url: str, html_content: str | None = None) -> dict[str, Any]:
        from newspaper import Article, Config

        cfg = Config()
        cfg.browser_user_agent = self.user_agent
        cfg.request_timeout = int(max(5, self.timeout_seconds))
        cfg.fetch_images = False
        cfg.memoize_articles = False

        article = Article(url, config=cfg)
        if html_content:
            article.download(input_html=html_content)
        else:
            article.download()
        article.parse()

        return {
            "url": getattr(article, "url", url) or url,
            "canonical_url": getattr(article, "canonical_link", "") or "",
            "title": getattr(article, "title", "") or "",
            "body_text": getattr(article, "text", "") or "",
            "authors": list(getattr(article, "authors", []) or []),
            "publish_date": getattr(article, "publish_date", None),
            "summary": getattr(article, "meta_description", "") or "",
        }

    async def _fallback_http_extract(self, url: str) -> dict[str, Any]:
        headers = {"User-Agent": self.user_agent}
        async with httpx.AsyncClient(
            timeout=self.timeout_seconds, follow_redirects=True, headers=headers
        ) as client:
            response = await client.get(url)
            response.raise_for_status()
            final_url = str(response.url)
            soup = BeautifulSoup(response.text, "lxml")

            canonical_tag = soup.find("link", rel="canonical")
            canonical_url = (
                str(canonical_tag.get("href", "")).strip()
                if canonical_tag and canonical_tag.get("href")
                else final_url
            )
            title = ""
            if soup.title and soup.title.string:
                title = soup.title.string.strip()

            article_node = soup.find("article") or soup.body
            raw_html = str(article_node) if article_node else response.text
            body_text = clean_article_text(raw_html)
            return {
                "url": final_url,
                "canonical_url": canonical_url,
                "title": title,
                "body_text": body_text,
                "authors": [],
                "publish_date": None,
                "summary": "",
            }

    async def extract(
        self,
        url: str,
        *,
        fallback_item: RawFeedItem | None = None,
    ) -> RawFeedItem:
        """Download and extract a full article with transient retries, merging onto RSS/GNews metadata."""
        target_url = decode_google_news_url_sync(url)
        extracted: dict[str, Any] = {}
        last_error: str | None = None

        async with self._semaphore:
            for attempt in range(self.max_retries + 1):
                try:
                    extracted = await asyncio.wait_for(
                        asyncio.to_thread(self._extract_sync, target_url),
                        timeout=self.timeout_seconds + 5.0,
                    )
                    if (extracted.get("body_text") or "").strip():
                        last_error = None
                        break
                except Exception as exc:
                    last_error = str(exc)
                    logger.debug(
                        "Newspaper4k extraction failed for %s (attempt %d/%d): %s",
                        target_url,
                        attempt + 1,
                        self.max_retries + 1,
                        exc,
                    )
                    if _is_non_retryable_http_error(exc):
                        break

                try:
                    extracted = await self._fallback_http_extract(target_url)
                    if (extracted.get("body_text") or "").strip():
                        last_error = None
                        break
                except Exception as fallback_exc:
                    last_error = str(fallback_exc)
                    logger.debug(
                        "HTTP fallback extraction failed for %s (attempt %d/%d): %s",
                        target_url,
                        attempt + 1,
                        self.max_retries + 1,
                        fallback_exc,
                    )
                    if _is_non_retryable_http_error(fallback_exc):
                        break

                if attempt < self.max_retries:
                    await asyncio.sleep(self.retry_delay_seconds * (2**attempt))

        base = fallback_item or RawFeedItem(url=target_url, ingest_source="newspaper4k")
        authors = extracted.get("authors") or []
        author = base.author or (", ".join(a for a in authors if a) or None)
        extracted_body = (extracted.get("body_text") or "").strip()
        body_text = extracted_body or base.body_text
        title = base.title.strip() or (extracted.get("title") or "").strip()
        summary = base.summary.strip() or (extracted.get("summary") or "").strip()
        canonical = (
            (extracted.get("canonical_url") or "").strip()
            or base.canonical_url
            or (extracted.get("url") or "").strip()
            or target_url
        )
        published_at = base.published_at or extracted.get("publish_date")

        meta = dict(base.metadata)
        if extracted_body:
            meta["scrape_status"] = "full"
            meta.pop("scrape_error", None)
        elif body_text.strip():
            meta["scrape_status"] = "snippet_fallback"
            if last_error:
                meta["scrape_error"] = last_error[:300]
        else:
            meta["scrape_status"] = "failed"
            if last_error:
                meta["scrape_error"] = last_error[:300]

        return RawFeedItem(
            url=(extracted.get("url") or base.url or target_url),
            canonical_url=canonical,
            title=title,
            source_name=base.source_name or infer_source_name(canonical),
            author=author,
            published_at=published_at,
            summary=summary,
            body_text=body_text,
            category=base.category,
            ingest_source=base.ingest_source,
            metadata=meta,
        )


def _extract_entry_body(entry: Any) -> str:
    content_blocks = entry.get("content") or []
    if isinstance(content_blocks, list) and content_blocks:
        parts = [
            str(block.get("value", ""))
            for block in content_blocks
            if isinstance(block, dict) and block.get("value")
        ]
        if parts:
            return "\n".join(parts)
    return str(entry.get("summary") or entry.get("description") or "")


def _extract_entry_category(entry: Any) -> str:
    tags = entry.get("tags") or []
    if isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, dict) and tag.get("term"):
                return str(tag["term"]).strip().lower()
    if entry.get("category"):
        return str(entry["category"]).strip().lower()
    return "world"


class RSSFeedSource:
    """Async RSS/Atom/RDF feed poller with ETag / Last-Modified checkpoints."""

    def __init__(
        self,
        config: NewsConfig,
        extractor: NewspaperExtractor | None = None,
        http_client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ) -> None:
        self.config = config
        self.extractor = extractor or NewspaperExtractor(
            timeout_seconds=config.http_timeout_seconds,
            user_agent=config.user_agent,
            max_concurrency=config.max_concurrent_fetches,
            max_retries=config.scrape_max_retries,
            retry_delay_seconds=config.scrape_retry_delay_seconds,
        )
        self._http_client_factory = http_client_factory

    def _make_client(self) -> httpx.AsyncClient:
        if self._http_client_factory is not None:
            return self._http_client_factory()
        return httpx.AsyncClient(
            timeout=self.config.http_timeout_seconds,
            follow_redirects=True,
            headers={"User-Agent": self.config.user_agent},
        )

    async def fetch_feed(
        self,
        feed_url: str,
        checkpoint: FeedCheckpoint | None = None,
    ) -> tuple[list[RawFeedItem], FeedCheckpoint]:
        """Poll one RSS/RDF feed and return normalized raw items + updated checkpoint."""
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        headers: dict[str, str] = {}
        if checkpoint:
            if checkpoint.etag:
                headers["If-None-Match"] = checkpoint.etag
            if checkpoint.last_modified:
                headers["If-Modified-Since"] = checkpoint.last_modified

        async with self._make_client() as client:
            response = await client.get(feed_url, headers=headers)
            if response.status_code == 304:
                updated = FeedCheckpoint(
                    feed_key=feed_url,
                    feed_type="rss",
                    etag=checkpoint.etag if checkpoint else None,
                    last_modified=checkpoint.last_modified if checkpoint else None,
                    last_polled_at=now_iso,
                    last_success_at=now_iso,
                    last_published_at=checkpoint.last_published_at if checkpoint else None,
                    consecutive_failures=0,
                    last_error=None,
                )
                return [], updated
            response.raise_for_status()
            feed_text = response.text
            resp_etag = response.headers.get("ETag")
            resp_last_mod = response.headers.get("Last-Modified")

        parsed = feedparser.parse(feed_text)
        feed_meta = parsed.get("feed") or {}
        feed_title = str(feed_meta.get("title") or "").strip()
        default_source = infer_source_name(feed_url, feed_title)

        items: list[RawFeedItem] = []
        newest_published = checkpoint.last_published_at if checkpoint else None

        for entry in parsed.get("entries") or []:
            link = str(entry.get("link") or "").strip()
            if not link:
                continue
            published_raw = (
                entry.get("published_parsed")
                or entry.get("updated_parsed")
                or entry.get("published")
                or entry.get("updated")
            )
            published_iso = normalize_published_at(published_raw, fallback_now=False)
            if published_iso and (newest_published is None or published_iso > newest_published):
                newest_published = published_iso

            raw_body = _extract_entry_body(entry)
            summary = str(entry.get("summary") or entry.get("description") or "")
            author = str(entry.get("author") or "").strip() or None

            items.append(
                RawFeedItem(
                    url=link,
                    title=str(entry.get("title") or "").strip(),
                    source_name=default_source,
                    author=author,
                    published_at=published_iso or published_raw,
                    summary=summary,
                    body_text=raw_body,
                    category=_extract_entry_category(entry),
                    ingest_source="rss",
                    metadata={"feed_url": feed_url},
                )
            )

        if self.config.fetch_full_text_for_rss and items:
            items = await self._enrich_items(items)

        updated_cp = FeedCheckpoint(
            feed_key=feed_url,
            feed_type="rss",
            etag=resp_etag or (checkpoint.etag if checkpoint else None),
            last_modified=resp_last_mod or (checkpoint.last_modified if checkpoint else None),
            last_polled_at=now_iso,
            last_success_at=now_iso,
            last_published_at=newest_published,
            consecutive_failures=0,
            last_error=None,
        )
        return items, updated_cp

    async def _enrich_items(self, items: Sequence[RawFeedItem]) -> list[RawFeedItem]:
        async def _maybe_extract(item: RawFeedItem) -> RawFeedItem:
            cleaned_len = len(clean_article_text(item.body_text))
            if cleaned_len >= self.config.min_body_chars_skip_fetch:
                return item
            return await self.extractor.extract(item.url, fallback_item=item)

        return list(await asyncio.gather(*(_maybe_extract(item) for item in items)))


def _split_gnews_title_and_publisher(
    raw_title: str, publisher: Any
) -> tuple[str, str]:
    source = ""
    if isinstance(publisher, dict):
        source = str(publisher.get("title") or "").strip()
    elif isinstance(publisher, str):
        source = publisher.strip()

    title = (raw_title or "").strip()
    if source and title.endswith(f" - {source}"):
        title = title[: -len(f" - {source}")].strip()
    return title, source


class GNewsSource:
    """Async wrapper over GNews for monitored domains, topics, and queries."""

    def __init__(
        self,
        config: NewsConfig,
        extractor: NewspaperExtractor | None = None,
        gnews_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.config = config
        self.extractor = extractor or NewspaperExtractor(
            timeout_seconds=config.http_timeout_seconds,
            user_agent=config.user_agent,
            max_concurrency=config.max_concurrent_fetches,
            max_retries=config.scrape_max_retries,
            retry_delay_seconds=config.scrape_retry_delay_seconds,
        )
        self._gnews_factory = gnews_factory

    def _create_client(self) -> Any:
        if self._gnews_factory is not None:
            return self._gnews_factory(
                language=self.config.gnews_language,
                country=self.config.gnews_country,
                period=self.config.gnews_period,
                max_results=self.config.gnews_max_results,
            )
        from gnews import GNews

        return GNews(
            language=self.config.gnews_language,
            country=self.config.gnews_country,
            period=self.config.gnews_period,
            max_results=self.config.gnews_max_results,
        )

    def _fetch_domain_sync(self, domain: str) -> list[dict[str, Any]]:
        client = self._create_client()
        if hasattr(client, "get_news_by_site"):
            return list(client.get_news_by_site(domain) or [])
        return list(client.get_news(f"site:{domain}") or [])

    def _fetch_topic_sync(self, topic: str) -> list[dict[str, Any]]:
        client = self._create_client()
        return list(client.get_news_by_topic(topic) or [])

    def _fetch_query_sync(self, query: str) -> list[dict[str, Any]]:
        client = self._create_client()
        return list(client.get_news(query) or [])

    def _records_to_items(
        self,
        records: Sequence[dict[str, Any]],
        *,
        default_domain: str = "",
        category: str = "world",
        query_label: str = "",
    ) -> list[RawFeedItem]:
        items: list[RawFeedItem] = []
        for entry in records:
            if not isinstance(entry, dict):
                continue
            url = str(entry.get("url") or "").strip()
            if not url:
                continue
            title, publisher_name = _split_gnews_title_and_publisher(
                str(entry.get("title") or ""), entry.get("publisher")
            )
            source_name = infer_source_name(
                f"https://{default_domain}" if default_domain and "news.google.com" in urlparse(url).netloc else url,
                publisher_name,
            )
            description = str(entry.get("description") or "").strip()
            items.append(
                RawFeedItem(
                    url=url,
                    title=title,
                    source_name=source_name,
                    published_at=entry.get("published date") or entry.get("published_at"),
                    summary=description,
                    body_text=description,
                    category=category,
                    ingest_source="gnews",
                    metadata={
                        "gnews_query": query_label,
                        "monitored_domain": default_domain,
                    },
                )
            )
        return items

    async def fetch_domain(self, domain: str) -> list[RawFeedItem]:
        """Fetch latest GNews articles restricted to a monitored newsroom domain."""
        records = await asyncio.to_thread(self._fetch_domain_sync, domain)
        items = self._records_to_items(
            records,
            default_domain=domain,
            category="world",
            query_label=f"site:{domain}",
        )
        if self.config.fetch_full_text_for_gnews and items:
            items = list(
                await asyncio.gather(
                    *(self.extractor.extract(item.url, fallback_item=item) for item in items)
                )
            )
        return items

    async def fetch_all(self) -> list[RawFeedItem]:
        """Poll all configured GNews monitored domains, topics, and keyword queries."""
        tasks: list[asyncio.Future[list[RawFeedItem]] | Any] = [
            self.fetch_domain(domain)
            for domain in self.config.gnews_monitored_domains
        ]

        async def _topic(topic: str) -> list[RawFeedItem]:
            records = await asyncio.to_thread(self._fetch_topic_sync, topic)
            items = self._records_to_items(
                records, category=topic.lower(), query_label=f"topic:{topic}"
            )
            if self.config.fetch_full_text_for_gnews and items:
                items = list(
                    await asyncio.gather(
                        *(
                            self.extractor.extract(item.url, fallback_item=item)
                            for item in items
                        )
                    )
                )
            return items

        async def _query(q: str) -> list[RawFeedItem]:
            records = await asyncio.to_thread(self._fetch_query_sync, q)
            items = self._records_to_items(records, category="world", query_label=q)
            if self.config.fetch_full_text_for_gnews and items:
                items = list(
                    await asyncio.gather(
                        *(
                            self.extractor.extract(item.url, fallback_item=item)
                            for item in items
                        )
                    )
                )
            return items

        tasks.extend(_topic(topic) for topic in self.config.gnews_topics)
        tasks.extend(_query(q) for q in self.config.gnews_queries)
        if not tasks:
            return []

        results = await asyncio.gather(*tasks, return_exceptions=True)
        collected: list[RawFeedItem] = []
        for result in results:
            if isinstance(result, Exception):
                logger.warning("GNews poll task failed: %s", result)
                continue
            collected.extend(result)
        return collected
