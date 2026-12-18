"""Offline tests for RSS/GNews/Newspaper4k sources, pipeline, worker, and Query API."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

import httpx
import pytest
from fastapi.testclient import TestClient

from lightrag.news.api import create_news_app
from lightrag.news.cleaner import normalize_article
from lightrag.news.config import (
    DEFAULT_GNEWS_MONITORED_DOMAINS,
    DEFAULT_RSS_FEEDS,
    NewsConfig,
)
from lightrag.news.models import NewsArticle, RawFeedItem
from lightrag.news.pipeline import NewsIngestionPipeline
from lightrag.news.sidecar import SQLiteNewsSidecarStore
from lightrag.news.sources import (
    GNewsSource,
    NewspaperExtractor,
    RSSFeedSource,
    decode_google_news_url_sync,
)
from lightrag.news.worker import NewsIngestionWorker


pytestmark = pytest.mark.offline


class _FakeIndexer:
    def __init__(self) -> None:
        self.batches: list[tuple[list[NewsArticle], list[str], list[str]]] = []

    async def insert_batch(
        self,
        articles: Sequence[NewsArticle],
        formatted_texts: Sequence[str],
        *,
        update_doc_ids: Sequence[str] = (),
    ) -> None:
        self.batches.append(
            (list(articles), list(formatted_texts), list(update_doc_ids))
        )


class _FakeExtractor(NewspaperExtractor):
    def __init__(self, texts_by_url: dict[str, str] | None = None) -> None:
        super().__init__()
        self.texts_by_url = texts_by_url or {}

    async def extract(
        self, url: str, *, fallback_item: RawFeedItem | None = None
    ) -> RawFeedItem:
        base = fallback_item or RawFeedItem(url=url)
        return RawFeedItem(
            url=url,
            canonical_url=base.canonical_url or url,
            title=base.title,
            source_name=base.source_name,
            author=base.author or "Staff Reporter",
            published_at=base.published_at,
            summary=base.summary,
            body_text=(self.texts_by_url.get(url) or "").strip() or base.body_text,
            category=base.category,
            ingest_source=base.ingest_source,
            metadata=base.metadata,
        )


def test_default_newsroom_feeds_and_gnews_domains_configured():
    cfg = NewsConfig()
    assert len(cfg.rss_feeds) == 12
    assert len(cfg.gnews_monitored_domains) == 4
    assert "http://feeds.bbci.co.uk/news/world/rss.xml" in cfg.rss_feeds
    assert "https://rss.dw.com/rdf/rss-en-world" in cfg.rss_feeds
    assert set(cfg.gnews_monitored_domains) == set(DEFAULT_GNEWS_MONITORED_DOMAINS)
    assert set(cfg.rss_feeds) == set(DEFAULT_RSS_FEEDS)


async def test_rss_source_handles_feed_and_304_etag_checkpoint():
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>BBC News - World</title>
        <item>
          <title>Trade Ministers Meet in Geneva</title>
          <link>https://www.bbc.co.uk/news/world-12345?utm_source=rss</link>
          <description>Short summary from feed.</description>
          <pubDate>Wed, 16 Dec 2026 10:00:00 GMT</pubDate>
        </item>
      </channel>
    </rss>"""

    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        if request.headers.get("if-none-match") == '"v1"':
            return httpx.Response(304)
        return httpx.Response(
            200,
            text=rss_xml,
            headers={"ETag": '"v1"', "Last-Modified": "Wed, 16 Dec 2026 10:05:00 GMT"},
        )

    transport = httpx.MockTransport(handler)
    cfg = NewsConfig(fetch_full_text_for_rss=True)
    extractor = _FakeExtractor(
        {
            "https://www.bbc.co.uk/news/world-12345?utm_source=rss": (
                "Full extracted article body covering trade ministers in Geneva discussing supply chains."
            )
        }
    )
    rss = RSSFeedSource(
        cfg,
        extractor=extractor,
        http_client_factory=lambda: httpx.AsyncClient(transport=transport),
    )

    items, cp = await rss.fetch_feed("http://feeds.bbci.co.uk/news/world/rss.xml")
    assert len(items) == 1
    assert items[0].source_name == "BBC News"
    assert "Full extracted article body" in items[0].body_text
    assert cp.etag == '"v1"'

    # Second poll with checkpoint returns 304 and skips parsing
    items_second, cp_second = await rss.fetch_feed(
        "http://feeds.bbci.co.uk/news/world/rss.xml", checkpoint=cp
    )
    assert items_second == []
    assert cp_second.etag == '"v1"'
    assert seen_headers[1].get("if-none-match") == '"v1"'


async def test_gnews_source_fetches_monitored_domains_and_falls_back_to_snippet():
    class _FakeGNewsClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def get_news_by_site(self, domain: str) -> list[dict[str, Any]]:
            return [
                {
                    "title": f"Breaking Report on {domain} - Reuters",
                    "url": f"https://{domain}/world/story-1",
                    "published date": "Wed, 16 Dec 2026 12:00:00 GMT",
                    "description": "GNews snippet summarizing policy impact on energy markets.",
                    "publisher": {"title": "Reuters"},
                }
            ]

        def get_news_by_topic(self, _topic: str) -> list[dict[str, Any]]:
            return []

        def get_news(self, _q: str) -> list[dict[str, Any]]:
            return []

    cfg = NewsConfig(
        gnews_monitored_domains=["reuters.com"],
        gnews_topics=[],
        gnews_queries=[],
        fetch_full_text_for_gnews=True,
    )
    # Empty scraped body simulates paywall -> falls back to GNews snippet cleanly
    extractor = _FakeExtractor({"https://reuters.com/world/story-1": ""})
    gnews = GNewsSource(
        cfg, extractor=extractor, gnews_factory=lambda **kw: _FakeGNewsClient(**kw)
    )
    items = await gnews.fetch_all()
    assert len(items) == 1
    assert items[0].title == "Breaking Report on reuters.com"
    assert items[0].source_name == "Reuters"
    assert "energy markets" in items[0].body_text


async def test_pipeline_and_worker_deduplicate_before_lightrag_insert(tmp_path: Path):
    store = SQLiteNewsSidecarStore(tmp_path / "pipeline.db")
    await store.initialize()
    indexer = _FakeIndexer()
    cfg = NewsConfig(
        rss_feeds=["http://feeds.bbci.co.uk/news/world/rss.xml"],
        gnews_monitored_domains=[],
        gnews_topics=[],
        min_article_chars=40,
        use_embedding_dedup=False,
    )

    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>BBC News</title>
        <item>
          <title>Central Bank Announces Policy Update</title>
          <link>https://www.bbc.co.uk/news/policy-1</link>
          <description>Policymakers announced an interest rate hold after inflation cooled across major economies.</description>
          <pubDate>Wed, 16 Dec 2026 14:00:00 GMT</pubDate>
        </item>
      </channel>
    </rss>"""

    transport = httpx.MockTransport(lambda _req: httpx.Response(200, text=rss_xml))
    rss_source = RSSFeedSource(
        cfg,
        extractor=_FakeExtractor(
            {
                "https://www.bbc.co.uk/news/policy-1": (
                    "Policymakers announced an interest rate hold on Wednesday after inflation cooled across major economies."
                )
            }
        ),
        http_client_factory=lambda: httpx.AsyncClient(transport=transport),
    )
    gnews_source = GNewsSource(cfg, gnews_factory=lambda **_kw: None)

    pipeline = NewsIngestionPipeline(
        config=cfg,
        sidecar=store,
        indexer=indexer,
        rss_source=rss_source,
        gnews_source=gnews_source,
    )
    worker = NewsIngestionWorker(pipeline, poll_interval_seconds=5.0)

    try:
        stats1 = await worker.run_once()
        assert stats1.indexed == 1
        assert len(indexer.batches) == 1
        articles, formatted_texts, _ = indexer.batches[0]
        assert formatted_texts[0].startswith("Source: BBC News | Published: 2026-12-16T14:00:00Z |")
        assert articles[0].doc_id.startswith("news-")

        # Second poll with same RSS feed skips exact duplicate before LightRAG insert
        stats2 = await worker.run_once()
        assert stats2.indexed == 0
        assert stats2.skipped_exact == 1
        assert len(indexer.batches) == 1
    finally:
        await store.close()


async def test_news_query_api_filters_by_sidecar_and_enriches_citations(tmp_path: Path):
    store = SQLiteNewsSidecarStore(tmp_path / "api.db")
    await store.initialize()

    art_reuters = normalize_article(
        RawFeedItem(
            url="https://www.reuters.com/world/summit-1",
            title="Geneva Climate Summit Reaches Accord",
            body_text="Ministers signed a climate accord in Geneva with binding clean-grid targets.",
            published_at="2026-12-16T14:30:00Z",
            source_name="Reuters",
            category="world",
            ingest_source="rss",
        )
    )
    art_bloomberg = normalize_article(
        RawFeedItem(
            url="https://www.bloomberg.com/news/rates-2",
            title="Bond Yields Dip After Policy Hold",
            body_text="Treasury yields slipped after central bank guidance.",
            published_at="2026-12-10T09:00:00Z",
            source_name="Bloomberg",
            category="business",
            ingest_source="gnews",
        )
    )
    await store.upsert_article(art_reuters, status="indexed")
    await store.upsert_article(art_bloomberg, status="indexed")

    seen_params: list[Any] = []

    class _FakeRag:
        async def aquery_llm(self, query: str, param: Any):
            seen_params.append((query, param))
            return {
                "status": "success",
                "data": {
                    "references": [
                        {"reference_id": "1", "file_path": art_reuters.doc_id}
                    ],
                    "chunks": [
                        {
                            "reference_id": "1",
                            "content": "Ministers signed a climate accord in Geneva.",
                        }
                    ],
                },
                "llm_response": {
                    "content": "Reuters reported that ministers signed a climate accord in Geneva [1].",
                    "llm_generated": True,
                },
            }

    app = create_news_app(rag=_FakeRag(), sidecar=store)
    try:
        with TestClient(app) as client:
            resp = client.post(
                "/news/query",
                json={
                    "query": "What happened at the Geneva summit?",
                    "mode": "mix",
                    "published_from": "2026-12-15",
                    "published_to": "2026-12-16",
                    "sources": ["Reuters"],
                    "include_chunk_content": True,
                },
            )
            assert resp.status_code == 200
            payload = resp.json()
            assert payload["matched_articles"] == 1
            assert seen_params[0][1].doc_ids == [art_reuters.doc_id]
            ref = payload["references"][0]
            assert ref["source_name"] == "Reuters"
            assert ref["title"] == "Geneva Climate Summit Reaches Accord"
            assert ref["published_at"] == "2026-12-16T14:30:00Z"
            assert ref["url"] == "https://www.reuters.com/world/summit-1"
            assert ref["content"] == ["Ministers signed a climate accord in Geneva."]

            # Empty filter short-circuits without calling LightRAG
            empty_resp = client.post(
                "/news/query",
                json={
                    "query": "Anything in 2020?",
                    "published_from": "2020-01-01",
                    "published_to": "2020-01-02",
                },
            )
            assert empty_resp.status_code == 200
            assert empty_resp.json()["matched_articles"] == 0
            assert len(seen_params) == 1

            # Health and articles endpoints
            health = client.get("/news/health")
            assert health.status_code == 200
            assert health.json()["indexed"] == 2

            articles_resp = client.get("/news/articles", params={"source": "Bloomberg"})
            assert articles_resp.status_code == 200
            assert len(articles_resp.json()) == 1
            assert articles_resp.json()[0]["doc_id"] == art_bloomberg.doc_id
    finally:
        await store.close()


async def test_extractor_retries_transient_errors_and_pipeline_retries_failed(tmp_path: Path):
    import base64

    encoded = base64.urlsafe_b64encode(
        b"\x08\x13https://www.reuters.com/world/decoded-story"
    ).decode("ascii").rstrip("=")
    gnews_url = f"https://news.google.com/rss/articles/{encoded}?oc=5"
    assert (
        decode_google_news_url_sync(gnews_url)
        == "https://www.reuters.com/world/decoded-story"
    )

    attempts = {"count": 0}

    class _FlakyExtractor(NewspaperExtractor):
        def _extract_sync(self, url: str, html_content: str | None = None):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("timed out")
            return {
                "url": url,
                "canonical_url": url,
                "title": "Recovered Article",
                "body_text": "Full recovered article text after transient scrape error.",
                "authors": [],
                "publish_date": None,
                "summary": "",
            }

        async def _fallback_http_extract(self, url: str):
            raise RuntimeError("http 503")

    extractor = _FlakyExtractor(max_retries=1, retry_delay_seconds=0.1)
    item = await extractor.extract(
        "https://www.bbc.co.uk/news/world-retry",
        fallback_item=RawFeedItem(
            url="https://www.bbc.co.uk/news/world-retry",
            title="Recovered Article",
            published_at="2026-12-16T12:00:00Z",
        ),
    )
    assert attempts["count"] == 2
    assert item.metadata["scrape_status"] == "full"
    assert "Full recovered article text" in item.body_text

    # Pipeline retry_failed_articles() retries sidecar failed rows
    store = SQLiteNewsSidecarStore(tmp_path / "retry.db")
    await store.initialize()
    try:
        failed_art = normalize_article(
            RawFeedItem(
                url="https://www.bbc.co.uk/news/world-retry",
                title="Recovered Article",
                body_text="Initial short snippet.",
                published_at="2026-12-16T12:00:00Z",
                metadata={"scrape_status": "failed"},
            )
        )
        await store.upsert_article(failed_art, status="failed", error_message="503")

        indexer = _FakeIndexer()
        cfg = NewsConfig(
            rss_feeds=[],
            gnews_monitored_domains=[],
            gnews_topics=[],
            use_embedding_dedup=False,
        )
        pipeline = NewsIngestionPipeline(
            config=cfg,
            sidecar=store,
            indexer=indexer,
            extractor=extractor,
        )
        stats = await pipeline.retry_failed_articles()
        assert stats.indexed == 1
        assert len(indexer.batches) == 1
        refreshed = await store.get_by_doc_id(failed_art.doc_id)
        assert refreshed is not None
        assert refreshed.lightrag_status == "indexed"
        assert refreshed.metadata["retry_count"] == 1
    finally:
        await store.close()
