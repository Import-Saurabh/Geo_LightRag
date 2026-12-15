"""Hardcore end-to-end integration tests for IngestionPipeline, pending queue, dedup, and caching."""
import uuid

import pytest

from server.config import settings
from server.database import GraphStore, get_db
from server.ingestion import pipeline as pipeline_mod
from server.ingestion import sources as sources_mod
from server.ingestion.pipeline import IngestionPipeline
from server.ingestion.writer import GraphWriter
from server.models import Article, utc_now_iso


@pytest.fixture(autouse=True)
def clean_db_between_tests():
    yield
    GraphStore.resume_ingestion("test cleanup")
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE feed_cache, entity_event_links, claims, relationships, events, entities, articles, ingestion_jobs RESTART IDENTITY CASCADE"
        )


def test_pending_queue_carries_over_across_runs(monkeypatch):
    """Bug #4 regression: overflow articles past max_process_per_run must be queued as pending and processed on later runs."""
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))
    monkeypatch.setattr(settings, "max_process_per_run", 2)

    topics = [
        ("Tokyo semiconductor export agreement reached", "Japanese and European trade officials signed a microchip supply chain pact in Tokyo."),
        ("Nairobi climate finance summit opens", "African Union delegates met in Nairobi to negotiate sovereign green debt relief packages."),
        ("Oslo offshore wind auction expands", "Norwegian energy regulators approved new North Sea wind turbine zones near Oslo."),
        ("Cairo ceasefire mediation talks resume", "Egyptian diplomats hosted regional envoys in Cairo to discuss humanitarian corridors."),
        ("Ottawa critical minerals tariff review", "Canadian officials announced updated customs duties on imported electric vehicle batteries."),
    ]
    all_discovered = [
        Article(
            id=str(uuid.uuid4()),
            url=f"https://bbc.com/world/story-{i}",
            url_hash=f"uh-{i}",
            publisher="BBC News",
            headline=topics[i][0],
            summary=topics[i][1],
            content_excerpt=topics[i][1],
            content_hash=f"ch-unique-{i}",
            feed_source="https://bbc.com/rss",
            published_at=utc_now_iso(),
            ingested_at=utc_now_iso(),
        )
        for i in range(5)
    ]

    extracted_calls: list[list[str]] = []

    def mock_extract(articles):
        extracted_calls.append([a.url for a in articles])
        for a in articles:
            a.extraction_status = "extracted"
        return {
            "entities": [{"id": "united-nations", "label": "United Nations", "type": "organisation"}],
            "events": [],
            "relationships": [],
            "claims": [],
            "failed_article_count": 0,
            "paused": False,
        }

    p = IngestionPipeline()
    # Run 1 discovers 5 articles, max_process=2 -> extracts 2, saves 3 as pending
    monkeypatch.setattr(p.sources, "discover_articles", lambda max_per_feed=None: list(all_discovered))
    monkeypatch.setattr(sources_mod, "scrape_articles_parallel", lambda arts, **kw: arts)
    monkeypatch.setattr(p.extractor, "extract", mock_extract)

    job1 = p.run(trigger="manual")
    assert job1.status == "completed"
    assert job1.articles_processed == 2

    # Run 2: feeds return EMPTY (articles rotated off feed), yet next 2 pending articles are drained!
    monkeypatch.setattr(p.sources, "discover_articles", lambda max_per_feed=None: [])
    job2 = p.run(trigger="manual")
    assert job2.status == "completed"
    assert job2.articles_processed == 2

    # Run 3: drains final remaining 1 pending article
    job3 = p.run(trigger="manual")
    assert job3.status == "completed"
    assert job3.articles_processed == 1

    all_extracted_urls = [u for batch in extracted_calls for u in batch]
    assert len(all_extracted_urls) == 5
    assert len(set(all_extracted_urls)) == 5


def test_pending_queue_round_robin_feed_fairness():
    """Verify slow feeds are not starved by high-volume fast feeds in get_pending_articles_fair."""
    fast_articles = [
        Article(
            id=str(uuid.uuid4()),
            url=f"https://fast.com/{i}",
            url_hash=f"fh-{i}",
            headline=f"Fast {i}",
            feed_source="https://fast.com/rss",
            published_at=utc_now_iso(),
            ingested_at=utc_now_iso(),
        )
        for i in range(10)
    ]
    slow_articles = [
        Article(
            id=str(uuid.uuid4()),
            url=f"https://slow.com/{i}",
            url_hash=f"sh-{i}",
            headline=f"Slow {i}",
            feed_source="https://slow.com/rss",
            published_at=utc_now_iso(),
            ingested_at=utc_now_iso(),
        )
        for i in range(2)
    ]
    GraphStore.insert_pending_articles_batch(fast_articles + slow_articles)

    selected = GraphStore.get_pending_articles_fair(limit=4)
    selected_sources = [a.feed_source for a in selected]
    assert selected_sources.count("https://fast.com/rss") == 2
    assert selected_sources.count("https://slow.com/rss") == 2


def test_content_hash_and_syndication_dedup_saves_llm_calls(monkeypatch):
    """Cost Opt Lever 1: syndicated wire duplicates and empty stubs must be skipped without LLM calls."""
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))
    monkeypatch.setattr(settings, "max_process_per_run", 10)

    wire_body = (
        "GENEVA - Trade ministers from 40 nations signed a sweeping maritime logistics agreement on Tuesday "
        "aimed at stabilizing Red Sea shipping corridors and reducing insurance surcharges."
    )
    from datetime import datetime, timedelta, timezone
    base_dt = datetime.now(timezone.utc)
    ts_art1 = base_dt.isoformat()
    ts_art2 = (base_dt - timedelta(seconds=1)).isoformat()
    ts_art3 = (base_dt - timedelta(seconds=2)).isoformat()
    ts_art4 = (base_dt - timedelta(seconds=3)).isoformat()

    art1 = Article(
        id=str(uuid.uuid4()),
        url="https://reuters.com/world/maritime-pact-2026",
        url_hash="uh-1",
        publisher="Reuters",
        headline="Trade ministers sign sweeping maritime logistics agreement in Geneva",
        summary=wire_body,
        content_excerpt=wire_body,
        content_hash=sources_mod.compute_sha256(f"Trade ministers sign sweeping maritime logistics agreement in Geneva\n{wire_body}"),
        feed_source="gnews:reuters.com",
        published_at=ts_art1,
        ingested_at=ts_art1,
    )
    # Exact same content_hash from another syndicating outlet
    art2 = Article(
        id=str(uuid.uuid4()),
        url="https://timesofindia.indiatimes.com/world/maritime-pact-copy",
        url_hash="uh-2",
        publisher="The Times of India",
        headline="Trade ministers sign sweeping maritime logistics agreement in Geneva",
        summary=wire_body,
        content_excerpt=wire_body,
        content_hash=art1.content_hash,
        feed_source="https://timesofindia.indiatimes.com/rss",
        published_at=ts_art2,
        ingested_at=ts_art2,
    )
    # Near-duplicate wire rewrite (different content_hash, >=95% headline + >=88% body)
    art3 = Article(
        id=str(uuid.uuid4()),
        url="https://euronews.com/2026/maritime-pact-geneva",
        url_hash="uh-3",
        publisher="Euronews",
        headline="Trade ministers sign sweeping maritime logistics agreement in Geneva today",
        summary=wire_body,
        content_excerpt=wire_body + " Official communique released.",
        content_hash="different-hash-near-dupe",
        feed_source="https://euronews.com/rss",
        published_at=ts_art3,
        ingested_at=ts_art3,
    )
    # Low-content stub
    art4 = Article(
        id=str(uuid.uuid4()),
        url="https://bloomberg.com/paywall-stub",
        url_hash="uh-4",
        publisher="Bloomberg",
        headline="Market update",
        summary="Subscribe",
        content_excerpt="Subscribe",
        content_hash="stub-hash",
        feed_source="gnews:bloomberg.com",
        published_at=ts_art4,
        ingested_at=ts_art4,
    )

    llm_batch_sizes: list[int] = []

    def mock_extract(articles):
        llm_batch_sizes.append(len(articles))
        for a in articles:
            a.extraction_status = "extracted"
        return {
            "entities": [{"id": "geneva", "label": "Geneva", "type": "location"}],
            "events": [],
            "relationships": [],
            "claims": [],
            "failed_article_count": 0,
            "paused": False,
        }

    p = IngestionPipeline()
    monkeypatch.setattr(p.sources, "discover_articles", lambda max_per_feed=None: [art1, art2, art3, art4])
    monkeypatch.setattr(sources_mod, "scrape_articles_parallel", lambda arts, **kw: arts)
    monkeypatch.setattr(p.extractor, "extract", mock_extract)

    job = p.run(trigger="manual")
    assert job.status == "completed"
    # Only art1 should go to the LLM; art2, art3, art4 skipped before LLM
    assert llm_batch_sizes == [1]
    assert job.articles_processed == 1
    assert job.articles_skipped == 3

    saved_art2 = GraphStore.get_article(art2.id)
    saved_art3 = GraphStore.get_article(art3.id)
    saved_art4 = GraphStore.get_article(art4.id)
    assert saved_art2["extraction_status"] == "dedup_skipped"
    assert saved_art3["extraction_status"] == "dedup_skipped"
    assert saved_art4["extraction_status"] == "skipped_low_content"


def test_rss_etag_conditional_304_caching(monkeypatch):
    """Cost Opt Lever 4: RSSConnector must store ETag/Last-Modified and honor 304 Not Modified."""
    rss_xml = b"""<?xml version="1.0" encoding="UTF-8" ?>
    <rss version="2.0"><channel><title>Test Wire</title>
    <item><title>Global Accord Signed</title><link>https://bbc.com/news/1</link><description>Details here</description></item>
    </channel></rss>"""

    seen_headers: list[dict] = []
    call_num = 0

    class MockClient:
        def get(self, url, headers=None, **kwargs):
            nonlocal call_num
            call_num += 1
            seen_headers.append(dict(headers or {}))

            class Resp:
                pass
            r = Resp()
            if call_num == 1:
                r.status_code = 200
                r.content = rss_xml
                r.headers = {"etag": '"v1-abc"', "last-modified": "Wed, 21 Oct 2026 07:28:00 GMT"}
                r.raise_for_status = lambda: None
            else:
                r.status_code = 304
                r.content = b""
                r.headers = {}
                r.raise_for_status = lambda: None
            return r

    monkeypatch.setattr(sources_mod, "_get_http_client", lambda: MockClient())
    connector = sources_mod.RSSConnector(feeds=["https://feeds.bbci.co.uk/news/world/rss.xml"])

    first = connector._fetch_single_feed("https://feeds.bbci.co.uk/news/world/rss.xml", max_per_feed=5)
    assert len(first) == 1

    second = connector._fetch_single_feed("https://feeds.bbci.co.uk/news/world/rss.xml", max_per_feed=5)
    assert second == []
    assert seen_headers[1].get("If-None-Match") == '"v1-abc"'
    assert seen_headers[1].get("If-Modified-Since") == "Wed, 21 Oct 2026 07:28:00 GMT"
