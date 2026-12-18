"""Offline tests for the SQLite sidecar metadata store and news deduplicator."""

from __future__ import annotations

from pathlib import Path

import pytest

from lightrag.news.cleaner import normalize_article
from lightrag.news.dedup import NewsDeduplicator
from lightrag.news.models import FeedCheckpoint, RawFeedItem
from lightrag.news.sidecar import SQLiteNewsSidecarStore


pytestmark = pytest.mark.offline


def _make_article(
    *,
    url: str,
    title: str,
    body: str,
    published_at: str = "2026-12-16T12:00:00Z",
    source: str = "Reuters",
    category: str = "world",
):
    return normalize_article(
        RawFeedItem(
            url=url,
            title=title,
            body_text=body,
            published_at=published_at,
            source_name=source,
            category=category,
            ingest_source="rss",
        )
    )


async def test_sqlite_sidecar_filtering_stats_and_checkpoints(tmp_path: Path):
    db_path = tmp_path / "news_sidecar.db"
    store = SQLiteNewsSidecarStore(db_path)
    await store.initialize()
    try:
        a1 = _make_article(
            url="https://www.reuters.com/world/a1",
            title="Summit Opens in Geneva",
            body="Leaders opened talks in Geneva on climate finance and trade corridors.",
            published_at="2026-12-15T10:00:00Z",
            source="Reuters",
            category="world",
        )
        a2 = _make_article(
            url="https://www.bloomberg.com/news/a2",
            title="Markets Rally After Rate Hold",
            body="Equities rose sharply in Frankfurt and London after central bank guidance.",
            published_at="2026-12-16T15:00:00Z",
            source="Bloomberg",
            category="business",
        )
        await store.upsert_article(a1, status="indexed")
        await store.upsert_article(a2, status="indexed")

        # Date range filter
        ids_dec16 = await store.filter_doc_ids(
            published_from="2026-12-16T00:00:00Z",
            published_to="2026-12-16T23:59:59Z",
        )
        assert ids_dec16 == [a2.doc_id]

        # Outlet & category filter
        ids_reuters = await store.filter_doc_ids(sources=["reuters"], categories=["world"])
        assert ids_reuters == [a1.doc_id]

        # Citation lookup
        recs = await store.get_articles_by_doc_ids([a1.doc_id, a2.doc_id])
        assert recs[a1.doc_id].source_name == "Reuters"
        assert recs[a2.doc_id].title == "Markets Rally After Rate Hold"

        # Stats & checkpoints
        stats = await store.get_stats()
        assert stats["total"] == 2
        assert stats["by_status"]["indexed"] == 2
        assert stats["by_source"]["Reuters"] == 1

        cp = FeedCheckpoint(
            feed_key="http://feeds.bbci.co.uk/news/world/rss.xml",
            feed_type="rss",
            etag='"etag-1"',
            last_polled_at="2026-12-16T16:00:00Z",
            last_success_at="2026-12-16T16:00:00Z",
        )
        await store.upsert_checkpoint(cp)
        loaded_cp = await store.get_checkpoint(cp.feed_key)
        assert loaded_cp is not None
        assert loaded_cp.etag == '"etag-1"'
    finally:
        await store.close()


async def test_deduplicator_catches_exact_syndication_and_wire_near_duplicates(tmp_path: Path):
    store = SQLiteNewsSidecarStore(tmp_path / "dedup.db")
    await store.initialize()
    try:
        base = _make_article(
            url="https://www.reuters.com/world/trade-deal-2026?utm_source=x",
            title="European Union and Mercosur Finalize Strategic Trade Agreement in Brussels",
            body=(
                "European Union negotiators and Mercosur ministers signed a sweeping strategic "
                "trade agreement in Brussels on Wednesday after twenty years of talks covering "
                "industrial tariffs, agricultural quotas, and climate compliance mechanisms."
            ),
            published_at="2026-12-16T12:00:00Z",
            source="Reuters",
        )
        await store.upsert_article(base, status="indexed")
        dedup = NewsDeduplicator(store, window_hours=72)

        # 1. Exact URL (different tracking params) -> exact duplicate
        repolled = _make_article(
            url="https://www.reuters.com/world/trade-deal-2026?fbclid=999",
            title=base.title,
            body=base.body_text,
            published_at="2026-12-16T12:00:00Z",
            source="Reuters",
        )
        decision1, _ = await dedup.check(repolled)
        assert decision1.is_duplicate is True
        assert decision1.reason == "exact_url_and_hash"

        # 2. Different URL, identical wire copy -> exact content hash duplicate
        syndicated = _make_article(
            url="https://www.euronews.com/2026/12/16/eu-mercosur",
            title=base.title,
            body=base.body_text,
            published_at="2026-12-16T13:00:00Z",
            source="Euronews",
        )
        decision2, _ = await dedup.check(syndicated)
        assert decision2.is_duplicate is True
        assert decision2.reason == "exact_content_hash"

        # 3. Wire pickup with slightly edited headline & body within 72h -> near-duplicate
        wire_pickup = _make_article(
            url="https://www.france24.com/en/europe/eu-mercosur-pact",
            title="EU and Mercosur Finalize Strategic Trade Agreement in Brussels",
            body=(
                "European Union negotiators and Mercosur ministers signed a sweeping strategic "
                "trade agreement in Brussels on Wednesday after twenty years of talks covering "
                "industrial tariffs, agricultural quotas, and climate compliance rules. "
                "Officials praised the pact as a milestone."
            ),
            published_at="2026-12-17T08:00:00Z",
            source="France 24",
        )
        decision3, _ = await dedup.check(wire_pickup)
        assert decision3.is_duplicate is True
        assert decision3.reason in ("near_duplicate_wire_body", "near_duplicate_headline")

        # 4. Similar story outside the 72-hour window -> allowed as separate coverage
        old_follow_up = _make_article(
            url="https://www.france24.com/en/europe/eu-mercosur-old",
            title=wire_pickup.title,
            body=wire_pickup.body_text,
            published_at="2026-12-01T08:00:00Z",
            source="France 24",
        )
        decision4, _ = await dedup.check(old_follow_up)
        assert decision4.is_duplicate is False
    finally:
        await store.close()


async def test_deduplicator_embedding_similarity_and_content_update(tmp_path: Path):
    store = SQLiteNewsSidecarStore(tmp_path / "emb.db")
    await store.initialize()

    async def fake_embed(texts: list[str]) -> list[list[float]]:
        out = []
        for t in texts:
            low = t.lower()
            if "central bank" in low or "rate decision" in low:
                out.append([0.9, 0.1, 0.0])
            else:
                out.append([0.0, 0.1, 0.9])
        return out

    try:
        dedup = NewsDeduplicator(
            store,
            window_hours=72,
            embedding_threshold=0.95,
            embedding_func=fake_embed,
            update_on_content_change=True,
        )
        a1 = _make_article(
            url="https://www.bloomberg.com/news/ecb-1",
            title="Central Bank Holds Benchmark Rate",
            body="Policymakers kept rates steady at the December meeting in Frankfurt.",
            published_at="2026-12-16T10:00:00Z",
            source="Bloomberg",
        )
        emb1 = await dedup.compute_article_embedding(a1)
        await store.upsert_article(a1, status="indexed", embedding=emb1)

        # Different wording, identical topic embedding -> caught by cosine similarity
        a2 = _make_article(
            url="https://www.reuters.com/markets/rate-decision",
            title="Frankfurt Monetary Policy Announcement",
            body="Rate decision leaves borrowing costs unchanged according to officials.",
            published_at="2026-12-16T11:00:00Z",
            source="Reuters",
        )
        decision_emb, _ = await dedup.check(a2)
        assert decision_emb.is_duplicate is True
        assert decision_emb.reason == "near_duplicate_embedding"

        # Same URL with updated breaking body -> flagged as update when update_on_content_change=True
        updated = _make_article(
            url="https://www.bloomberg.com/news/ecb-1",
            title="Central Bank Holds Benchmark Rate After Split Vote",
            body="Updated breaking details: two governors dissented in favor of a 25bp cut.",
            published_at="2026-12-16T12:00:00Z",
            source="Bloomberg",
        )
        decision_upd, _ = await dedup.check(updated)
        assert decision_upd.is_duplicate is False
        assert decision_upd.is_update is True
    finally:
        await store.close()
