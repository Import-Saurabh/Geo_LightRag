"""Hardcore unit and integration tests for EntityResolver, GraphWriter atomicity, event dedup, and edge integrity."""
import uuid
import pytest

from server.database import GraphStore, get_db
from server.ingestion.resolver import EntityResolver
from server.ingestion.writer import GraphWriter
from server.models import Article, Entity, utc_now_iso


@pytest.fixture(autouse=True)
def clean_tables():
    yield
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE entity_event_links, claims, relationships, events, entities, articles, ingestion_jobs RESTART IDENTITY CASCADE"
        )


def test_canonical_alias_and_rapidfuzz_resolution():
    # Seed canonical United States and Donald Trump
    GraphStore.upsert_entities_batch([
        Entity(
            id="united-states",
            entity_type="country",
            canonical_name="United States",
            aliases=["USA"],
        ),
        Entity(
            id="donald-trump",
            entity_type="person",
            canonical_name="Donald Trump",
            aliases=[],
        ),
    ])

    assert EntityResolver.resolve_entity_id("usa", "U.S.", entity_type="country") == "united-states"
    assert EntityResolver.resolve_entity_id("u-s-a", "United States of America", entity_type="country") == "united-states"
    assert EntityResolver.resolve_entity_id("president-donald-trump", "President Donald Trump", entity_type="person") == "donald-trump"


def test_entity_type_collision_guard_prevents_bad_merges():
    GraphStore.upsert_entity(
        Entity(id="georgia", entity_type="country", canonical_name="Georgia", aliases=[])
    )
    # A US state ("location") named Georgia must NOT merge into the country "georgia"
    resolved_loc = EntityResolver.resolve_entity_id("georgia", "Georgia", entity_type="location")
    assert resolved_loc == "georgia-location"
    assert resolved_loc != "georgia"


def test_event_deduplication_and_dangling_edge_rejection_and_corroboration(monkeypatch):
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))

    art1 = Article(
        id=str(uuid.uuid4()),
        url="https://bbc.com/world/strike-1",
        url_hash="uh1",
        publisher="BBC News",
        headline="Airstrike reported near Red Sea port",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    art2 = Article(
        id=str(uuid.uuid4()),
        url="https://aljazeera.com/news/strike-1",
        url_hash="uh2",
        publisher="Al Jazeera",
        headline="Red Sea port hit by airstrike",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )

    ext1 = {
        "entities": [
            {"id": "us", "label": "U.S.", "type": "country", "aliases": []},
            {"id": "houthi-movement", "label": "Houthi Movement", "type": "armed_group", "aliases": []},
        ],
        "events": [
            {
                "id": "2026-10-red-sea-strike",
                "event_type": "military_action",
                "summary": "Airstrike hit port facilities in the Red Sea",
                "event_time": "2026-10-12",
                "location": "Red Sea",
                "participants": ["us", "houthi-movement"],
                "article_index": 1,
            }
        ],
        "relationships": [
            {
                "source": "us",
                "target": "houthi-movement",
                "type": "OPPOSES",
                "description": "Naval confrontation",
                "article_index": 1,
            },
            # Dangling hallucinated endpoint must be dropped!
            {
                "source": "us",
                "target": "ghost-nonexistent-actor",
                "type": "SANCTIONS",
                "description": "Hallucinated edge",
                "article_index": 1,
            },
        ],
        "claims": [
            {
                "claim_text": "Port facilities sustained damage in overnight strike.",
                "subject": "us",
                "predicate": "struck",
                "object": "houthi-movement",
                "attribution": "BBC News",
                "article_index": 1,
            }
        ],
    }

    stats1 = GraphWriter.persist_extraction([art1], ext1)
    assert stats1["relationships_created"] == 1  # dangling edge dropped!
    assert GraphStore.get_entity("ghost-nonexistent-actor") is None

    # Verify claim linked to the single event in article 1
    claims = GraphStore.get_claims_and_evidence(["united-states"])
    assert len(claims) == 1
    assert claims[0]["event_id"] == "2026-10-red-sea-strike"

    # Second outlet reports the SAME event with a different raw event ID -> must deduplicate!
    ext2 = {
        "entities": [
            {"id": "united-states", "label": "United States", "type": "country", "aliases": []},
            {"id": "houthi-movement", "label": "Houthi Movement", "type": "armed_group", "aliases": []},
        ],
        "events": [
            {
                "id": "al-jazeera-red-sea-port-strike",
                "event_type": "military_action",
                "summary": "Airstrike hit port facilities at the Red Sea",
                "event_time": "2026-10-12",
                "location": "Red Sea",
                "participants": ["united-states", "houthi-movement"],
                "article_index": 1,
            }
        ],
        "relationships": [
            {
                "source": "united-states",
                "target": "houthi-movement",
                "type": "OPPOSES",
                "description": "Confirmed maritime clash",
                "article_index": 1,
            }
        ],
        "claims": [],
    }
    GraphWriter.persist_extraction([art2], ext2)

    with get_db() as conn:
        event_count = conn.execute("SELECT COUNT(*) AS cnt FROM events").fetchone()["cnt"]
        rel_row = conn.execute(
            "SELECT metadata FROM relationships WHERE source_id = 'united-states' AND target_id = 'houthi-movement'"
        ).fetchone()
    assert event_count == 1
    assert rel_row["metadata"]["corroboration_count"] == 2
    assert set(rel_row["metadata"]["evidence_article_ids"]) == {art1.id, art2.id}


def test_persist_extraction_rolls_back_atomically_on_error(monkeypatch):
    """If DB fails midway through persist_extraction, articles must NOT be left committed as extracted."""
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))

    art = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/atomic-rollback-test",
        url_hash="auh1",
        headline="Atomic Test",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )

    def boom(*args, **kwargs):
        raise RuntimeError("Simulated mid-transaction DB failure")

    monkeypatch.setattr(GraphStore, "upsert_relationships_batch", staticmethod(boom))

    with pytest.raises(RuntimeError, match="Simulated mid-transaction"):
        GraphWriter.persist_extraction(
            [art],
            {
                "entities": [{"id": "atom-a", "label": "Atom A", "type": "concept"}],
                "events": [],
                "relationships": [],
                "claims": [],
            },
        )

    # Because everything runs inside one transaction, neither article nor entity was committed!
    assert GraphStore.get_article(art.id) is None
    assert GraphStore.get_entity("atom-a") is None
