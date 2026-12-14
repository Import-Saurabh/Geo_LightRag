"""Unit tests for PostgreSQL database layer, models, batching, and graph queries."""
import uuid
import pytest

from server.database import GraphStore, get_db
from server.ingestion.writer import GraphWriter
from server.models import Article, Entity, Event, Message, Relationship, utc_now_iso


@pytest.fixture(autouse=True)
def clean_test_tables():
    """Truncate mutable test data between database tests while keeping isolation."""
    yield
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE entity_event_links, claims, relationships, events, entities, articles, messages, conversations, ingestion_jobs RESTART IDENTITY CASCADE"
        )
        conn.execute(
            "UPDATE ingestion_control SET is_paused = FALSE, paused_at = NULL, paused_until = NULL, pause_reason = NULL, error_code = NULL, last_error = NULL WHERE id = 'default'"
        )


def test_entity_crud_and_search():
    ent = Entity(
        id="test-saudi-arabia",
        entity_type="country",
        canonical_name="Kingdom of Saudi Arabia",
        description="Major Middle Eastern sovereign state.",
        aliases=["KSA", "Saudi"],
    )
    GraphStore.upsert_entity(ent)

    fetched = GraphStore.get_entity("test-saudi-arabia")
    assert fetched is not None
    assert fetched["canonical_name"] == "Kingdom of Saudi Arabia"
    assert "KSA" in fetched["aliases"]

    # PostgreSQL GIN FTS search
    results = GraphStore.search_entities("Saudi")
    assert len(results) >= 1
    assert any(r["id"] == "test-saudi-arabia" for r in results)

    # Hyphenated / punctuation search must not crash
    hyphen_results = GraphStore.search_entities("test-saudi")
    assert any(r["id"] == "test-saudi-arabia" for r in hyphen_results)


def test_event_crud():
    ev = Event(
        id="test-summit-2026",
        event_type="diplomatic_meeting",
        summary="High-level security summit in Riyadh.",
        event_time="2026-10-11",
        location="Riyadh",
    )
    GraphStore.upsert_event(ev)

    fetched = GraphStore.get_event("test-summit-2026")
    assert fetched is not None
    assert fetched["summary"] == "High-level security summit in Riyadh."
    assert fetched["location"] == "Riyadh"


def test_relationship_and_subgraph():
    ent1 = Entity(id="node-a", entity_type="country", canonical_name="Node A")
    ent2 = Entity(id="node-b", entity_type="country", canonical_name="Node B")
    ent3 = Entity(id="node-c", entity_type="country", canonical_name="Node C")
    GraphStore.upsert_entities_batch([ent1, ent2, ent3])

    rel1 = Relationship(
        id="rel-1",
        source_id="node-a",
        target_id="node-b",
        relationship_type="ALLIES_WITH",
        description="Mutual alliance",
    )
    rel2 = Relationship(
        id="rel-2",
        source_id="node-b",
        target_id="node-c",
        relationship_type="TRADE_WITH",
        description="Economic partnership",
    )
    GraphStore.upsert_relationships_batch([rel1, rel2])

    rels = GraphStore.get_relationships_for_entity("node-b")
    assert len(rels) == 2

    # Subgraph multi-hop via PostgreSQL WITH RECURSIVE CTE
    subgraph = GraphStore.get_subgraph(["node-a"], max_hops=2)
    sub_node_ids = {n["id"] for n in subgraph["nodes"]}
    assert "node-a" in sub_node_ids
    assert "node-b" in sub_node_ids
    assert "node-c" in sub_node_ids


def test_article_deduplication():
    art1 = Article(
        id=str(uuid.uuid4()),
        url="https://www.bbc.com/news/world-12345?utm_source=rss",
        url_hash="hash1",
        headline="Breaking News Test",
    )
    is_new = GraphStore.upsert_article(art1)
    assert is_new is True

    # Same URL should update status rather than inserting duplicate
    art2 = Article(
        id=str(uuid.uuid4()),
        url="https://www.bbc.com/news/world-12345?utm_source=rss",
        url_hash="hash1",
        headline="Breaking News Test (Duplicate)",
        extraction_status="extracted",
    )
    is_duplicate = GraphStore.upsert_article(art2)
    assert is_duplicate is False
    assert GraphStore.article_extracted_by_url(art2.url) is True


def test_conversations_and_messages():
    conv_id = "test-conv-123"
    GraphStore.create_conversation(conv_id, title="Test Chat")

    msg = Message(
        id="msg-1",
        conversation_id=conv_id,
        role="user",
        content="What is happening in the Middle East?",
    )
    GraphStore.save_message(msg)

    conv = GraphStore.get_conversation(conv_id)
    assert conv is not None
    assert conv["title"] == "Test Chat"
    assert len(conv["messages"]) == 1
    assert conv["messages"][0]["content"] == "What is happening in the Middle East?"


def test_batched_writer_populates_entity_event_links_and_dedups_claims(monkeypatch):
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))
    art = Article(
        id=str(uuid.uuid4()),
        url="https://reuters.com/world/batched-test",
        url_hash="bh1",
        headline="Summit Test",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    extracted = {
        "entities": [
            {"id": "france", "label": "France", "type": "country", "aliases": ["French Republic"]},
            {"id": "germany", "label": "Germany", "type": "country", "aliases": []},
        ],
        "events": [
            {
                "id": "paris-summit-2026",
                "event_type": "diplomatic_meeting",
                "summary": "France and Germany hold joint summit",
                "participants": ["france", "germany"],
                "article_index": 1,
            }
        ],
        "relationships": [
            {
                "source": "france",
                "target": "germany",
                "type": "NEGOTIATES_WITH",
                "description": "Joint summit",
                "article_index": 1,
            }
        ],
        "claims": [
            {
                "claim_text": "Leaders agreed on joint defense.",
                "subject": "france",
                "predicate": "agreed with",
                "object": "germany",
                "attribution": "Reuters",
                "article_index": 1,
            }
        ],
    }

    stats = GraphWriter.persist_extraction([art], extracted)
    assert stats["entities_created"] == 2
    assert stats["events_created"] == 1
    assert stats["relationships_created"] == 1
    assert stats["claims_created"] == 1

    # Entity-event link should allow retrieval by participant even if summary doesn't contain entity ID
    events = GraphStore.get_events_for_entities(["germany"])
    assert any(e["id"] == "paris-summit-2026" for e in events)

    # Re-persisting same extraction should not duplicate claims
    GraphWriter.persist_extraction([art], extracted)
    claims = GraphStore.get_claims_and_evidence(["france"])
    assert len(claims) == 1


def test_seed_from_demo_if_empty_populates_all_tables():
    from server.database import seed_from_demo_if_empty

    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE entity_event_links, claims, relationships, events, entities, articles RESTART IDENTITY CASCADE"
        )

    assert seed_from_demo_if_empty() is True
    with get_db() as conn:
        ent_cnt = conn.execute("SELECT COUNT(*) AS c FROM entities").fetchone()["c"]
        rel_cnt = conn.execute("SELECT COUNT(*) AS c FROM relationships").fetchone()["c"]
        art_cnt = conn.execute("SELECT COUNT(*) AS c FROM articles").fetchone()["c"]
        claim_cnt = conn.execute("SELECT COUNT(*) AS c FROM claims").fetchone()["c"]

    assert ent_cnt > 500
    assert rel_cnt > 500
    assert art_cnt > 50
    assert claim_cnt > 50
