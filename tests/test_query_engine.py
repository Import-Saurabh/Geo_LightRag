"""Hardcore unit and integration tests for QueryEngine, GraphRetriever, AnswerSynthesizer, query_cache, and XSS safety."""
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from server.app import app
from server.config import settings
from server.database import GraphStore, get_db
from server.models import Article, Claim, Entity, Event, Relationship, utc_now_iso
from server.query.engine import QueryEngine
from server.query.retriever import GraphRetriever
from server.query.synthesizer import AnswerSynthesizer

client = TestClient(app)


@pytest.fixture(autouse=True)
def clean_query_tables():
    yield
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE query_cache, messages, conversations, entity_event_links, claims, relationships, events, entities, articles RESTART IDENTITY CASCADE"
        )


def test_synthesizer_only_falls_back_on_400_and_uses_synthesis_model(monkeypatch):
    monkeypatch.setattr(settings, "synthesis_model", "MiniMax-M3")

    calls_500 = 0

    class Err500(Exception):
        status_code = 500

    class MockMessages500:
        @staticmethod
        def create(**kwargs):
            nonlocal calls_500
            calls_500 += 1
            raise Err500("Upstream 500")

    synth = AnswerSynthesizer()
    monkeypatch.setattr(synth.client, "messages", MockMessages500())

    with pytest.raises(RuntimeError, match="Briefing synthesis failed"):
        synth.synthesize("Test question?", [], {"nodes": [], "links": []}, [], [], [])
    # Must NOT double-call without cache_control on 500
    assert calls_500 == 1

    # Now verify 400 falls back cleanly once
    calls_400: list[dict] = []

    class Err400(Exception):
        status_code = 400

        def __str__(self):
            return "400 cache_control unsupported"

    class MockTextBlock:
        type = "text"
        text = "## Summary\nVerified answer.\n```explore_graph\n{\"entity_ids\": [\"iran\"], \"event_ids\": []}\n```"

    class MockResp:
        content = [MockTextBlock()]

    class MockMessages400:
        @staticmethod
        def create(**kwargs):
            calls_400.append(kwargs)
            if isinstance(kwargs["system"], list):
                raise Err400()
            return MockResp()

    monkeypatch.setattr(synth.client, "messages", MockMessages400())
    answer, _, ent_ids, _ = synth.synthesize("What about Iran?", [{"id": "iran", "canonical_name": "Iran"}], {"nodes": [], "links": []}, [], [], [])
    assert len(calls_400) == 2
    assert calls_400[0]["model"] == "MiniMax-M3"
    assert "Verified answer." in answer
    assert "explore_graph" not in answer
    assert ent_ids == ["iran"]


def test_query_engine_caches_answer_and_invalidates_on_graph_change(monkeypatch):
    # Seed rich graph context so QueryResearcher does not trigger external network
    art = Article(
        id=str(uuid.uuid4()),
        url="https://bbc.com/news/saudi-talks",
        url_hash="uh-saudi",
        publisher="BBC News",
        headline="Riyadh hosts maritime security talks",
        summary="Regional ministers met in Riyadh.",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    GraphStore.upsert_article(art)
    GraphStore.upsert_entity(
        Entity(id="saudi-arabia", entity_type="country", canonical_name="Saudi Arabia", aliases=["KSA"])
    )
    GraphStore.upsert_entity(
        Entity(id="red-sea", entity_type="location", canonical_name="Red Sea", aliases=[])
    )
    GraphStore.upsert_relationship(
        Relationship(
            id="saudi-arabia_INVOLVES_red-sea",
            source_id="saudi-arabia",
            target_id="red-sea",
            relationship_type="INVOLVES",
            description="Maritime security talks",
            source_article_id=art.id,
        )
    )
    GraphStore.insert_claims_batch([
        Claim(
            id=str(uuid.uuid4()),
            claim_text="Ministers discussed Red Sea shipping safety.",
            subject_entity_id="saudi-arabia",
            predicate="hosted talks on",
            object_entity_id="red-sea",
            source_article_id=art.id,
            attribution="BBC News",
        )
    ])

    synth_calls = 0

    class MockTextBlock:
        type = "text"
        text = "## Briefing\nRiyadh hosted talks.\n```explore_graph\n{\"entity_ids\": [\"saudi-arabia\"], \"event_ids\": []}\n```"

    class MockResp:
        content = [MockTextBlock()]

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            nonlocal synth_calls
            synth_calls += 1
            return MockResp()

    from server.routes import query as query_route
    monkeypatch.setattr(query_route._query_engine.synthesizer.client, "messages", MockMessages())

    # 1. First query -> invokes LLM once
    res1 = client.post("/api/query", json={"question": "What are the latest Saudi Arabia Red Sea talks?"})
    assert res1.status_code == 200
    d1 = res1.json()
    assert synth_calls == 1
    assert d1["research_metadata"]["cache_hit"] is False
    assert len(d1["citations"]) == 1

    # 2. Second identical query (even with extra whitespace/casing) -> served from Postgres query_cache ($0 LLM cost)
    res2 = client.post("/api/query", json={"question": "  what are the latest saudi arabia red sea talks? "})
    assert res2.status_code == 200
    d2 = res2.json()
    assert synth_calls == 1  # Still 1!
    assert d2["research_metadata"]["cache_hit"] is True
    assert d2["answer"] == d1["answer"]

    # 3. Mutate graph -> cache key changes automatically -> triggers fresh synthesis
    GraphStore.upsert_entity(
        Entity(id="oman", entity_type="country", canonical_name="Oman", aliases=[])
    )
    res3 = client.post("/api/query", json={"question": "What are the latest Saudi Arabia Red Sea talks?"})
    assert res3.status_code == 200
    assert synth_calls == 2


def test_failed_query_does_not_leave_orphaned_user_message(monkeypatch):
    GraphStore.upsert_entity(
        Entity(id="france", entity_type="country", canonical_name="France", aliases=[])
    )
    from server.routes import query as query_route

    def boom(*args, **kwargs):
        raise RuntimeError("Simulated synthesis crash")

    monkeypatch.setattr(query_route._query_engine.synthesizer, "synthesize", boom)

    conv_res = client.post("/api/conversations", json={"title": "Orphan Check"})
    conv_id = conv_res.json()["id"]

    res = client.post(
        "/api/query",
        json={"question": "What is happening in France?", "conversation_id": conv_id},
    )
    assert res.status_code == 500

    hist = client.get(f"/api/conversations/{conv_id}").json()
    assert len(hist["messages"]) == 0


def test_batched_entity_identification_and_chat_xss_protection():
    GraphStore.upsert_entity(
        Entity(id="united-nations", entity_type="organisation", canonical_name="United Nations", aliases=["UN"])
    )
    found = GraphRetriever.identify_entities_in_text("Tell me about the United Nations sanctions.")
    assert any(e["id"] == "united-nations" for e in found)

    chat_html = Path("chat.html").read_text(encoding="utf-8")
    assert "dompurify" in chat_html.lower()
    assert "DOMPurify.sanitize" in chat_html
    assert "sanitizeUrl" in chat_html
    assert "isSending" in chat_html
    assert "AbortController" in chat_html


def test_retriever_handles_acronyms_long_queries_and_avoids_substring_noise():
    GraphStore.upsert_entities_batch([
        Entity(id="united-states", entity_type="country", canonical_name="United States", aliases=["US", "USA"]),
        Entity(id="iran", entity_type="country", canonical_name="Iran", aliases=[]),
        Entity(id="russia", entity_type="country", canonical_name="Russia", aliases=[]),
        Entity(id="china", entity_type="country", canonical_name="China", aliases=[]),
        Entity(id="red-sea", entity_type="location", canonical_name="Red Sea", aliases=[]),
        Entity(id="jared-kushner", entity_type="person", canonical_name="Jared Kushner", aliases=[]),
        Entity(id="asean", entity_type="organisation", canonical_name="ASEAN", aliases=[]),
    ])

    us_iran = {e["id"] for e in GraphRetriever.identify_entities_in_text("What is happening between US and Iran?")}
    assert {"united-states", "iran"} <= us_iran

    ru_cn = {
        e["id"]
        for e in GraphRetriever.identify_entities_in_text(
            "What are the latest diplomatic and economic developments involving Russia and China?"
        )
    }
    assert {"russia", "china"} <= ru_cn

    red_sea = [e["id"] for e in GraphRetriever.identify_entities_in_text("Red Sea shipping crisis")]
    assert "red-sea" in red_sea
    assert "jared-kushner" not in red_sea
    assert "asean" not in red_sea


def test_query_engine_uses_fts_evidence_without_live_research(monkeypatch):
    art = Article(
        id=str(uuid.uuid4()),
        url="https://bbc.com/news/semiconductor-tariffs",
        url_hash="uh-semi",
        publisher="BBC News",
        headline="Global semiconductor tariffs reshape supply chains",
        summary="New export controls hit chipmakers.",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    GraphStore.upsert_article(art)
    GraphStore.upsert_entity(
        Entity(id="taiwan-semi", entity_type="organisation", canonical_name="TSMC", aliases=[])
    )
    GraphStore.upsert_event(
        Event(
            id="2026-semiconductor-tariffs",
            event_type="economic_action",
            summary="New semiconductor tariffs announced on advanced chip exports",
            event_time="2026-12-10",
            location="Global",
        )
    )
    GraphStore.insert_claims_batch([
        Claim(
            id=str(uuid.uuid4()),
            claim_text="Semiconductor tariffs target advanced lithography tools.",
            subject_entity_id="taiwan-semi",
            predicate="affected by",
            source_article_id=art.id,
            attribution="BBC News",
        )
    ])

    from server.routes import query as query_route

    research_called = False

    def fail_research(*args, **kwargs):
        nonlocal research_called
        research_called = True
        return {}

    monkeypatch.setattr(query_route._query_engine.researcher, "perform_research", fail_research)

    class MockTextBlock:
        type = "text"
        text = "## Briefing\nSemiconductor tariffs hit chipmakers.\n```explore_graph\n{\"entity_ids\": [\"taiwan-semi\"], \"event_ids\": [\"2026-semiconductor-tariffs\"]}\n```"

    class MockResp:
        content = [MockTextBlock()]

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            user_prompt = kwargs["messages"][-1]["content"]
            assert "Semiconductor tariffs target advanced lithography tools." in user_prompt
            return MockResp()

    monkeypatch.setattr(query_route._query_engine.synthesizer.client, "messages", MockMessages())

    res = client.post("/api/query", json={"question": "Tell me about semiconductor tariffs"})
    assert res.status_code == 200
    assert research_called is False
    assert len(res.json()["citations"]) == 1


def test_format_compact_triples_prioritizes_seed_edges_and_strips_html():
    from server.query.researcher import QueryResearcher
    from server.query.synthesizer import format_compact_triples, format_deduplicated_sources

    assert GraphRetriever.extract_topic_keywords("What is the news of today?") == []
    should, _ = QueryResearcher().should_trigger_research("What is the news of today?", [])
    assert should is False

    entities = [
        {"id": "united-states", "canonical_name": "United States", "entity_type": "country"},
        {"id": "iran", "canonical_name": "Iran", "entity_type": "country"},
    ]
    noise_links = [
        {"source": f"other-{i}", "target": f"node-{i}", "type": "RELATED_TO", "description": ""}
        for i in range(30)
    ]
    direct_link = {"source": "united-states", "target": "iran", "type": "OPPOSES", "description": "Sanctions dispute"}
    _, rel_text = format_compact_triples(
        {"nodes": entities, "links": noise_links + [direct_link]},
        entities,
        seed_entity_ids=["united-states", "iran"],
    )
    first_line = rel_text.splitlines()[0]
    assert "[United States] -[:OPPOSES]-> [Iran]" in first_line

    _, arts_text = format_deduplicated_sources(
        [{"id": "a1", "publisher": "Reuters", "headline": "Test", "url": "https://r.com/1", "summary": '<a href="https://r.com">Read</a> Full story here.'}],
        [],
    )
    assert "<a href" not in arts_text
    assert "Full story here." in arts_text
