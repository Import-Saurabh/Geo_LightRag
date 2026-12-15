"""Integration tests for FastAPI endpoints."""
import pytest
from fastapi.testclient import TestClient

from server.app import app
from server.config import settings

client = TestClient(app)


def test_health_endpoint():
    res = client.get("/api/health")
    assert res.status_code == 200
    data = res.json()
    assert data["status"] == "healthy"
    assert data["database"] == "healthy"
    assert "version" in data
    assert "entity_count" in data


def test_graph_endpoint():
    res = client.get("/api/graph")
    assert res.status_code == 200
    data = res.json()
    assert "nodes" in data
    assert "links" in data
    assert "entity_count" in data
    assert isinstance(data["nodes"], list)


def test_subgraph_endpoint():
    res = client.get("/api/graph/subgraph?nodes=russia,ukraine&hops=1")
    assert res.status_code == 200
    data = res.json()
    assert "nodes" in data
    assert "links" in data


def test_conversations_flow():
    # 1. Create conversation
    create_res = client.post("/api/conversations", json={"title": "Test Chat Flow"})
    assert create_res.status_code == 200
    conv = create_res.json()
    conv_id = conv["id"]
    assert conv["title"] == "Test Chat Flow"

    # 2. Get conversation
    get_res = client.get(f"/api/conversations/{conv_id}")
    assert get_res.status_code == 200
    assert get_res.json()["id"] == conv_id

    # 3. List conversations
    list_res = client.get("/api/conversations")
    assert list_res.status_code == 200
    assert any(c["id"] == conv_id for c in list_res.json())


def test_ingest_auth_protection():
    # Attempt without API key -> 403 Forbidden
    unauth_res = client.post("/api/ingest", json={"force": False})
    assert unauth_res.status_code == 403

    # Attempt with wrong API key -> 403 Forbidden
    wrong_res = client.post(
        "/api/ingest",
        json={"force": False},
        headers={"X-API-Key": "wrong-secret-key"},
    )
    assert wrong_res.status_code == 403

    # Query-string ?api_key= must NOT authenticate (prevents secret leakage in logs)
    query_res = client.post(
        f"/api/ingest?api_key={settings.admin_api_key}",
        json={"force": False},
    )
    assert query_res.status_code == 403


def test_ingest_rejects_concurrent_run_with_409():
    from server.database import GraphStore

    with GraphStore.ingestion_lock() as acquired:
        assert acquired is True
        res = client.post(
            "/api/ingest",
            json={"force": False},
            headers={"Authorization": f"Bearer {settings.admin_api_key}"},
        )
        assert res.status_code == 409
        assert "already in progress" in res.json()["detail"].lower()


def test_static_page_serves():
    # Root 3D graph page
    root_res = client.get("/")
    assert root_res.status_code == 200
    assert "text/html" in root_res.headers.get("content-type", "")

    # Graph chat page
    chat_res = client.get("/chat")
    assert chat_res.status_code == 200
    assert "text/html" in chat_res.headers.get("content-type", "")

    # graph.json
    graph_res = client.get("/graph.json")
    assert graph_res.status_code == 200


def test_entities_search_endpoint_not_shadowed():
    """Bug #5 regression test: /api/entities/search must return 200, not 404 from {entity_id}."""
    res = client.get("/api/entities/search?q=united")
    assert res.status_code == 200
    data = res.json()
    assert isinstance(data, list)


def test_query_error_returns_500(monkeypatch):
    """Bug #6 regression test: /api/query must return HTTP 500 on synthesis error, not 200 with error as answer."""
    from server.query.researcher import QueryResearcher
    from server.query.synthesizer import AnswerSynthesizer

    monkeypatch.setattr(
        QueryResearcher,
        "should_trigger_research",
        lambda self, question, matched_entities, force=False: (False, "mocked for unit test"),
    )

    def mock_synthesize(*args, **kwargs):
        raise RuntimeError("Simulated LLM synthesis failure")

    monkeypatch.setattr(AnswerSynthesizer, "synthesize", mock_synthesize)

    res = client.post("/api/query", json={"question": "What is the latest situation?"})
    assert res.status_code == 500
    assert "Query failed" in res.json()["detail"]
