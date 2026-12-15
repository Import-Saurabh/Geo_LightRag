"""Tests for UnifiedLLMClient (NVIDIA NIM OpenAI-compatible), RateLimiter (40 RPM), and graceful retries."""
import json
import threading
import time
import uuid

import httpx
import pytest

from server.config import settings
from server.database import GraphStore, get_db
from server.ingestion.extractor import LLMExtractor
from server.ingestion.rate_limit import inspect_rate_limit_error
from server.llm import RateLimiter, UnifiedLLMClient, _build_openai_messages, _resolve_chat_completions_url
from server.models import Article, utc_now_iso


@pytest.fixture(autouse=True)
def cleanup_pause_state():
    GraphStore.resume_ingestion("test reset")
    yield
    GraphStore.resume_ingestion("test cleanup")
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE entity_event_links, claims, relationships, events, entities, articles, ingestion_jobs RESTART IDENTITY CASCADE"
        )


def test_resolve_url_and_strip_cache_control():
    assert _resolve_chat_completions_url("https://integrate.api.nvidia.com/v1") == "https://integrate.api.nvidia.com/v1/chat/completions"
    assert _resolve_chat_completions_url("https://integrate.api.nvidia.com/v1/chat/completions") == "https://integrate.api.nvidia.com/v1/chat/completions"

    msgs = _build_openai_messages(
        system=[{"type": "text", "text": "You are an analyst.", "cache_control": {"type": "ephemeral"}}],
        messages=[{"role": "user", "content": [{"type": "text", "text": "Analyze this"}]}],
    )
    assert msgs == [
        {"role": "system", "content": "You are an analyst."},
        {"role": "user", "content": "Analyze this"},
    ]


def test_nvidia_nim_streaming_sse_and_non_streaming_parsing(monkeypatch):
    monkeypatch.setattr(settings, "llm_seed", 0)
    monkeypatch.setattr(settings, "llm_top_p", 0.95)

    captured_requests: list[dict] = []

    sse_lines = [
        'data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}',
        'data: {"choices":[{"index":0,"delta":{"reasoning_content":"Thinking internally..."}}]}',
        'data: {"choices":[{"index":0,"delta":{"content":"{\\"ok\\":"}}]}',
        'data: {"choices":[{"index":0,"delta":{"content":" true}"}}]}',
        "data: [DONE]",
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_requests.append({
            "url": str(request.url),
            "auth": request.headers.get("Authorization"),
            "accept": request.headers.get("Accept"),
            "body": body,
        })
        if body.get("stream"):
            sse_payload = "\n".join(sse_lines) + "\n"
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_payload.encode("utf-8"),
            )
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": '{"ok": false}',
                            "reasoning_content": "Internal thoughts",
                        },
                    }
                ]
            },
        )

    limiter = RateLimiter(rpm_limit=40, min_interval_seconds=0.0)
    client = UnifiedLLMClient(
        provider="openai",
        base_url="https://integrate.api.nvidia.com/v1",
        api_key="nvapi-test-key",
        rate_limiter=limiter,
    )
    client._http_client = httpx.Client(transport=httpx.MockTransport(handler))

    # Streaming call
    resp_stream = client.messages.create(
        model="minimaxai/minimax-m3.1-flash",
        max_tokens=16384,
        temperature=0.3,
        stream=True,
        system=[{"type": "text", "text": "Return JSON", "cache_control": {"type": "ephemeral"}}],
        messages=[{"role": "user", "content": "Check"}],
    )
    assert resp_stream.content[0].text == '{"ok": true}'
    req0 = captured_requests[0]
    assert req0["url"] == "https://integrate.api.nvidia.com/v1/chat/completions"
    assert req0["auth"] == "Bearer nvapi-test-key"
    assert req0["accept"] == "text/event-stream"
    assert req0["body"]["model"] == "minimaxai/minimax-m3.1-flash"
    assert req0["body"]["max_tokens"] == 16384
    assert req0["body"]["seed"] == 0
    assert req0["body"]["top_p"] == 0.95
    assert "cache_control" not in json.dumps(req0["body"])

    # Non-streaming call
    resp_sync = client.messages.create(
        model="minimaxai/minimax-m3.1-flash",
        max_tokens=4096,
        stream=False,
        system="Return JSON",
        messages=[{"role": "user", "content": "Check"}],
    )
    assert resp_sync.content[0].text == '{"ok": false}'
    assert captured_requests[1]["accept"] == "application/json"


def test_rate_limiter_enforces_spacing_rpm_and_priority():
    limiter = RateLimiter(rpm_limit=3, min_interval_seconds=0.08)
    t0 = time.monotonic()
    assert limiter.acquire(priority=1) is True
    assert limiter.acquire(priority=1) is True
    assert limiter.acquire(priority=1) is True
    elapsed_3 = time.monotonic() - t0
    assert elapsed_3 >= 0.14  # 2 intervals of >= 0.08s
    assert limiter.status()["requests_last_60s"] == 3

    # Verify abort_event cancels a blocked acquire immediately
    abort = threading.Event()
    abort.set()
    assert limiter.acquire(priority=1, abort_event=abort) is False

    # Verify notify_rate_limited pushes back next acquire
    limiter2 = RateLimiter(rpm_limit=40, min_interval_seconds=0.0)
    limiter2.notify_rate_limited(0.15)
    assert limiter2.status()["cooldown_remaining_seconds"] > 0.0
    t1 = time.monotonic()
    assert limiter2.acquire(priority=0) is True
    assert (time.monotonic() - t1) >= 0.12


def test_transient_429_retries_gracefully_and_succeeds(monkeypatch):
    monkeypatch.setattr(settings, "llm_max_retries", 2)
    monkeypatch.setattr(settings, "llm_retry_base_delay", 0.05)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(
                429,
                headers={"Retry-After": "0"},
                json={"error": {"message": "Too many requests (40 RPM limit)"}},
            )
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": '{"entities": [], "events": [], "relationships": [], "claims": []}'}}]},
        )

    limiter = RateLimiter(rpm_limit=40, min_interval_seconds=0.0)
    client = UnifiedLLMClient(
        provider="openai",
        base_url="https://integrate.api.nvidia.com/v1",
        api_key="nvapi-test-key",
        rate_limiter=limiter,
    )
    client._http_client = httpx.Client(transport=httpx.MockTransport(handler))

    resp = client.messages.create(
        model="minimaxai/minimax-m3.1-flash",
        max_tokens=1024,
        stream=False,
        system="sys",
        messages=[{"role": "user", "content": "hi"}],
    )
    assert attempts == 3
    assert "entities" in resp.content[0].text


def test_extractor_pauses_cleanly_after_429_retries_exhausted(monkeypatch):
    monkeypatch.setattr(settings, "llm_max_retries", 1)
    monkeypatch.setattr(settings, "llm_retry_base_delay", 0.05)
    monkeypatch.setattr(settings, "llm_transient_pause_minutes", 2)
    monkeypatch.setattr(settings, "llm_stream", False)
    monkeypatch.setattr(settings, "extractor_batch_size", 1)
    monkeypatch.setattr(settings, "extractor_max_concurrency", 1)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            429,
            json={"error": {"message": "Rate limit exceeded: 40 rpm"}},
        )

    extractor = LLMExtractor()
    extractor.client = UnifiedLLMClient(
        provider="openai",
        base_url="https://integrate.api.nvidia.com/v1",
        api_key="nvapi-test-key",
        rate_limiter=RateLimiter(rpm_limit=40, min_interval_seconds=0.0),
    )
    extractor.client._http_client = httpx.Client(transport=httpx.MockTransport(handler))

    art = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/a1",
        url_hash="uh-1",
        headline="Test headline",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    res = extractor.extract([art])
    # UnifiedLLMClient retries once (2 total attempts); extractor does NOT double-retry
    assert attempts == 2
    assert res["paused"] is True
    assert art.extraction_status == "pending"
    assert GraphStore.is_ingestion_paused(auto_resume=False) is True

    # Verify transient RPM rate limit uses short transient pause (2 min), not 5-hour pause
    info = inspect_rate_limit_error(
        Exception("HTTP 429: Rate limit exceeded: 40 rpm")
    )
    assert info.is_rate_limit is True
    assert info.is_five_hour_limit is False
    assert info.pause_seconds == 120


def test_auth_401_does_not_retry_and_fails_immediately(monkeypatch):
    monkeypatch.setattr(settings, "llm_max_retries", 3)
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(401, json={"error": {"message": "Invalid API key"}})

    client = UnifiedLLMClient(
        provider="openai",
        base_url="https://integrate.api.nvidia.com/v1",
        api_key="nvapi-bad-key",
        rate_limiter=RateLimiter(rpm_limit=40, min_interval_seconds=0.0),
    )
    client._http_client = httpx.Client(transport=httpx.MockTransport(handler))

    with pytest.raises(Exception) as exc_info:
        client.messages.create(
            model="minimaxai/minimax-m3.1-flash",
            max_tokens=256,
            stream=False,
            system="sys",
            messages=[{"role": "user", "content": "hi"}],
        )
    assert getattr(exc_info.value, "status_code", None) == 401
    assert attempts == 1


def test_extractor_and_synthesizer_share_global_rate_limiter():
    from server.query.synthesizer import AnswerSynthesizer

    ext = LLMExtractor()
    syn = AnswerSynthesizer()
    assert ext.client.rate_limiter is syn.client.rate_limiter


def test_streaming_pipeline_persists_per_article_and_throttles_graph_snapshot(monkeypatch):
    from server.ingestion import sources as sources_mod
    from server.ingestion.pipeline import IngestionPipeline
    from server.ingestion.writer import GraphWriter
    from server.llm import LLMResponse, TextBlock

    monkeypatch.setattr(settings, "extractor_batch_size", 1)
    monkeypatch.setattr(settings, "extractor_max_concurrency", 2)
    monkeypatch.setattr(settings, "max_process_per_run", 3)
    monkeypatch.setattr(settings, "graph_snapshot_interval_seconds", 60)
    monkeypatch.setattr(settings, "extraction_prompt_caching", False)

    snapshot_exports: list[int] = []
    # Reset snapshot state cleanly
    import server.ingestion.writer as writer_mod
    writer_mod._last_snapshot_monotonic = 0.0
    writer_mod._snapshot_dirty = False

    def fake_export():
        snapshot_exports.append(len(GraphStore.get_all_graph_data(limit_nodes=50)["nodes"]))
        writer_mod._snapshot_dirty = False

    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(fake_export))

    topics = [
        ("Tokyo semiconductor export pact signed", "Japanese and European trade officials signed a microchip supply chain pact in Tokyo."),
        ("Nairobi climate finance summit opens", "African Union delegates met in Nairobi to negotiate sovereign green debt relief packages."),
        ("Oslo offshore wind auction expands", "Norwegian energy regulators approved new North Sea wind turbine zones near Oslo."),
    ]
    arts = [
        Article(
            id=str(uuid.uuid4()),
            url=f"https://bbc.com/world/stream-{i}",
            url_hash=f"stream-uh-{i}",
            publisher="BBC News",
            headline=topics[i][0],
            summary=topics[i][1],
            content_excerpt=topics[i][1],
            content_hash=f"stream-ch-{i}",
            feed_source="https://bbc.com/rss",
            published_at=utc_now_iso(),
            ingested_at=utc_now_iso(),
        )
        for i in range(3)
    ]

    p = IngestionPipeline()
    monkeypatch.setattr(p.sources, "discover_articles", lambda max_per_feed=None: list(arts))
    monkeypatch.setattr(sources_mod, "scrape_articles_parallel", lambda a, **kw: a)

    persisted_snapshots_at_call: list[int] = []

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            # Verify reasoning_effort is forwarded from settings
            assert kwargs.get("reasoning_effort") == settings.extraction_reasoning_effort
            # Check how many articles have ALREADY been persisted to DB before this call finishes
            persisted_snapshots_at_call.append(len(snapshot_exports))
            idx = len(persisted_snapshots_at_call)
            return LLMResponse(
                content=[
                    TextBlock(
                        text=json.dumps({
                            "entities": [{"id": f"actor-{idx}", "label": f"Actor {idx}", "type": "organisation"}],
                            "events": [],
                            "relationships": [],
                            "claims": [{"claim_text": f"Claim {idx}", "article_index": 1}],
                        })
                    )
                ]
            )

    monkeypatch.setattr(p.extractor.client, "messages", MockMessages())
    # Run sequentially here so persistence order is deterministic
    monkeypatch.setattr(settings, "extractor_max_concurrency", 1)

    job = p.run(trigger="manual")
    assert job.status == "completed"
    assert job.articles_processed == 3
    # First article triggered immediate export (1 node), next 2 throttled within 60s, final flush exported all 3
    assert snapshot_exports == [1, 3]
    assert GraphStore.get_entity("actor-1") is not None
    assert GraphStore.get_entity("actor-3") is not None


def test_failed_articles_prioritize_pending_and_stop_after_three_attempts():
    pending_art = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/pending-1",
        url_hash="pu-1",
        headline="Pending story",
        feed_source="https://bbc.com/rss",
        extraction_status="pending",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    retryable_failed = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/failed-retry",
        url_hash="fr-1",
        headline="Retryable failed story",
        feed_source="https://bbc.com/rss",
        extraction_status="failed",
        metadata={"extraction_attempts": 2},
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    exhausted_failed = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/failed-exhausted",
        url_hash="fe-1",
        headline="Exhausted failed story",
        feed_source="https://bbc.com/rss",
        extraction_status="failed",
        metadata={"extraction_attempts": 3},
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    GraphStore.upsert_articles_batch([pending_art, retryable_failed, exhausted_failed])

    selected = GraphStore.get_pending_articles_fair(limit=10)
    selected_urls = [a.url for a in selected]
    assert selected_urls == ["https://example.com/pending-1", "https://example.com/failed-retry"]
    assert "https://example.com/failed-exhausted" in GraphStore.get_extracted_urls(
        [pending_art.url, retryable_failed.url, exhausted_failed.url]
    )


def test_writer_does_not_sync_kuzu_when_postgres_transaction_rolls_back(monkeypatch, tmp_path):
    from server.ingestion.writer import GraphWriter
    from server.kuzu_store import KuzuGraphEngine

    KuzuGraphEngine.reset(tmp_path / "kuzu_rollback_test")
    monkeypatch.setattr(settings, "use_kuzu", True)
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))

    def boom_claims(*args, **kwargs):
        raise RuntimeError("Simulated DB failure before commit")

    monkeypatch.setattr(GraphStore, "insert_claims_batch", staticmethod(boom_claims))

    art = Article(
        id=str(uuid.uuid4()),
        url="https://example.com/rollback-test",
        url_hash="rb-1",
        headline="Rollback Test",
        extraction_status="extracted",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    with pytest.raises(RuntimeError, match="Simulated DB failure"):
        GraphWriter.persist_extraction(
            [art],
            {
                "entities": [{"id": "phantom-node", "label": "Phantom Node", "type": "concept"}],
                "events": [],
                "relationships": [],
                "claims": [],
            },
        )

    assert GraphStore.get_entity("phantom-node") is None
    kuzu_sub = KuzuGraphEngine.get_subgraph(["phantom-node"], max_hops=1)
    assert kuzu_sub["nodes"] == []
    KuzuGraphEngine.reset()


def test_gnews_redirect_cache_and_non_html_scrape_guard(monkeypatch):
    from server.ingestion import sources as sources_mod

    with sources_mod._gnews_cache_lock:
        sources_mod._gnews_url_cache.clear()

    http_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        if "news.google.com" in str(request.url):
            return httpx.Response(
                200,
                text='<a href="https://reuters.com/world/story-1">Read</a>',
            )
        return httpx.Response(
            200,
            headers={"Content-Type": "application/pdf"},
            content=b"%PDF-1.4 binary payload",
        )

    mock_client = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(sources_mod, "_get_http_client", lambda: mock_client)

    g_url = "https://news.google.com/rss/articles/test-token-123"
    assert sources_mod._resolve_gnews_url(g_url) == "https://reuters.com/world/story-1"
    # Second resolution must hit in-memory cache with zero additional HTTP calls
    assert sources_mod._resolve_gnews_url(g_url) == "https://reuters.com/world/story-1"
    assert http_calls == 1

    # Non-HTML content type (PDF) must return fallback summary cleanly
    body = sources_mod.scrape_article_body("https://reuters.com/doc.pdf", fallback_summary="PDF fallback")
    assert body == "PDF fallback"
    assert http_calls == 2

