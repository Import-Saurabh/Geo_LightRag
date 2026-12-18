"""Offline tests for AsyncRPMLimiter, env provider wiring, and /news/ingest."""

from __future__ import annotations

import asyncio
from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient

from lightrag.news.api import create_news_app
from lightrag.news.cleaner import normalize_article
from lightrag.news.llm_provider import (
    build_env_llm_and_embedding,
    enrich_reference_list_prompt,
    filter_news_ner_output,
)
from lightrag.news.models import RawFeedItem
from lightrag.news.rate_limit import AsyncRPMLimiter
from lightrag.news.sidecar import SQLiteNewsSidecarStore


pytestmark = pytest.mark.offline


async def test_async_rpm_limiter_enforces_spacing_and_window(monkeypatch):
    clock = [100.0]
    sleeps: list[float] = []

    def fake_monotonic() -> float:
        return clock[0]

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr("lightrag.news.rate_limit.time.monotonic", fake_monotonic)
    monkeypatch.setattr("lightrag.news.rate_limit.asyncio.sleep", fake_sleep)

    limiter = AsyncRPMLimiter(max_rpm=4, min_interval_seconds=0.0, window_seconds=60.0)
    for idx in range(6):
        await limiter.acquire()
        if idx < 3:
            clock[0] += 1.0

    # First 4 acquire at t=100, 101, 102, 103; 5th waits for t=100 to expire, 6th for t=101.
    assert len(sleeps) == 2
    assert sleeps[0] >= 57.0
    assert sleeps[1] >= 0.9


async def test_async_rpm_limiter_min_interval_paces_bursts(monkeypatch):
    clock = [10.0]
    sleeps: list[float] = []

    monkeypatch.setattr("lightrag.news.rate_limit.time.monotonic", lambda: clock[0])

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr("lightrag.news.rate_limit.asyncio.sleep", fake_sleep)

    limiter = AsyncRPMLimiter(max_rpm=36)
    await asyncio.gather(*(limiter.acquire() for _ in range(3)))

    assert len(sleeps) == 2
    assert all(delay >= 1.6 for delay in sleeps)


async def test_build_env_llm_and_embedding_configures_nvidia_and_rpm(monkeypatch):
    monkeypatch.setenv("LLM_BINDING_HOST", "https://integrate.api.nvidia.com/v1")
    monkeypatch.setenv("LLM_BINDING_API_KEY", "nvapi-test-key")
    monkeypatch.setenv("LLM_MODEL", "minimaxai/minimax-m3.1-flash")
    monkeypatch.setenv("OPENAI_LLM_MAX_TOKENS", "16384")
    monkeypatch.setenv("EMBEDDING_BINDING", "nvidia_openai")
    monkeypatch.setenv("EMBEDDING_BINDING_HOST", "https://integrate.api.nvidia.com/v1")
    monkeypatch.setenv("EMBEDDING_MODEL", "nvidia/nemotron-3.5-embed-1b")
    monkeypatch.setenv("EMBEDDING_DIM", "2048")
    monkeypatch.setenv("LIGHTRAG_RPM_LIMIT", "36")
    monkeypatch.setenv("LIGHTRAG_MIN_REQUEST_INTERVAL", "0")

    calls: list[tuple[str, dict]] = []

    async def fake_llm(model: str, prompt: str, **kwargs):
        calls.append(("llm", {"model": model, "prompt": prompt, **kwargs}))
        return "ok"

    async def fake_embed(texts: list[str], **kwargs):
        calls.append(("embed", {"texts": texts, **kwargs}))
        return np.zeros((len(texts), 2048), dtype=np.float32)

    monkeypatch.setattr("lightrag.llm.openai.openai_complete_if_cache", fake_llm)
    monkeypatch.setattr("lightrag.llm.nvidia_openai.nvidia_openai_embed.func", fake_embed)

    llm_func, embed_func, limiter = build_env_llm_and_embedding()
    assert limiter.max_rpm == 36
    assert embed_func.embedding_dim == 2048
    assert embed_func.supports_asymmetric is True

    res = await llm_func("hello", max_tokens=128)
    assert res == "ok"
    # MiniMax reasoning floor bumps small max_tokens so content is not truncated.
    assert calls[0][1]["max_tokens"] == 16384
    assert calls[0][1]["model"] == "minimaxai/minimax-m3.1-flash"

    vecs = await embed_func(["news text"], context="query")
    assert vecs.shape == (1, 2048)
    assert calls[1][1]["context"] == "query"


async def test_distinct_embed_key_uses_independent_rpm_limiter(monkeypatch):
    monkeypatch.setenv("LLM_BINDING_HOST", "https://integrate.api.nvidia.com/v1")
    monkeypatch.setenv("LLM_BINDING_API_KEY", "nvapi-llm-key")
    monkeypatch.setenv("EMBEDDING_BINDING", "nvidia_openai")
    monkeypatch.setenv("EMBEDDING_BINDING_API_KEY", "nvapi-embed-key")
    monkeypatch.setenv("LIGHTRAG_LLM_RPM_LIMIT", "1")
    monkeypatch.setenv("LIGHTRAG_EMBED_RPM_LIMIT", "1")
    monkeypatch.setenv("LIGHTRAG_MIN_REQUEST_INTERVAL", "0")

    async def fake_llm(model: str, prompt: str, **kwargs):
        return "ok"

    async def fake_embed(texts: list[str], **kwargs):
        return np.zeros((len(texts), 2048), dtype=np.float32)

    monkeypatch.setattr("lightrag.llm.openai.openai_complete_if_cache", fake_llm)
    monkeypatch.setattr("lightrag.llm.nvidia_openai.nvidia_openai_embed.func", fake_embed)

    sleeps: list[float] = []
    monkeypatch.setattr("lightrag.news.rate_limit.time.monotonic", lambda: 100.0)

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("lightrag.news.rate_limit.asyncio.sleep", fake_sleep)

    llm_func, embed_func, _ = build_env_llm_and_embedding()
    await llm_func("hello")
    await embed_func(["world"], context="passage")
    # Independent limiters mean the 1st embed call does not wait on the LLM limiter.
    assert sleeps == []


def test_filter_news_ner_output_removes_date_unknown_and_dangling_relations():
    raw_json = """```json
    {
      "entities": [
        {"name": "Reuters", "type": "Organization", "description": "Wire agency"},
        {"name": "2026-12-16", "type": "Date", "description": "Publish date"},
        {"name": "Mystery Corp", "type": "UNKNOWN", "description": "Unknown entity"}
      ],
      "relationships": [
        {"source": "Reuters", "target": "2026-12-16", "keywords": "date", "description": "Published on date"},
        {"source": "Reuters", "target": "Unlisted Endpoint", "keywords": "mentions", "description": "Would create UNKNOWN node"}
      ]
    }
    ```"""
    cleaned = filter_news_ner_output(raw_json, is_json=True)
    assert '"Reuters"' in cleaned
    assert '"2026-12-16"' not in cleaned
    assert '"Mystery Corp"' not in cleaned
    assert '"Unlisted Endpoint"' not in cleaned

    raw_text = "\n".join(
        [
            "entity<|#|>Geneva<|#|>Location<|#|>Swiss city",
            "entity<|#|>Thursday<|#|>Date<|#|>Day of week",
            "relation<|#|>Geneva<|#|>Thursday<|#|>time<|#|>Event on Thursday",
            "relation<|#|>Geneva<|#|>Missing Org<|#|>host<|#|>Would create UNKNOWN node",
            "<|COMPLETE|>",
        ]
    )
    cleaned_text = filter_news_ner_output(raw_text, is_json=False)
    assert "Geneva<|#|>Location" in cleaned_text
    assert "Thursday" not in cleaned_text
    assert "Missing Org" not in cleaned_text
    assert "<|COMPLETE|>" in cleaned_text


async def test_resolve_links_endpoint_and_prompt_enrichment(tmp_path: Path):
    db_path = tmp_path / "links.db"
    store = SQLiteNewsSidecarStore(db_path)
    await store.initialize()
    try:
        art = normalize_article(
            RawFeedItem(
                url="https://www.reuters.com/world/summit-link-test",
                title="Summit Reaches Clean Grid Deal",
                body_text="Ministers signed a grid accord in Geneva.",
                published_at="2026-12-16T14:30:00Z",
                source_name="Reuters",
            )
        )
        await store.upsert_article(art, status="indexed")

        prompt = (
            "---Reference Document List---\n"
            f"[1] {art.doc_id}\n"
            "### References\n- [1] Document Title One"
        )
        enriched = enrich_reference_list_prompt(prompt, f"sqlite:///{db_path}")
        assert "https://www.reuters.com/world/summit-link-test" in enriched
        assert "Summit Reaches Clean Grid Deal" in enriched

        app = create_news_app(rag=object(), sidecar=store)
        with TestClient(app) as client:
            resp = client.get("/news/resolve_links", params={"ids": art.doc_id})
            assert resp.status_code == 200
            data = resp.json()
            assert data[art.doc_id]["url"] == "https://www.reuters.com/world/summit-link-test"
            assert data[art.doc_id]["source_name"] == "Reuters"
    finally:
        await store.close()


async def test_news_ingest_endpoint_queues_batch_for_rag(tmp_path: Path):
    store = SQLiteNewsSidecarStore(tmp_path / "ingest.db")
    await store.initialize()

    inserted: list[tuple[list[str], list[str], list[str]]] = []

    class _FakeRag:
        async def ainsert(self, texts, ids=None, file_paths=None):
            inserted.append((list(texts), list(ids or []), list(file_paths or [])))

    app = create_news_app(rag=_FakeRag(), sidecar=store)
    try:
        with TestClient(app) as client:
            resp = client.post(
                "/news/ingest",
                json={
                    "texts": ["Source: Reuters | Published: 2026-12-16T14:30:00Z | URL: https://reuters.com/a\nHeadline: Test\n\nBody text."],
                    "doc_ids": ["news-123"],
                    "file_paths": ["news-123"],
                },
            )
            assert resp.status_code == 202
            assert resp.json() == {"status": "queued", "queued": 1}

            health = client.get("/health")
            assert health.status_code == 200
            assert health.json()["status"] == "healthy"
            assert health.json()["rag_ready"] is True
    finally:
        await store.close()

    assert len(inserted) == 1
    assert inserted[0][1] == ["news-123"]
