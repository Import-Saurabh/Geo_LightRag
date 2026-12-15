"""Tests for MiniMax 5-hour quota limit pause/resume across extractor, pipeline, scheduler, and API."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from server.app import app
from server.config import settings
from server.database import GraphStore, get_db
from server.ingestion.extractor import LLMExtractor
from server.ingestion.pipeline import IngestionPipeline
from server.ingestion.rate_limit import inspect_rate_limit_error
from server.ingestion.writer import GraphWriter
from server.models import Article, utc_now_iso
from server.scheduler import run_scheduled_ingestion

client = TestClient(app)


class MockMiniMaxFiveHourError(Exception):
    status_code = 429
    body = {"error": {"code": "2049", "message": "5-hour usage limit exceeded. Please try again later."}}

    def __str__(self):
        return "Error code: 429 - MiniMax 5-hour usage limit exceeded (code 2049)"


@pytest.fixture(autouse=True)
def reset_pause_and_tables():
    GraphStore.resume_ingestion("test reset")
    yield
    GraphStore.resume_ingestion("test cleanup")
    with get_db() as conn:
        conn.execute(
            "TRUNCATE TABLE entity_event_links, claims, relationships, events, entities, articles, ingestion_jobs RESTART IDENTITY CASCADE"
        )


def test_inspect_rate_limit_detects_minimax_5h():
    err = MockMiniMaxFiveHourError()
    info = inspect_rate_limit_error(err)
    assert info.is_rate_limit is True
    assert info.is_five_hour_limit is True
    assert info.pause_seconds >= settings.minimax_rate_limit_pause_minutes * 60
    assert info.error_code == "2049"


def test_extractor_pauses_immediately_on_minimax_5h_limit(monkeypatch):
    extractor = LLMExtractor()
    call_count = 0

    class MockMessages:
        @staticmethod
        def create(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            raise MockMiniMaxFiveHourError()

    monkeypatch.setattr(extractor.client, "messages", MockMessages())
    monkeypatch.setattr(settings, "extractor_batch_size", 1)
    monkeypatch.setattr(settings, "extractor_max_concurrency", 1)

    articles = [
        Article(
            id=str(uuid.uuid4()),
            url=f"https://example.com/news-{i}",
            url_hash=f"uh-{i}",
            headline=f"Headline {i}",
            published_at=utc_now_iso(),
            ingested_at=utc_now_iso(),
        )
        for i in range(4)
    ]

    result = extractor.extract(articles)
    assert result["paused"] is True
    assert result["unprocessed_article_count"] == 4
    # Must abort remaining chunks immediately after first 5-hour limit hit
    assert call_count == 1
    # Paused articles remain pending (not failed)
    assert all(a.extraction_status == "pending" for a in articles)
    assert GraphStore.is_ingestion_paused(auto_resume=False) is True


def test_pipeline_and_scheduler_skip_while_paused_and_auto_resume(monkeypatch):
    monkeypatch.setattr(GraphWriter, "export_graph_snapshot", staticmethod(lambda: None))

    # 1. Trigger a 5-hour pause
    state = GraphStore.pause_ingestion(
        reason="MiniMax 5-hour limit reached",
        duration_seconds=18000,
        error_code="2049",
    )
    assert state["is_paused"] is True
    assert state["remaining_seconds"] > 17000

    # 2. Pipeline.run() should immediately return a paused job without calling RSSConnector
    discover_called = False

    def fail_if_called(*args, **kwargs):
        nonlocal discover_called
        discover_called = True
        return []

    pipeline = IngestionPipeline()
    monkeypatch.setattr(pipeline.sources, "discover_articles", fail_if_called)
    job = pipeline.run(trigger="manual")
    assert job.status == "paused"
    assert discover_called is False

    # 3. Scheduler should also skip while paused
    sched_called = False
    monkeypatch.setattr(IngestionPipeline, "run", lambda self, **kw: setattr(self, "_ran", True) or None)
    run_scheduled_ingestion()
    assert sched_called is False

    # 4. Simulate expired cooldown window -> auto-resumes cleanly
    past_dt = datetime.now(timezone.utc) - timedelta(seconds=10)
    with get_db() as conn:
        conn.execute(
            "UPDATE ingestion_control SET paused_until = %s WHERE id = 'default'",
            (past_dt,),
        )
    resumed_state = GraphStore.get_ingestion_pause_state(auto_resume_expired=True)
    assert resumed_state["is_paused"] is False


def test_ingestion_pause_and_resume_endpoints():
    # Pause via admin API
    res_pause = client.post(
        "/api/ingest/pause",
        json={"reason": "Quota test pause", "duration_minutes": 300},
        headers={"X-API-Key": settings.admin_api_key},
    )
    assert res_pause.status_code == 200
    assert res_pause.json()["is_paused"] is True

    # Check status endpoint
    res_status = client.get("/api/ingest/pause-status")
    assert res_status.status_code == 200
    assert res_status.json()["is_paused"] is True
    assert res_status.json()["pause_reason"] == "Quota test pause"

    # Triggering /api/ingest while paused returns paused status cleanly
    res_ingest = client.post(
        "/api/ingest",
        json={"force": False},
        headers={"X-API-Key": settings.admin_api_key},
    )
    assert res_ingest.status_code == 200
    assert res_ingest.json()["status"] == "paused"

    # Resume via admin API
    res_resume = client.post(
        "/api/ingest/resume",
        headers={"X-API-Key": settings.admin_api_key},
    )
    assert res_resume.status_code == 200
    assert res_resume.json()["is_paused"] is False
