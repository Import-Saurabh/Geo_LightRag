"""Ingestion management and status endpoints."""
from __future__ import annotations

import hmac
import threading
import uuid
from typing import Optional
from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel

from server.config import settings
from server.database import GraphStore
from server.ingestion.pipeline import IngestionPipeline
from server.llm import get_shared_rate_limiter
from server.models import IngestRequest, IngestResponse

router = APIRouter(prefix="/api/ingest", tags=["ingestion"])


class PauseIngestionRequest(BaseModel):
    reason: str = "Manually paused by administrator"
    duration_minutes: int = 300


def _verify_admin_key(
    x_api_key: Optional[str],
    authorization: Optional[str] = None,
) -> None:
    key = x_api_key or ""
    if not key and authorization and authorization.lower().startswith("bearer "):
        key = authorization[7:].strip()
    if not key or not hmac.compare_digest(key, settings.admin_api_key):
        raise HTTPException(
            status_code=403,
            detail="Forbidden: Invalid or missing administrative API key.",
        )


@router.post("", response_model=IngestResponse)
def trigger_ingestion(
    req: IngestRequest,
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
):
    """Trigger manual news ingestion (requires admin API key via header)."""
    _verify_admin_key(x_api_key, authorization)

    if req.background:
        job_id = str(uuid.uuid4())
        threading.Thread(
            target=lambda: IngestionPipeline().run(
                trigger="api_manual_async",
                max_per_feed=req.max_articles_per_feed,
                force=req.force,
            ),
            daemon=True,
        ).start()
        return IngestResponse(
            job_id=job_id,
            status="accepted",
            message="Background ingestion run queued.",
            stats={},
        )

    pipeline = IngestionPipeline()
    try:
        job = pipeline.run(
            trigger="api_manual",
            max_per_feed=req.max_articles_per_feed,
            force=req.force,
        )
        if job.status == "already_running":
            raise HTTPException(
                status_code=409,
                detail="Conflict: An ingestion job is already in progress.",
            )
        msg = (
            job.error_details or "Ingestion is paused due to LLM API rate limit."
            if job.status == "paused"
            else "Ingestion run completed."
        )
        return IngestResponse(
            job_id=job.id,
            status=job.status,
            message=msg,
            stats={
                "discovered": job.articles_discovered,
                "processed": job.articles_processed,
                "skipped": job.articles_skipped,
                "failed": job.articles_failed,
                "entities_created": job.entities_created,
                "events_created": job.events_created,
                "relationships_created": job.relationships_created,
                "paused_until": job.metadata.get("paused_until") if job.metadata else None,
            },
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Ingestion failed: {str(e)}")


@router.get("/status")
def get_ingestion_history(limit: int = 20):
    """Retrieve history of background and manual ingestion jobs."""
    return GraphStore.list_jobs(limit=limit)


@router.get("/pause-status")
def get_ingestion_pause_status():
    """Retrieve current LLM rate-limit / manual ingestion pause state and RPM budget status."""
    state = GraphStore.get_ingestion_pause_state(auto_resume_expired=True)
    state["rate_limiter"] = get_shared_rate_limiter().status()
    return state


@router.post("/pause")
def pause_ingestion(
    req: PauseIngestionRequest = PauseIngestionRequest(),
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
):
    """Manually pause scheduled and triggered ingestion."""
    _verify_admin_key(x_api_key, authorization)
    return GraphStore.pause_ingestion(
        reason=req.reason,
        duration_seconds=max(60, req.duration_minutes * 60),
    )


@router.post("/resume")
def resume_ingestion(
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
    authorization: Optional[str] = Header(None, alias="Authorization"),
):
    """Resume ingestion after a MiniMax 5-hour quota pause or manual pause."""
    _verify_admin_key(x_api_key, authorization)
    return GraphStore.resume_ingestion(reason="Manually resumed via /api/ingest/resume")
