"""Background ingestion scheduler using APScheduler."""
from __future__ import annotations

import os
import sys
import threading
from typing import Optional

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger

from server.config import settings
from server.database import GraphStore
from server.ingestion.pipeline import IngestionPipeline

_scheduler: Optional[BackgroundScheduler] = None


def run_scheduled_ingestion():
    """Worker task executed periodically by the background scheduler."""
    try:
        pause_state = GraphStore.get_ingestion_pause_state(auto_resume_expired=True)
        if pause_state["is_paused"]:
            print(
                f"[Scheduler] Ingestion is paused until {pause_state.get('paused_until')} "
                f"({pause_state.get('pause_reason')}); skipping scheduled run."
            )
            return

        print("[Scheduler] Triggering scheduled news ingestion...")
        pipeline = IngestionPipeline()
        job = pipeline.run(trigger="scheduler", force=False)
        if job and job.status == "already_running":
            print("[Scheduler] Ingestion job already in progress, skipping overlapping run.")
    except Exception as e:
        print(f"[Scheduler] Error during scheduled ingestion: {e}", file=sys.stderr)


def start_scheduler() -> Optional[BackgroundScheduler]:
    """Start the background scheduler if enabled."""
    global _scheduler
    if not settings.scheduler_enabled:
        print("[Scheduler] Background scheduler is disabled in configuration.")
        return None

    if _scheduler is not None and _scheduler.running:
        return _scheduler

    from datetime import datetime, timezone

    scheduler = BackgroundScheduler(daemon=True)

    if settings.ingestion_schedule_hours and settings.ingestion_schedule_hours > 0 and not os.environ.get("INGESTION_SCHEDULE_MINUTES"):
        hours = max(1, settings.ingestion_schedule_hours)
        trigger = IntervalTrigger(hours=hours)
        schedule_desc = f"every {hours} hour(s)"
    else:
        minutes = max(1, settings.ingestion_schedule_minutes or 5)
        trigger = IntervalTrigger(minutes=minutes)
        schedule_desc = f"every {minutes} minute(s)"

    start_time = datetime.now(timezone.utc)
    scheduler.add_job(
        run_scheduled_ingestion,
        trigger=trigger,
        next_run_time=start_time,
        id="news_ingestion_scheduled",
        name="Scheduled News Ingestion",
        replace_existing=True,
    )
    scheduler.start()
    _scheduler = scheduler
    print(f"[Scheduler] Background scheduler started ({schedule_desc}, initial ingestion triggered at {start_time.isoformat()}).")
    return _scheduler


def shutdown_scheduler():
    """Gracefully stop the background scheduler."""
    global _scheduler
    if _scheduler and _scheduler.running:
        _scheduler.shutdown(wait=False)
        print("[Scheduler] Background scheduler stopped.")
        _scheduler = None
