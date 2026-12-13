"""Main ingestion pipeline orchestrator with pending-queue carryover and syndication deduplication."""
from __future__ import annotations

import inspect
import logging
import uuid
from typing import Any, Optional

from rapidfuzz import fuzz

from server.config import settings
from server.database import GraphStore
from server.ingestion.extractor import LLMExtractor
from server.ingestion.sources import RSSConnector
from server.ingestion.writer import GraphWriter
from server.models import Article, IngestionJob, utc_now_iso

logger = logging.getLogger(__name__)


def _filter_and_deduplicate_for_extraction(
    articles: list[Article],
    force: bool = False,
) -> tuple[list[Article], list[Article]]:
    """Separate unique substantive articles from syndicated duplicates and empty stubs.

    Returns (to_extract, pre_skipped).
    """
    if not articles:
        return [], []
    if force:
        return list(articles), []

    hashes = [a.content_hash for a in articles if a.content_hash]
    existing_hashes = GraphStore.get_existing_content_hashes(hashes)
    recent_articles = GraphStore.get_recent_extracted_summaries(hours=48, limit=200)

    seen_batch_hashes: dict[str, str] = {}
    to_extract: list[Article] = []
    pre_skipped: list[Article] = []

    for art in articles:
        body = (art.content_excerpt or art.summary or "").strip()
        headline = (art.headline or "").strip()

        # 1. Skip empty/paywall stubs with minimal informational content
        if len(body) < 80 and len(headline) < 25:
            art.extraction_status = "skipped_low_content"
            pre_skipped.append(art)
            continue

        # 2. Exact content_hash deduplication against DB and current batch
        ch = art.content_hash
        if ch and (ch in existing_hashes or ch in seen_batch_hashes):
            art.extraction_status = "dedup_skipped"
            art.metadata["dedup_of"] = existing_hashes.get(ch) or seen_batch_hashes.get(ch)
            pre_skipped.append(art)
            continue

        # 3. Near-duplicate syndicated wire detection (headline >= 95% and lead >= 88%)
        matched_id: Optional[str] = None
        if headline:
            hl_lower = headline.lower()
            lead_lower = body[:400].lower()
            for rec in recent_articles:
                rec_hl = (rec.get("headline") or "").strip().lower()
                if not rec_hl:
                    continue
                if fuzz.token_sort_ratio(hl_lower, rec_hl) >= 95:
                    rec_body = (rec.get("content_excerpt") or "")[:400].lower()
                    if not lead_lower or not rec_body or fuzz.token_sort_ratio(lead_lower, rec_body) >= 88:
                        matched_id = rec["id"]
                        break

        if matched_id:
            art.extraction_status = "dedup_skipped"
            art.metadata["dedup_of"] = matched_id
            pre_skipped.append(art)
            continue

        if ch:
            seen_batch_hashes[ch] = art.id
        recent_articles.append({"id": art.id, "headline": headline, "content_excerpt": body})
        to_extract.append(art)

    return to_extract, pre_skipped


class IngestionPipeline:
    """Orchestrates news discovery, pending queue fairness, deduplication, LLM extraction, and storage."""

    def __init__(self):
        self.sources = RSSConnector()
        self.extractor = LLMExtractor()
        self.writer = GraphWriter()

    def run(
        self,
        trigger: str = "scheduler",
        max_per_feed: Optional[int] = None,
        force: bool = False,
    ) -> IngestionJob:
        with GraphStore.ingestion_lock() as acquired:
            if not acquired:
                now_iso = utc_now_iso()
                return IngestionJob(
                    id=str(uuid.uuid4()),
                    job_type="scheduled" if "scheduler" in trigger else "manual",
                    status="already_running",
                    started_at=now_iso,
                    completed_at=now_iso,
                    trigger=trigger,
                    error_details="Another ingestion job is already in progress.",
                )
            return self._run_locked(trigger=trigger, max_per_feed=max_per_feed, force=force)

    def _run_locked(
        self,
        trigger: str = "scheduler",
        max_per_feed: Optional[int] = None,
        force: bool = False,
    ) -> IngestionJob:
        # Check whether ingestion is currently paused due to LLM API rate limit
        pause_state = GraphStore.get_ingestion_pause_state(auto_resume_expired=True)
        if pause_state["is_paused"]:
            now_iso = utc_now_iso()
            paused_job = IngestionJob(
                id=str(uuid.uuid4()),
                job_type="scheduled" if "scheduler" in trigger else "manual",
                status="paused",
                started_at=now_iso,
                completed_at=now_iso,
                trigger=trigger,
                error_details=pause_state.get("pause_reason") or "Ingestion paused due to LLM API rate limit",
                metadata={"pause_state": pause_state},
            )
            GraphStore.record_job(paused_job)
            logger.warning(
                f"[Pipeline] Skipping ingestion job ({trigger}): paused until {pause_state.get('paused_until')}."
            )
            return paused_job

        job_id = str(uuid.uuid4())
        started_at = utc_now_iso()

        job = IngestionJob(
            id=job_id,
            job_type="scheduled" if "scheduler" in trigger else "manual",
            status="running",
            started_at=started_at,
            trigger=trigger,
        )
        GraphStore.record_job(job)

        try:
            limit = max_per_feed or settings.max_articles_per_feed
            logger.info(f"[Pipeline] Starting ingestion job {job_id} (trigger: {trigger}, max_per_feed: {limit})")

            # 1. Discover candidate articles across RSS feeds
            all_articles = self.sources.discover_articles(max_per_feed=limit)
            job.articles_discovered = len(all_articles)

            max_process = getattr(settings, "max_process_per_run", 50)

            if force:
                candidates = list(all_articles[:max_process])
            else:
                extracted_urls = GraphStore.get_extracted_urls([a.url for a in all_articles])
                unseen = [a for a in all_articles if a.url not in extracted_urls]
                job.articles_skipped = len(all_articles) - len(unseen)

                # Persist ALL newly discovered unseen articles as 'pending' so overflow beyond max_process isn't lost
                if unseen:
                    GraphStore.insert_pending_articles_batch(unseen)

                # Pull up to max_process fair round-robin from pending/failed queue
                candidates = GraphStore.get_pending_articles_fair(limit=max_process)

            logger.info(
                f"[Pipeline] Discovered: {job.articles_discovered}, Already processed: {job.articles_skipped}, Selected for cycle: {len(candidates)}"
            )

            if not candidates:
                job.status = "completed"
                job.completed_at = utc_now_iso()
                GraphStore.record_job(job)
                graph_file = settings.data_dir.parent / "graph.json"
                if not graph_file.exists():
                    GraphWriter.export_graph_snapshot()
                else:
                    GraphWriter.export_graph_snapshot_if_due(min_interval_seconds=0)
                logger.info("[Pipeline] No pending articles to process. Job completed.")
                return job

            # 3. Scrape full text concurrently
            from server.ingestion.sources import scrape_articles_parallel

            logger.info(f"[Pipeline] Scraping full article bodies for {len(candidates)} articles concurrently...")
            candidates = scrape_articles_parallel(
                candidates,
                max_workers=getattr(settings, "max_scrape_workers", 10),
                timeout=getattr(settings, "scrape_timeout_seconds", 3.5),
                max_chars=getattr(settings, "max_article_text_chars", 3500),
            )

            # 4. Content-hash & syndication deduplication before paying LLM tokens
            to_extract, pre_skipped = _filter_and_deduplicate_for_extraction(candidates, force=force)
            if pre_skipped:
                GraphStore.upsert_articles_batch(pre_skipped)
                job.articles_skipped += len(pre_skipped)
                logger.info(
                    f"[Pipeline] Cost gate: skipped {len(pre_skipped)} syndicated/low-content articles before LLM."
                )

            if not to_extract:
                job.status = "completed"
                job.completed_at = utc_now_iso()
                GraphStore.record_job(job)
                GraphWriter.export_graph_snapshot()
                return job

            # 5. Extract knowledge graph using LLM and stream each processed chunk to DB + 1-min graph snapshots
            streamed_stats = {
                "entities_created": 0,
                "entities_updated": 0,
                "events_created": 0,
                "relationships_created": 0,
            }
            used_streaming = False

            def _on_chunk_complete(sub_arts: list[Article], chunk_payload: dict[str, Any]) -> None:
                is_paused = bool(chunk_payload.pop("_paused", False))
                is_failed = bool(chunk_payload.pop("_failed", False))
                if is_paused:
                    GraphStore.upsert_articles_batch(sub_arts)
                    return
                if is_failed:
                    GraphStore.upsert_articles_batch(sub_arts)
                    job.articles_failed += len(sub_arts)
                    GraphStore.record_job(job)
                    return

                chunk_stats = self.writer.persist_extraction(
                    sub_arts,
                    chunk_payload,
                    export_snapshot=False,
                )
                job.articles_processed += len(sub_arts)
                job.entities_created += chunk_stats.get("entities_created", 0)
                job.entities_updated += chunk_stats.get("entities_updated", 0)
                job.events_created += chunk_stats.get("events_created", 0)
                job.relationships_created += chunk_stats.get("relationships_created", 0)
                streamed_stats["entities_created"] += chunk_stats.get("entities_created", 0)
                streamed_stats["entities_updated"] += chunk_stats.get("entities_updated", 0)
                streamed_stats["events_created"] += chunk_stats.get("events_created", 0)
                streamed_stats["relationships_created"] += chunk_stats.get("relationships_created", 0)
                GraphStore.record_job(job)
                GraphWriter.export_graph_snapshot_if_due(
                    min_interval_seconds=getattr(settings, "graph_snapshot_interval_seconds", 60)
                )
                logger.info(
                    f"[Pipeline] Saved {len(sub_arts)} article(s) ({job.articles_processed}/{len(to_extract)} processed): {chunk_stats}"
                )

            extract_params = inspect.signature(self.extractor.extract).parameters
            if "on_chunk_complete" in extract_params:
                used_streaming = True
                extracted = self.extractor.extract(to_extract, on_chunk_complete=_on_chunk_complete)
            else:
                extracted = self.extractor.extract(to_extract)

            failed_article_count = int(extracted.pop("failed_article_count", 0) or 0)
            was_paused = bool(extracted.pop("paused", False))
            pause_reason = extracted.pop("pause_reason", None)
            paused_until = extracted.pop("paused_until", None)
            unprocessed_count = int(extracted.pop("unprocessed_article_count", 0) or 0)

            if used_streaming:
                stats = streamed_stats
                job.articles_failed = failed_article_count
                GraphWriter.export_graph_snapshot_if_due(min_interval_seconds=0)
            else:
                # 6. Persist extraction transactionally (non-streaming mock/fallback path)
                stats = self.writer.persist_extraction(to_extract, extracted)
                job.articles_processed = max(0, len(to_extract) - failed_article_count - unprocessed_count)
                job.articles_failed = failed_article_count
                job.entities_created = stats.get("entities_created", 0)
                job.entities_updated = stats.get("entities_updated", 0)
                job.events_created = stats.get("events_created", 0)
                job.relationships_created = stats.get("relationships_created", 0)

            if was_paused:
                job.status = "paused"
                job.error_details = pause_reason or "LLM API rate limit or quota reached; ingestion paused."
                job.metadata["paused_until"] = paused_until
                job.metadata["unprocessed_articles"] = unprocessed_count
            elif failed_article_count > 0 and job.articles_processed > 0:
                job.status = "partial_success"
                job.error_details = f"{failed_article_count} article(s) failed LLM extraction"
            elif failed_article_count > 0 and job.articles_processed == 0:
                job.status = "failed"
                job.error_details = "All articles failed LLM extraction"
            else:
                job.status = "completed"

            job.completed_at = utc_now_iso()
            GraphStore.record_job(job)
            logger.info(f"[Pipeline] Job {job_id} finished ({job.status}): {stats}")
            return job

        except Exception as e:
            job.status = "failed"
            job.completed_at = utc_now_iso()
            job.error_details = str(e)
            GraphStore.record_job(job)
            logger.error(f"[Pipeline] Job {job_id} failed: {e}")
            raise
