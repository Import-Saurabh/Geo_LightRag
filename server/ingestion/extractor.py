"""LLM-based entity, event, relationship, and evidence extraction."""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from typing import Any, Callable, Optional

from server.config import settings
from server.database import GraphStore
from server.ingestion.rate_limit import inspect_rate_limit_error
from server.llm import UnifiedLLMClient
from server.models import Article

logger = logging.getLogger(__name__)

EXTRACTION_SYSTEM_PROMPT = """You are an expert geopolitical intelligence analyst building a knowledge graph from current news reporting.

Given the news articles below, extract:
1. High-influence entities (persons, organisations, countries, locations, armed groups, concepts).
2. Concrete events (strikes, summits, declarations, sanctions, agreements, incidents).
3. Directed relationships linking entities to entities or events.
4. Specific claims/evidence statements with source attribution.

Entity types (use exactly):
  person | organisation | country | location | government | armed_group | concept

Event types (use exactly):
  military_action | diplomatic_meeting | agreement | statement | sanctions | incident | economic_action | legal_action

Relationship types (use exactly):
  causes | caused_by | involves | opposes | supports | allies_with | threatens | located_in | responds_to | impacts | negotiates_with | accuses | sanctions | participated_in

Rules:
- Entity and event IDs must be lowercase and hyphen-separated (e.g. "saudi-arabia", "houthi-movement", "2026-10-strike-al-jawf").
- For events, provide an estimated or stated event_time (ISO date YYYY-MM-DD if known) and location.
- For claims, quote or closely summarize the assertion and note who made it (attribution).
- Every relationship source and target MUST match an entity or event ID declared in your lists.
- Link each item to the relevant article number (e.g. article_index: 1).
- Keep descriptions concise (<= 15 words). Extract only genuinely mentioned high-influence items (typically 4-10 entities, 1-3 events, 4-12 relationships, and 2-5 substantive claims per article).

Respond with ONLY valid JSON in this exact structure:
{
  "entities": [
    {
      "id": "slug-id",
      "label": "Human Readable Label",
      "type": "country",
      "description": "Contextual description from articles",
      "aliases": ["Alternative Name"]
    }
  ],
  "events": [
    {
      "id": "slug-id",
      "event_type": "military_action",
      "summary": "Concise summary of what occurred",
      "event_time": "2026-10-11",
      "location": "Red Sea",
      "participants": ["entity-id-1", "entity-id-2"],
      "article_index": 1
    }
  ],
  "relationships": [
    {
      "source": "entity-id-1",
      "target": "entity-id-2",
      "type": "opposes",
      "description": "Description of how they relate",
      "article_index": 1
    }
  ],
  "claims": [
    {
      "claim_text": "Assertion text",
      "subject": "entity-id-1",
      "predicate": "launched drone towards",
      "object": "entity-id-2",
      "attribution": "Ministry of Defense spokesman",
      "article_index": 1
    }
  ]
}"""


def _safe_int(val: Any, default: int = 1, max_val: Optional[int] = None) -> int:
    try:
        parsed = int(val)
    except (TypeError, ValueError):
        return default
    if parsed < 1 or (max_val is not None and parsed > max_val):
        return default
    return parsed


def _is_cache_control_unsupported(exc: Exception) -> bool:
    status_code = getattr(exc, "status_code", None)
    msg = str(exc).lower()
    if status_code == 400:
        return True
    return "cache_control" in msg or "ephemeral" in msg or "invalid_request_error" in msg


def _is_auth_error(exc: Exception) -> bool:
    status_code = getattr(exc, "status_code", None)
    msg = str(exc).lower()
    if status_code in (401, 403):
        return True
    return "authentication_error" in msg or "invalid api key" in msg


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    """Robustly parse JSON object from LLM text, handling thinking tags, code fences, and stray braces."""
    cleaned = re.sub(r"<think>.*?</think>", "", raw_text, flags=re.DOTALL).strip()
    if "</think>" in cleaned:
        cleaned = cleaned.split("</think>", 1)[1].strip()

    fence_match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned, re.DOTALL)
    if fence_match:
        try:
            obj = json.loads(fence_match.group(1).strip())
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass

    # Balanced-brace scanner (respecting JSON string literals and escapes)
    n = len(cleaned)
    i = 0
    while i < n:
        if cleaned[i] == "{":
            depth = 0
            in_str = False
            escape = False
            for j in range(i, n):
                ch = cleaned[j]
                if in_str:
                    if escape:
                        escape = False
                    elif ch == "\\":
                        escape = True
                    elif ch == '"':
                        in_str = False
                else:
                    if ch == '"':
                        in_str = True
                    elif ch == "{":
                        depth += 1
                    elif ch == "}":
                        depth -= 1
                        if depth == 0:
                            candidate = cleaned[i : j + 1]
                            try:
                                obj = json.loads(candidate)
                                if isinstance(obj, dict):
                                    return obj
                            except json.JSONDecodeError:
                                break
            i += 1
        else:
            i += 1

    data = json.loads(cleaned)
    if not isinstance(data, dict):
        raise ValueError("LLM extraction payload is not a JSON object")
    return data


def _merge_entity_into_map(
    ent: dict[str, Any],
    entities_by_id: dict[str, dict[str, Any]],
    anonymous_entities: list[dict[str, Any]],
) -> None:
    """Merge entity dicts across parallel chunks without dropping aliases or descriptions."""
    eid = ent.get("id")
    if not eid:
        anonymous_entities.append(ent)
        return
    if eid not in entities_by_id:
        entities_by_id[eid] = dict(ent)
        entities_by_id[eid]["aliases"] = list(ent.get("aliases") or [])
        return

    existing = entities_by_id[eid]
    if not existing.get("description") and ent.get("description"):
        existing["description"] = ent["description"]
    merged_aliases = list(existing.get("aliases") or [])
    for al in ent.get("aliases") or []:
        if al and al not in merged_aliases:
            merged_aliases.append(al)
    if ent.get("label") and ent["label"] not in merged_aliases and ent["label"] != existing.get("label"):
        merged_aliases.append(ent["label"])
    existing["aliases"] = merged_aliases


class LLMExtractor:
    """Extracts structured graph entities, events, relationships, and claims using LLM."""

    def __init__(self, pause_on_limit: bool = True, priority: int = 1):
        self.client = UnifiedLLMClient()
        self.model = settings.extraction_model or settings.llm_model
        self.pause_on_limit = pause_on_limit
        self.priority = priority

    def _trigger_pause(self, reason: str, pause_seconds: int, error_code: Optional[str], raw_error: str) -> dict[str, Any]:
        paused_until = None
        if self.pause_on_limit:
            try:
                state = GraphStore.pause_ingestion(
                    reason=reason,
                    duration_seconds=pause_seconds,
                    error_code=error_code,
                    last_error=raw_error,
                )
                paused_until = state.get("paused_until")
            except Exception as db_exc:
                logger.warning(f"[LLMExtractor] Failed to persist pause state: {db_exc}")
        return {
            "entities": [],
            "events": [],
            "relationships": [],
            "claims": [],
            "_paused": True,
            "_pause_reason": reason,
            "_paused_until": paused_until,
            "_error_code": error_code,
        }

    def _create_message(self, prompt: str):
        """Send extraction prompt through the shared rate-limited LLM client."""
        use_cache = getattr(settings, "extraction_prompt_caching", True)
        max_tokens = getattr(settings, "llm_max_tokens", 16384)
        temperature = getattr(settings, "extraction_temperature", 0.3)
        reasoning_effort = getattr(settings, "extraction_reasoning_effort", None)
        abort_event = getattr(self, "_abort_event", None)
        priority = getattr(self, "priority", 1)
        if use_cache:
            try:
                return self.client.messages.create(
                    model=self.model,
                    max_tokens=max_tokens,
                    temperature=temperature,
                    reasoning_effort=reasoning_effort,
                    priority=priority,
                    abort_event=abort_event,
                    system=[
                        {
                            "type": "text",
                            "text": EXTRACTION_SYSTEM_PROMPT,
                            "cache_control": {"type": "ephemeral"},
                        }
                    ],
                    messages=[{"role": "user", "content": prompt}],
                )
            except Exception as exc:
                if not _is_cache_control_unsupported(exc):
                    raise
        return self.client.messages.create(
            model=self.model,
            max_tokens=max_tokens,
            temperature=temperature,
            reasoning_effort=reasoning_effort,
            priority=priority,
            abort_event=abort_event,
            system=EXTRACTION_SYSTEM_PROMPT,
            messages=[{"role": "user", "content": prompt}],
        )

    def _extract_chunk(
        self,
        chunk_articles: list[Article],
        offset: int = 0,
    ) -> dict[str, Any]:
        """Extract graph elements from a single chunk of articles with index offset adjustment."""
        empty = {"entities": [], "events": [], "relationships": [], "claims": []}
        if not chunk_articles:
            return empty

        abort_event: Optional[threading.Event] = getattr(self, "_abort_event", None)
        if abort_event is not None and abort_event.is_set():
            if getattr(self, "_auth_failed", False):
                return {**empty, "_failed": True, "_auth_error": True}
            return {**empty, "_paused": True, "_pause_reason": "Aborted due to active LLM API rate-limit pause."}

        # Omit redundant URLs from the LLM prompt to save input tokens (article_map holds URLs in Python)
        articles_text = "\n\n".join(
            f"ARTICLE {i + 1} ({a.publisher or 'Unknown Source'} - {a.published_at or 'Today'}):\n"
            f"Title: {a.headline}\n"
            f"Content: {a.content_excerpt or a.summary or ''}"
            for i, a in enumerate(chunk_articles)
        )

        prompt = (
            f"Extract the news knowledge graph, events, relationships, and claims from these {len(chunk_articles)} articles:\n\n"
            f"{articles_text}"
        )

        max_idx = len(chunk_articles)
        for attempt in range(2):
            if abort_event is not None and abort_event.is_set():
                if getattr(self, "_auth_failed", False):
                    return {**empty, "_failed": True, "_auth_error": True}
                return {**empty, "_paused": True, "_pause_reason": "Aborted due to active LLM API rate-limit pause."}
            try:
                response = self._create_message(prompt)

                raw_text = ""
                for block in response.content:
                    if getattr(block, "type", None) == "text" and getattr(block, "text", None):
                        raw_text = block.text.strip()
                        break
                if not raw_text and response.content:
                    raw_text = (getattr(response.content[0], "text", "") or "").strip()

                data = _extract_json_object(raw_text)

                events = [ev for ev in (data.get("events") or []) if isinstance(ev, dict)]
                relationships = [rel for rel in (data.get("relationships") or []) if isinstance(rel, dict)]
                claims = [cl for cl in (data.get("claims") or []) if isinstance(cl, dict)]
                entities = [ent for ent in (data.get("entities") or []) if isinstance(ent, dict)]

                for ev in events:
                    if "article_index" in ev:
                        ev["article_index"] = _safe_int(ev["article_index"], default=1, max_val=max_idx) + offset
                for rel in relationships:
                    if "article_index" in rel:
                        rel["article_index"] = _safe_int(rel["article_index"], default=1, max_val=max_idx) + offset
                for cl in claims:
                    if "article_index" in cl:
                        cl["article_index"] = _safe_int(cl["article_index"], default=1, max_val=max_idx) + offset

                return {
                    "entities": entities,
                    "events": events,
                    "relationships": relationships,
                    "claims": claims,
                }
            except Exception as e:
                if _is_auth_error(e):
                    self._auth_failed = True
                    if abort_event is not None:
                        abort_event.set()
                    logger.error(f"[LLMExtractor] Authentication failed (offset {offset}); aborting remaining chunks: {e}")
                    return {**empty, "_failed": True, "_auth_error": True}

                inspection = inspect_rate_limit_error(e)
                if inspection.is_five_hour_limit:
                    if abort_event is not None:
                        abort_event.set()
                    logger.warning(f"[LLMExtractor] {inspection.reason}")
                    return self._trigger_pause(
                        reason=inspection.reason,
                        pause_seconds=inspection.pause_seconds,
                        error_code=inspection.error_code,
                        raw_error=str(e),
                    )
                if inspection.is_rate_limit:
                    retries_exhausted = bool(
                        getattr(e, "retries_exhausted", False) or getattr(e, "_retries_exhausted", False)
                    )
                    if attempt == 0 and not retries_exhausted:
                        time.sleep(2.0)
                        continue
                    if abort_event is not None:
                        abort_event.set()
                    logger.warning(f"[LLMExtractor] {inspection.reason}")
                    return self._trigger_pause(
                        reason=inspection.reason,
                        pause_seconds=inspection.pause_seconds,
                        error_code=inspection.error_code,
                        raw_error=str(e),
                    )

                logger.error(f"[LLMExtractor] Error during chunk extraction (offset {offset}): {e}")
                return {**empty, "_failed": True}

    def _run_chunk_or_bisect(
        self,
        chunk_articles: list[Article],
        offset: int,
    ) -> list[tuple[list[Article], dict[str, Any]]]:
        """Run chunk extraction; if a multi-article chunk fails, isolate bad articles via per-article retry."""
        res = self._extract_chunk(chunk_articles, offset=offset)
        if not res.get("_failed") or len(chunk_articles) <= 1 or res.get("_paused") or res.get("_auth_error"):
            return [(chunk_articles, res)]

        logger.info(
            f"[LLMExtractor] Retrying {len(chunk_articles)} articles individually after batch failure at offset {offset}."
        )
        per_article_results: list[tuple[list[Article], dict[str, Any]]] = []
        for idx, art in enumerate(chunk_articles):
            sub_res = self._extract_chunk([art], offset=offset + idx)
            per_article_results.append(([art], sub_res))
            if sub_res.get("_paused"):
                # Mark any remaining articles as paused too
                for rem in chunk_articles[idx + 1 :]:
                    per_article_results.append(
                        ([rem], {"entities": [], "events": [], "relationships": [], "claims": [], "_paused": True, "_pause_reason": sub_res.get("_pause_reason"), "_paused_until": sub_res.get("_paused_until")})
                    )
                break
        return per_article_results

    def extract(
        self,
        articles: list[Article],
        on_chunk_complete: Optional[Callable[[list[Article], dict[str, Any]], None]] = None,
    ) -> dict[str, Any]:
        """Perform structured extraction on articles, optionally streaming each completed chunk."""
        empty = {
            "entities": [],
            "events": [],
            "relationships": [],
            "claims": [],
            "failed_article_count": 0,
            "paused": False,
            "pause_reason": None,
            "paused_until": None,
            "unprocessed_article_count": 0,
        }
        if not articles:
            return empty

        batch_size = getattr(settings, "extractor_batch_size", 5)
        concurrency = getattr(settings, "extractor_max_concurrency", 2)
        abort_event = threading.Event()
        prev_abort_event = getattr(self, "_abort_event", None)
        prev_auth_failed = getattr(self, "_auth_failed", False)
        self._abort_event = abort_event
        self._auth_failed = False

        try:
            chunks = [(articles[i:i + batch_size], i) for i in range(0, len(articles), batch_size)]

            entities_by_id: dict[str, dict[str, Any]] = {}
            anonymous_entities: list[dict[str, Any]] = []
            all_events: list[dict] = []
            all_relationships: list[dict] = []
            all_claims: list[dict] = []
            failed_article_count = 0
            unprocessed_article_count = 0
            paused = False
            pause_reason: Optional[str] = None
            paused_until: Optional[str] = None

            def _rebase_for_sub_articles(items: list[dict], sub_offset: int, max_len: int) -> list[dict]:
                rebased = []
                for item in items:
                    copy_item = dict(item)
                    if "article_index" in copy_item:
                        copy_item["article_index"] = _safe_int(
                            copy_item["article_index"] - sub_offset,
                            default=1,
                            max_val=max_len,
                        )
                    rebased.append(copy_item)
                return rebased

            def _accumulate(sub_arts: list[Article], res: dict[str, Any], sub_offset: int) -> None:
                nonlocal failed_article_count, unprocessed_article_count, paused, pause_reason, paused_until
                if res.pop("_paused", False):
                    paused = True
                    if not pause_reason and res.get("_pause_reason"):
                        pause_reason = res.get("_pause_reason")
                    if not paused_until and res.get("_paused_until"):
                        paused_until = res.get("_paused_until")
                    for a in sub_arts:
                        a.extraction_status = "pending"
                    unprocessed_article_count += len(sub_arts)
                    if on_chunk_complete is not None:
                        on_chunk_complete(sub_arts, {"entities": [], "events": [], "relationships": [], "claims": [], "_paused": True})
                    return

                if res.pop("_failed", False):
                    for a in sub_arts:
                        a.extraction_status = "failed"
                        a.metadata["extraction_attempts"] = int(a.metadata.get("extraction_attempts", 0) or 0) + 1
                    failed_article_count += len(sub_arts)
                    if on_chunk_complete is not None:
                        on_chunk_complete(sub_arts, {"entities": [], "events": [], "relationships": [], "claims": [], "_failed": True})
                    return

                for a in sub_arts:
                    a.extraction_status = "extracted"

                for ent in res.get("entities", []):
                    _merge_entity_into_map(ent, entities_by_id, anonymous_entities)

                evs = res.get("events", [])
                rels = res.get("relationships", [])
                cls = res.get("claims", [])
                all_events.extend(evs)
                all_relationships.extend(rels)
                all_claims.extend(cls)

                if on_chunk_complete is not None:
                    n_sub = len(sub_arts)
                    local_payload = {
                        "entities": [dict(e) for e in res.get("entities", [])],
                        "events": _rebase_for_sub_articles(evs, sub_offset, n_sub),
                        "relationships": _rebase_for_sub_articles(rels, sub_offset, n_sub),
                        "claims": _rebase_for_sub_articles(cls, sub_offset, n_sub),
                    }
                    on_chunk_complete(sub_arts, local_payload)

            if len(chunks) == 1:
                chunk_arts, offset = chunks[0]
                running_offset = offset
                for sub_arts, res in self._run_chunk_or_bisect(chunk_arts, offset):
                    _accumulate(sub_arts, res, running_offset)
                    running_offset += len(sub_arts)
            else:
                from concurrent.futures import ThreadPoolExecutor, as_completed

                workers = min(len(chunks), concurrency)
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    futures = {
                        executor.submit(self._run_chunk_or_bisect, chunk_arts, offset): (chunk_arts, offset)
                        for chunk_arts, offset in chunks
                    }
                    for fut in as_completed(futures):
                        chunk_arts, offset = futures[fut]
                        try:
                            running_offset = offset
                            for sub_arts, res in fut.result():
                                _accumulate(sub_arts, res, running_offset)
                                running_offset += len(sub_arts)
                        except Exception as exc:
                            logger.error(f"[LLMExtractor] Batch execution error: {exc}")
                            for a in chunk_arts:
                                a.extraction_status = "failed"
                                a.metadata["extraction_attempts"] = int(a.metadata.get("extraction_attempts", 0) or 0) + 1
                            failed_article_count += len(chunk_arts)
                            if on_chunk_complete is not None:
                                on_chunk_complete(chunk_arts, {"entities": [], "events": [], "relationships": [], "claims": [], "_failed": True})

            return {
                "entities": list(entities_by_id.values()) + anonymous_entities,
                "events": all_events,
                "relationships": all_relationships,
                "claims": all_claims,
                "failed_article_count": failed_article_count,
                "paused": paused,
                "pause_reason": pause_reason,
                "paused_until": paused_until,
                "unprocessed_article_count": unprocessed_article_count,
            }
        finally:
            self._abort_event = prev_abort_event
            self._auth_failed = prev_auth_failed
