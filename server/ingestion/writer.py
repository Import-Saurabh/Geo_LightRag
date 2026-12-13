"""Transactional batched database writer for graph entities, events, relationships, and claims."""
from __future__ import annotations

import json
import os
import threading
import time
import uuid
from typing import Any, Optional

from server.config import settings
from server.database import GraphStore, get_db
from server.ingestion.resolver import EntityResolver, canonicalize_slug, slugify
from server.models import Article, Claim, Entity, Event, Relationship, utc_now_iso

_snapshot_lock = threading.Lock()
_last_snapshot_monotonic: float = 0.0
_snapshot_dirty: bool = False


class GraphWriter:
    """Writes extracted entities, events, relationships, and evidence to PostgreSQL + Kùzu in batches."""

    @staticmethod
    def persist_extraction(
        articles: list[Article],
        extracted_data: dict[str, Any],
        export_snapshot: bool = True,
    ) -> dict[str, int]:
        """Save raw extraction atomically with batched entity/event resolution and validated edges."""
        now = utc_now_iso()
        stats = {
            "entities_created": 0,
            "entities_updated": 0,
            "events_created": 0,
            "relationships_created": 0,
            "claims_created": 0,
        }

        article_map: dict[int, Article] = {i + 1: a for i, a in enumerate(articles)}
        raw_entities = extracted_data.get("entities") or []
        raw_events = extracted_data.get("events") or []
        raw_relationships = extracted_data.get("relationships") or []
        raw_claims = extracted_data.get("claims") or []

        with get_db() as conn:
            # 1. Batch upsert articles with their extraction_status
            GraphStore.upsert_articles_batch(articles, conn=conn)

            # 2. Prefetch candidate entities (exact IDs + canonical aliases + batch label search)
            candidate_slugs: list[str] = []
            candidate_labels: list[str] = []
            for ent_raw in raw_entities:
                raw_id = str(ent_raw.get("id") or "")
                raw_label = str(ent_raw.get("label") or raw_id)
                slug = slugify(raw_id or raw_label) or "unknown-entity"
                candidate_slugs.append(slug)
                canon = canonicalize_slug(slug)
                if canon != slug:
                    candidate_slugs.append(canon)
                if raw_label.strip():
                    candidate_labels.append(raw_label.strip())

            existing_cache = GraphStore.get_entities_by_ids(candidate_slugs, conn=conn)
            if candidate_labels:
                for cand in GraphStore.search_entities_batch(candidate_labels, limit=30, conn=conn):
                    existing_cache.setdefault(cand["id"], cand)

            # 3. Resolve entities with type-aware + RapidFuzz matching and assemble batch payload
            id_remap: dict[str, str] = {}
            resolved_entities_map: dict[str, Entity] = {}
            created_ids: set[str] = set()
            updated_ids: set[str] = set()

            for ent_raw in raw_entities:
                raw_id = str(ent_raw.get("id") or "")
                raw_label = str(ent_raw.get("label") or raw_id)
                ent_type = str(ent_raw.get("type") or "concept")
                desc = str(ent_raw.get("description") or "")
                aliases = [str(al) for al in (ent_raw.get("aliases") or []) if al]

                # Pass both DB cache and entities resolved earlier in this batch
                combined_cache: dict[str, dict] = dict(existing_cache)
                for rid, robj in resolved_entities_map.items():
                    combined_cache[rid] = {
                        "id": robj.id,
                        "entity_type": robj.entity_type,
                        "canonical_name": robj.canonical_name,
                        "description": robj.description,
                        "aliases": robj.aliases,
                        "external_ids": robj.external_ids,
                        "first_observed_at": robj.first_observed_at,
                    }

                resolved_id = EntityResolver.resolve_entity_id(
                    raw_id,
                    raw_label,
                    entity_type=ent_type,
                    existing_cache=combined_cache,
                    conn=conn,
                )
                if resolved_id not in existing_cache and resolved_id not in resolved_entities_map:
                    fetched = GraphStore.get_entity(resolved_id, conn=conn)
                    if fetched:
                        existing_cache[resolved_id] = fetched

                raw_slug = slugify(raw_id or raw_label) or "unknown-entity"
                if raw_id:
                    id_remap[raw_id] = resolved_id
                id_remap[raw_slug] = resolved_id

                if resolved_id in resolved_entities_map:
                    ent_obj = resolved_entities_map[resolved_id]
                    for al in aliases + [raw_label]:
                        ent_obj.aliases = EntityResolver.merge_aliases(ent_obj.aliases, al)
                    if desc and not ent_obj.description:
                        ent_obj.description = desc
                elif resolved_id in existing_cache:
                    existing = existing_cache[resolved_id]
                    merged_aliases = list(existing.get("aliases") or [])
                    for al in aliases + [raw_label]:
                        merged_aliases = EntityResolver.merge_aliases(merged_aliases, al)

                    ent_obj = Entity(
                        id=resolved_id,
                        entity_type=ent_type or existing["entity_type"],
                        canonical_name=existing["canonical_name"] or raw_label,
                        description=desc or existing.get("description"),
                        aliases=merged_aliases,
                        external_ids=existing.get("external_ids") or {},
                        first_observed_at=existing["first_observed_at"],
                        updated_at=now,
                    )
                    resolved_entities_map[resolved_id] = ent_obj
                    updated_ids.add(resolved_id)
                else:
                    merged_aliases = []
                    for al in aliases + [raw_label]:
                        merged_aliases = EntityResolver.merge_aliases(merged_aliases, al)
                    ent_obj = Entity(
                        id=resolved_id,
                        entity_type=ent_type,
                        canonical_name=raw_label,
                        description=desc,
                        aliases=merged_aliases,
                        first_observed_at=now,
                        updated_at=now,
                    )
                    resolved_entities_map[resolved_id] = ent_obj
                    created_ids.add(resolved_id)

            entities_batch = list(resolved_entities_map.values())
            GraphStore.upsert_entities_batch(entities_batch, conn=conn, sync_kuzu=False)
            stats["entities_created"] = len(created_ids)
            stats["entities_updated"] = len(updated_ids)

            known_entity_ids = set(existing_cache.keys()) | set(resolved_entities_map.keys())

            # 4. Deduplicate & batch upsert events + entity_event_links
            recent_events = GraphStore.get_recent_events(days=7, limit=200, conn=conn)
            events_map: dict[str, Event] = {}
            event_id_remap: dict[str, str] = {}
            article_to_event_ids: dict[int, list[str]] = {}
            entity_event_links: list[tuple[str, str, str, str | None]] = []

            for ev_raw in raw_events:
                raw_ev_id = str(ev_raw.get("id") or "")
                ev_type = str(ev_raw.get("event_type") or "incident")
                summary = str(ev_raw.get("summary") or "").strip()
                if not summary:
                    continue
                ev_time = ev_raw.get("event_time")
                loc = ev_raw.get("location")
                idx = ev_raw.get("article_index", 1)
                source_art = article_map.get(idx)

                ev_id = EntityResolver.resolve_event_id(
                    raw_ev_id,
                    event_type=ev_type,
                    summary=summary,
                    event_time=ev_time,
                    location=loc,
                    recent_events=recent_events,
                )
                if raw_ev_id:
                    event_id_remap[raw_ev_id] = ev_id
                event_id_remap[ev_id] = ev_id
                article_to_event_ids.setdefault(idx, []).append(ev_id)

                if ev_id not in events_map:
                    ev_obj = Event(
                        id=ev_id,
                        event_type=ev_type,
                        summary=summary,
                        event_time=ev_time,
                        location=loc,
                        first_observed_at=now,
                        updated_at=now,
                        metadata={"source_article_url": source_art.url if source_art else None},
                    )
                    events_map[ev_id] = ev_obj
                    recent_events.append({
                        "id": ev_id,
                        "event_type": ev_type,
                        "summary": summary,
                        "event_time": ev_time,
                        "location": loc,
                    })

                participants = ev_raw.get("participants") or []
                if isinstance(participants, list):
                    for p in participants:
                        p_raw = str(p or "").strip()
                        if not p_raw:
                            continue
                        p_resolved = id_remap.get(p_raw) or id_remap.get(slugify(p_raw)) or canonicalize_slug(slugify(p_raw))
                        if p_resolved in known_entity_ids:
                            entity_event_links.append(
                                (p_resolved, ev_id, "participant", source_art.id if source_art else None)
                            )

            events_batch = list(events_map.values())
            GraphStore.upsert_events_batch(events_batch, conn=conn)
            GraphStore.upsert_entity_event_links_batch(entity_event_links, conn=conn)
            stats["events_created"] = len(events_batch)

            known_event_ids = set(events_map.keys()) | {e["id"] for e in recent_events if e.get("id")}

            # 5. Validate relationship endpoints (no dangling edges or ghost nodes) & accumulate corroboration
            candidate_rels: list[tuple[str, str, str, str, Optional[str]]] = []
            rel_ids_to_check: list[str] = []
            for rel_raw in raw_relationships:
                s_raw = str(rel_raw.get("source") or "")
                t_raw = str(rel_raw.get("target") or "")
                r_type = str(rel_raw.get("type") or "RELATED_TO").upper()
                desc = str(rel_raw.get("description") or "")
                idx = rel_raw.get("article_index", 1)
                source_art = article_map.get(idx)

                s_resolved = id_remap.get(s_raw) or event_id_remap.get(s_raw) or canonicalize_slug(slugify(s_raw))
                t_resolved = id_remap.get(t_raw) or event_id_remap.get(t_raw) or canonicalize_slug(slugify(t_raw))

                if not s_resolved or not t_resolved or s_resolved == t_resolved:
                    continue
                # Strict endpoint integrity: both endpoints must exist in entities or events
                if s_resolved not in known_entity_ids and s_resolved not in known_event_ids:
                    continue
                if t_resolved not in known_entity_ids and t_resolved not in known_event_ids:
                    continue

                rel_id = f"{s_resolved}_{r_type}_{t_resolved}"
                rel_ids_to_check.append(rel_id)
                candidate_rels.append((s_resolved, t_resolved, r_type, desc, source_art.id if source_art else None))

            existing_rel_meta: dict[str, dict] = {}
            if rel_ids_to_check:
                rows = conn.execute(
                    "SELECT id, source_article_id, metadata FROM relationships WHERE id = ANY(%s)",
                    (list(dict.fromkeys(rel_ids_to_check)),),
                ).fetchall()
                for row in rows:
                    meta = row.get("metadata") or {}
                    if isinstance(meta, str):
                        try:
                            meta = json.loads(meta)
                        except Exception:
                            meta = {}
                    ev_arts = list(meta.get("evidence_article_ids") or [])
                    if row.get("source_article_id") and row["source_article_id"] not in ev_arts:
                        ev_arts.append(row["source_article_id"])
                    existing_rel_meta[row["id"]] = {**meta, "evidence_article_ids": ev_arts}

            rels_map: dict[tuple[str, str, str], Relationship] = {}
            for s_resolved, t_resolved, r_type, desc, art_id in candidate_rels:
                key = (s_resolved, t_resolved, r_type)
                rel_id = f"{s_resolved}_{r_type}_{t_resolved}"
                if key in rels_map:
                    rel_obj = rels_map[key]
                    ev_arts = list(rel_obj.metadata.get("evidence_article_ids") or [])
                    if art_id and art_id not in ev_arts:
                        ev_arts.append(art_id)
                    rel_obj.metadata["evidence_article_ids"] = ev_arts
                    rel_obj.metadata["corroboration_count"] = len(ev_arts)
                    if desc and not rel_obj.description:
                        rel_obj.description = desc
                else:
                    base_meta = dict(existing_rel_meta.get(rel_id) or {})
                    ev_arts = list(base_meta.get("evidence_article_ids") or [])
                    if art_id and art_id not in ev_arts:
                        ev_arts.append(art_id)
                    base_meta["evidence_article_ids"] = ev_arts
                    base_meta["corroboration_count"] = max(1, len(ev_arts))
                    rels_map[key] = Relationship(
                        id=rel_id,
                        source_id=s_resolved,
                        target_id=t_resolved,
                        relationship_type=r_type,
                        description=desc,
                        source_article_id=art_id,
                        first_observed_at=now,
                        updated_at=now,
                        metadata=base_meta,
                    )

            rels_batch = list(rels_map.values())
            GraphStore.upsert_relationships_batch(rels_batch, conn=conn, sync_kuzu=False)
            stats["relationships_created"] = len(rels_batch)

            # 6. Assemble & batch insert claims with deterministic UUID5 and event_id linkage
            claims_batch: list[Claim] = []
            seen_claim_ids: set[str] = set()
            for claim_raw in raw_claims:
                text = str(claim_raw.get("claim_text") or "").strip()
                if not text:
                    continue
                idx = claim_raw.get("article_index", 1)
                source_art = article_map.get(idx)
                if not source_art:
                    continue

                sub_raw = str(claim_raw.get("subject") or "")
                obj_raw = str(claim_raw.get("object") or "")
                sub_resolved = (
                    id_remap.get(sub_raw) or canonicalize_slug(slugify(sub_raw))
                    if sub_raw
                    else None
                )
                obj_resolved = (
                    id_remap.get(obj_raw) or canonicalize_slug(slugify(obj_raw))
                    if obj_raw
                    else None
                )
                if sub_resolved and sub_resolved not in known_entity_ids:
                    sub_resolved = None
                if obj_resolved and obj_resolved not in known_entity_ids:
                    obj_resolved = None

                raw_ev_ref = str(claim_raw.get("event_id") or "")
                linked_event_id: Optional[str] = None
                if raw_ev_ref:
                    cand_ev = event_id_remap.get(raw_ev_ref) or slugify(raw_ev_ref)
                    if cand_ev in known_event_ids:
                        linked_event_id = cand_ev
                elif len(article_to_event_ids.get(idx, [])) == 1:
                    linked_event_id = article_to_event_ids[idx][0]

                claim_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{source_art.id}:{text}"))
                if claim_id in seen_claim_ids:
                    continue
                seen_claim_ids.add(claim_id)

                claims_batch.append(
                    Claim(
                        id=claim_id,
                        claim_text=text,
                        subject_entity_id=sub_resolved,
                        predicate=claim_raw.get("predicate"),
                        object_entity_id=obj_resolved,
                        source_article_id=source_art.id,
                        attribution=claim_raw.get("attribution"),
                        event_id=linked_event_id,
                        observed_at=now,
                    )
                )

            GraphStore.insert_claims_batch(claims_batch, conn=conn)
            stats["claims_created"] = len(claims_batch)

        # 7. Sync committed entities and relationships to Kùzu outside the PostgreSQL transaction
        if getattr(settings, "use_kuzu", True) and (entities_batch or rels_batch):
            try:
                from server.kuzu_store import KuzuGraphEngine

                if entities_batch:
                    KuzuGraphEngine.upsert_entities_batch(
                        [
                            {
                                "entity_id": e.id,
                                "canonical_name": e.canonical_name,
                                "entity_type": e.entity_type,
                                "description": e.description or "",
                            }
                            for e in entities_batch
                        ]
                    )
                if rels_batch:
                    KuzuGraphEngine.upsert_relationships_batch(
                        [
                            {
                                "source_id": r.source_id,
                                "target_id": r.target_id,
                                "relationship_type": r.relationship_type,
                                "description": r.description or "",
                            }
                            for r in rels_batch
                        ]
                    )
            except Exception as kuzu_exc:
                print(f"[GraphWriter] Warning: Kuzu sync failed after DB commit: {kuzu_exc}")

        # 8. Atomically refresh graph.json snapshot outside the DB transaction
        global _snapshot_dirty
        with _snapshot_lock:
            _snapshot_dirty = True
        if export_snapshot:
            GraphWriter.export_graph_snapshot()

        return stats

    @staticmethod
    def mark_snapshot_dirty() -> None:
        global _snapshot_dirty
        with _snapshot_lock:
            _snapshot_dirty = True

    @staticmethod
    def export_graph_snapshot_if_due(
        min_interval_seconds: Optional[float] = None,
        force: bool = False,
    ) -> bool:
        """Export graph.json only if dirty and at least `min_interval_seconds` elapsed (or `force=True`)."""
        global _last_snapshot_monotonic, _snapshot_dirty
        interval = float(
            getattr(settings, "graph_snapshot_interval_seconds", 60)
            if min_interval_seconds is None
            else min_interval_seconds
        )
        with _snapshot_lock:
            if not _snapshot_dirty and not force:
                return False
            now = time.monotonic()
            if not force and _last_snapshot_monotonic > 0.0 and (now - _last_snapshot_monotonic) < interval:
                return False
            # Reserve slot before releasing lock so concurrent workers don't double-export
            _last_snapshot_monotonic = now
            _snapshot_dirty = False

        GraphWriter.export_graph_snapshot()
        return True

    @staticmethod
    def export_graph_snapshot() -> None:
        """Export current graph state from PostgreSQL to graph.json atomically."""
        global _last_snapshot_monotonic, _snapshot_dirty
        try:
            graph_data = GraphStore.get_all_graph_data(limit_nodes=500)
            graph_file = settings.data_dir.parent / "graph.json"
            tmp_file = graph_file.with_suffix(".json.tmp")
            with open(tmp_file, "w", encoding="utf-8") as f:
                json.dump(graph_data, f, indent=2)
            os.replace(tmp_file, graph_file)
            with _snapshot_lock:
                _last_snapshot_monotonic = time.monotonic()
                _snapshot_dirty = False
            print(
                f"[GraphWriter] Exported snapshot to {graph_file} "
                f"({len(graph_data['nodes'])} nodes, {len(graph_data['links'])} links)"
            )
        except Exception as e:
            print(f"[GraphWriter] Warning: could not export snapshot: {e}")
