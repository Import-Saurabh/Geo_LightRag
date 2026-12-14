"""Export current PostgreSQL graph, articles, events, and claims into data/demo_seed.json.gz for zero-config demos."""
from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from server.config import settings
from server.database import _serialize_row, close_db_connection, get_db, init_db
from server.ingestion.writer import GraphWriter
from server.models import utc_now_iso


def export_demo_seed(output_path: Path) -> dict[str, int]:
    """Dump non-personal knowledge graph tables to a compressed JSON seed file."""
    init_db(seed=False)
    with get_db() as conn:
        entities = [
            _serialize_row(r)
            for r in conn.execute(
                "SELECT id, entity_type, canonical_name, description, aliases, external_ids, first_observed_at, updated_at, metadata FROM entities"
            ).fetchall()
        ]
        events = [
            _serialize_row(r)
            for r in conn.execute(
                "SELECT id, event_type, summary, event_time, event_time_precision, location, status, confidence, first_observed_at, updated_at, metadata FROM events"
            ).fetchall()
        ]
        articles = [
            _serialize_row(r)
            for r in conn.execute(
                """
                SELECT id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash,
                       author, language, published_at, ingested_at, feed_source, extraction_status, metadata
                FROM articles
                WHERE extraction_status = 'extracted'
                ORDER BY ingested_at DESC
                """
            ).fetchall()
        ]
        extracted_art_ids = {a["id"] for a in articles}
        relationships = [
            _serialize_row(r)
            for r in conn.execute(
                "SELECT id, source_id, target_id, relationship_type, description, source_article_id, first_observed_at, updated_at, metadata FROM relationships"
            ).fetchall()
        ]
        for rel in relationships:
            if rel.get("source_article_id") not in extracted_art_ids:
                rel["source_article_id"] = None

        claims = [
            _serialize_row(r)
            for r in conn.execute(
                "SELECT id, claim_text, subject_entity_id, predicate, object_entity_id, source_article_id, attribution, claim_type, confidence, event_id, observed_at, metadata FROM claims"
            ).fetchall()
            if r.get("source_article_id") in extracted_art_ids
        ]
        entity_event_links = [
            _serialize_row(r)
            for r in conn.execute(
                "SELECT entity_id, event_id, role, source_article_id FROM entity_event_links"
            ).fetchall()
        ]
        for eel in entity_event_links:
            if eel.get("source_article_id") not in extracted_art_ids:
                eel["source_article_id"] = None

    payload = {
        "generated_at": utc_now_iso(),
        "entities": entities,
        "events": events,
        "articles": articles,
        "relationships": relationships,
        "claims": claims,
        "entity_event_links": entity_event_links,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(output_path, "wt", encoding="utf-8", compresslevel=9) as gz:
        json.dump(payload, gz, separators=(",", ":"), ensure_ascii=False)

    GraphWriter.export_graph_snapshot()

    return {
        "entities": len(entities),
        "events": len(events),
        "articles": len(articles),
        "relationships": len(relationships),
        "claims": len(claims),
        "entity_event_links": len(entity_event_links),
        "bytes": output_path.stat().st_size,
    }


if __name__ == "__main__":
    out = settings.data_dir / "demo_seed.json.gz"
    try:
        stats = export_demo_seed(out)
        print(f"Exported demo seed -> {out}: {stats}")
    finally:
        close_db_connection()
