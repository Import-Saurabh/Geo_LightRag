"""One-time migration utility to copy existing SQLite data (data/driftforge.db) into PostgreSQL."""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

from psycopg.types.json import Jsonb

from server.config import settings
from server.database import get_db, init_db


def _loads(val: str | None, fallback):
    if not val:
        return fallback
    try:
        return json.loads(val)
    except Exception:
        return fallback


def migrate(sqlite_path: Path, database_url: str | None = None) -> dict[str, int]:
    if not sqlite_path.exists():
        raise FileNotFoundError(f"SQLite file not found: {sqlite_path}")

    init_db(database_url=database_url, seed=False)
    sconn = sqlite3.connect(str(sqlite_path))
    sconn.row_factory = sqlite3.Row

    counts: dict[str, int] = {}

    with get_db() as pconn:
        with pconn.cursor() as cur:
            # 1. Entities
            rows = sconn.execute("SELECT * FROM entities").fetchall()
            cur.executemany(
                """
                INSERT INTO entities (id, entity_type, canonical_name, description, aliases, external_ids, first_observed_at, updated_at, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["entity_type"],
                        r["canonical_name"],
                        r["description"],
                        Jsonb(_loads(r["aliases"], [])),
                        Jsonb(_loads(r["external_ids"], {})),
                        r["first_observed_at"],
                        r["updated_at"],
                        Jsonb(_loads(r["metadata"], {})),
                    )
                    for r in rows
                ],
            )
            counts["entities"] = len(rows)

            # 2. Events
            rows = sconn.execute("SELECT * FROM events").fetchall()
            cur.executemany(
                """
                INSERT INTO events (id, event_type, summary, event_time, event_time_precision, location, status, confidence, first_observed_at, updated_at, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["event_type"],
                        r["summary"],
                        r["event_time"],
                        r["event_time_precision"],
                        r["location"],
                        r["status"],
                        r["confidence"],
                        r["first_observed_at"],
                        r["updated_at"],
                        Jsonb(_loads(r["metadata"], {})),
                    )
                    for r in rows
                ],
            )
            counts["events"] = len(rows)

            # 3. Articles
            rows = sconn.execute("SELECT * FROM articles").fetchall()
            cur.executemany(
                """
                INSERT INTO articles (id, url, url_hash, publisher, headline, summary, content_excerpt, content_hash, author, language, published_at, ingested_at, feed_source, extraction_status, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (url) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["url"],
                        r["url_hash"],
                        r["publisher"],
                        r["headline"],
                        r["summary"],
                        r["content_excerpt"],
                        r["content_hash"],
                        r["author"],
                        r["language"],
                        r["published_at"],
                        r["ingested_at"],
                        r["feed_source"],
                        r["extraction_status"],
                        Jsonb(_loads(r["metadata"], {})),
                    )
                    for r in rows
                ],
            )
            counts["articles"] = len(rows)

            # 4. Relationships
            rows = sconn.execute("SELECT * FROM relationships").fetchall()
            article_ids = {r["id"] for r in pconn.execute("SELECT id FROM articles").fetchall()}
            cur.executemany(
                """
                INSERT INTO relationships (id, source_id, target_id, relationship_type, description, source_article_id, first_observed_at, updated_at, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_id, target_id, relationship_type) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["source_id"],
                        r["target_id"],
                        r["relationship_type"],
                        r["description"],
                        r["source_article_id"] if r["source_article_id"] in article_ids else None,
                        r["first_observed_at"],
                        r["updated_at"],
                        Jsonb(_loads(r["metadata"], {})),
                    )
                    for r in rows
                ],
            )
            counts["relationships"] = len(rows)

            # 5. Claims
            rows = sconn.execute("SELECT * FROM claims").fetchall()
            entity_ids = {r["id"] for r in pconn.execute("SELECT id FROM entities").fetchall()}
            event_ids = {r["id"] for r in pconn.execute("SELECT id FROM events").fetchall()}
            valid_claims = [
                (
                    r["id"],
                    r["claim_text"],
                    r["subject_entity_id"] if r["subject_entity_id"] in entity_ids else None,
                    r["predicate"],
                    r["object_entity_id"] if r["object_entity_id"] in entity_ids else None,
                    r["source_article_id"],
                    r["attribution"],
                    r["claim_type"],
                    r["confidence"],
                    r["event_id"] if r["event_id"] in event_ids else None,
                    r["observed_at"],
                    Jsonb(_loads(r["metadata"], {})),
                )
                for r in rows
                if r["source_article_id"] in article_ids
            ]
            cur.executemany(
                """
                INSERT INTO claims (id, claim_text, subject_entity_id, predicate, object_entity_id, source_article_id, attribution, claim_type, confidence, event_id, observed_at, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                valid_claims,
            )
            counts["claims"] = len(valid_claims)

            # 6. Conversations & Messages
            rows = sconn.execute("SELECT * FROM conversations").fetchall()
            cur.executemany(
                """
                INSERT INTO conversations (id, title, created_at, updated_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                [(r["id"], r["title"], r["created_at"], r["updated_at"]) for r in rows],
            )
            counts["conversations"] = len(rows)

            rows = sconn.execute("SELECT * FROM messages").fetchall()
            cur.executemany(
                """
                INSERT INTO messages (id, conversation_id, role, content, citations, entity_ids, event_ids, research_metadata, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["conversation_id"],
                        r["role"],
                        r["content"],
                        Jsonb(_loads(r["citations"], [])),
                        Jsonb(_loads(r["entity_ids"], [])),
                        Jsonb(_loads(r["event_ids"], [])),
                        Jsonb(_loads(r["research_metadata"], {})),
                        r["created_at"],
                    )
                    for r in rows
                ],
            )
            counts["messages"] = len(rows)

            # 7. Ingestion Jobs
            rows = sconn.execute("SELECT * FROM ingestion_jobs").fetchall()
            cur.executemany(
                """
                INSERT INTO ingestion_jobs (id, job_type, status, started_at, completed_at, trigger, articles_discovered, articles_processed, articles_skipped, articles_failed, entities_created, entities_updated, events_created, relationships_created, error_details, metadata)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
                """,
                [
                    (
                        r["id"],
                        r["job_type"],
                        r["status"],
                        r["started_at"],
                        r["completed_at"],
                        r["trigger"],
                        r["articles_discovered"],
                        r["articles_processed"],
                        r["articles_skipped"],
                        r["articles_failed"],
                        r["entities_created"],
                        r["entities_updated"],
                        r["events_created"],
                        r["relationships_created"],
                        r["error_details"],
                        Jsonb(_loads(r["metadata"], {})),
                    )
                    for r in rows
                ],
            )
            counts["ingestion_jobs"] = len(rows)

    sconn.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrate News Graph SQLite DB to PostgreSQL")
    parser.add_argument(
        "--sqlite-path",
        default=str(settings.data_dir / "driftforge.db"),
        help="Path to source SQLite database",
    )
    parser.add_argument(
        "--database-url",
        default=settings.database_url,
        help="Target PostgreSQL DATABASE_URL",
    )
    args = parser.parse_args()
    counts = migrate(Path(args.sqlite_path), args.database_url)
    print(f"Migration complete: {counts}")


if __name__ == "__main__":
    main()
