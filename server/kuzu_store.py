"""Embedded Kùzu graph database engine providing sub-millisecond Cypher multi-hop traversals."""
from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import Any, Optional

import kuzu

from server.config import settings

logger = logging.getLogger(__name__)

_local = threading.local()
_kuzu_db_instance: Optional[kuzu.Database] = None
_init_lock = threading.Lock()
_write_lock = threading.Lock()


class KuzuGraphEngine:
    """Embedded in-memory/columnar graph store accelerated by Kùzu."""

    @classmethod
    def get_database(cls, db_path: Optional[Path | str] = None) -> kuzu.Database:
        """Get or initialize the shared Kùzu Database instance."""
        global _kuzu_db_instance
        if _kuzu_db_instance is None:
            with _init_lock:
                if _kuzu_db_instance is None:
                    target_path = Path(db_path or settings.kuzu_db_path)
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    cls._init_database(target_path)
        return _kuzu_db_instance

    @classmethod
    def _init_database(cls, target_path: Path) -> None:
        global _kuzu_db_instance
        path_str = str(target_path)
        _kuzu_db_instance = kuzu.Database(path_str)
        conn = kuzu.Connection(_kuzu_db_instance)

        try:
            conn.execute(
                "CREATE NODE TABLE Entity(id STRING, canonical_name STRING, entity_type STRING, description STRING, PRIMARY KEY (id))"
            )
        except Exception:
            pass

        try:
            conn.execute(
                "CREATE REL TABLE RelatesTo(FROM Entity TO Entity, relationship_type STRING, description STRING)"
            )
        except Exception:
            pass

    @classmethod
    def get_connection(cls) -> kuzu.Connection:
        """Return a thread-local Kùzu Connection."""
        db = cls.get_database()
        if not hasattr(_local, "kuzu_conn") or _local.kuzu_conn is None:
            _local.kuzu_conn = kuzu.Connection(db)
        return _local.kuzu_conn

    @classmethod
    def reset(cls, target_path: Optional[Path | str] = None) -> None:
        """Reset the singleton instance (primarily for tests)."""
        global _kuzu_db_instance
        with _init_lock:
            _kuzu_db_instance = None
            if hasattr(_local, "kuzu_conn"):
                _local.kuzu_conn = None
        if target_path:
            cls.get_database(target_path)

    @classmethod
    def upsert_entity(
        cls,
        entity_id: str,
        canonical_name: str,
        entity_type: str = "concept",
        description: str = "",
    ) -> None:
        """Insert or update an entity node in Kùzu."""
        cls.upsert_entities_batch([
            {
                "entity_id": entity_id,
                "canonical_name": canonical_name,
                "entity_type": entity_type,
                "description": description,
            }
        ])

    @classmethod
    def upsert_entities_batch(cls, entities: list[dict[str, str]]) -> None:
        """Batch-upsert entity nodes in Kùzu using UNWIND."""
        if not entities:
            return
        rows = [
            {
                "id": str(e["entity_id"]),
                "name": str(e.get("canonical_name") or e["entity_id"]),
                "type": str(e.get("entity_type") or "concept"),
                "description": str(e.get("description") or ""),
            }
            for e in entities
            if e.get("entity_id")
        ]
        if not rows:
            return
        cypher = """
        UNWIND $rows AS row
        MERGE (e:Entity {id: row.id})
        ON CREATE SET e.canonical_name = row.name, e.entity_type = row.type, e.description = row.description
        ON MATCH SET e.canonical_name = row.name, e.entity_type = row.type, e.description = row.description
        """
        with _write_lock:
            try:
                conn = cls.get_connection()
                conn.execute(cypher, {"rows": rows})
            except Exception as e:
                logger.warning(f"[KuzuGraphEngine] Batch entity upsert error: {e}")

    @classmethod
    def upsert_relationship(
        cls,
        source_id: str,
        target_id: str,
        relationship_type: str = "RELATED_TO",
        description: str = "",
    ) -> None:
        """Insert or update a relationship edge in Kùzu."""
        if not source_id or not target_id or source_id == target_id:
            return
        cls.upsert_relationships_batch([
            {
                "source_id": source_id,
                "target_id": target_id,
                "relationship_type": relationship_type,
                "description": description,
            }
        ])

    @classmethod
    def upsert_relationships_batch(cls, relationships: list[dict[str, str]]) -> None:
        """Batch-upsert relationship edges in Kùzu using UNWIND."""
        valid = [
            {
                "s": str(r["source_id"]),
                "t": str(r["target_id"]),
                "rtype": str(r.get("relationship_type") or "RELATED_TO").upper(),
                "description": str(r.get("description") or ""),
            }
            for r in relationships
            if r.get("source_id") and r.get("target_id") and r["source_id"] != r["target_id"]
        ]
        if not valid:
            return
        endpoint_ids = sorted({r["s"] for r in valid} | {r["t"] for r in valid})
        with _write_lock:
            try:
                conn = cls.get_connection()
                conn.execute(
                    """
                    UNWIND $ids AS eid
                    MERGE (e:Entity {id: eid})
                    ON CREATE SET e.canonical_name = eid, e.entity_type = 'concept', e.description = ''
                    """,
                    {"ids": endpoint_ids},
                )
                conn.execute(
                    """
                    UNWIND $rows AS row
                    MATCH (a:Entity {id: row.s}), (b:Entity {id: row.t})
                    MERGE (a)-[r:RelatesTo {relationship_type: row.rtype}]->(b)
                    ON CREATE SET r.description = row.description
                    ON MATCH SET r.description = row.description
                    """,
                    {"rows": valid},
                )
            except Exception as e:
                logger.warning(f"[KuzuGraphEngine] Batch relationship upsert error: {e}")

    @classmethod
    def get_subgraph(cls, entity_ids: list[str], max_hops: int = 1, max_nodes: int = 80) -> dict[str, list]:
        """Perform vectorized neighborhood traversal in Kùzu with bounded node expansion."""
        if not entity_ids:
            return {"nodes": [], "links": []}

        safe_hops = min(max(1, int(max_hops)), 3)
        conn = cls.get_connection()

        nodes_map: dict[str, dict[str, str]] = {}
        target_entity_ids = [str(eid) for eid in entity_ids if eid]

        for eid in target_entity_ids:
            try:
                res = conn.execute(
                    "MATCH (e:Entity {id: $id}) RETURN e.id, e.canonical_name, e.entity_type, e.description",
                    {"id": eid},
                )
                if res.has_next():
                    row = res.get_next()
                    nodes_map[row[0]] = {
                        "id": row[0],
                        "label": row[1] or row[0],
                        "type": row[2] or "concept",
                        "description": row[3] or "",
                    }
            except Exception:
                pass

        # Expand 1-hop neighbors first so direct connections are never crowded out by 2-hop hubs
        per_seed_limit = max(12, max_nodes // max(1, len(target_entity_ids)))
        for hop in range(1, safe_hops + 1):
            if len(nodes_map) >= max_nodes:
                break
            for eid in target_entity_ids:
                if len(nodes_map) >= max_nodes:
                    break
                try:
                    query = f"""
                    MATCH (a:Entity {{id: $id}})-[r:RelatesTo*{hop}..{hop}]-(b:Entity)
                    RETURN DISTINCT b.id, b.canonical_name, b.entity_type, b.description
                    LIMIT $lim
                    """
                    res = conn.execute(query, {"id": eid, "lim": per_seed_limit})
                    while res.has_next() and len(nodes_map) < max_nodes:
                        row = res.get_next()
                        if row[0] not in nodes_map:
                            nodes_map[row[0]] = {
                                "id": row[0],
                                "label": row[1] or row[0],
                                "type": row[2] or "concept",
                                "description": row[3] or "",
                            }
                except Exception as e:
                    logger.warning(f"[KuzuGraphEngine] Traversal error for {eid}: {e}")

        all_node_ids = list(nodes_map.keys())
        if not all_node_ids:
            return {"nodes": [], "links": []}

        links: list[dict[str, str]] = []
        try:
            rel_query = """
            MATCH (a:Entity)-[r:RelatesTo]->(b:Entity)
            WHERE a.id IN $node_ids AND b.id IN $node_ids
            RETURN a.id, b.id, r.relationship_type, r.description
            """
            res = conn.execute(rel_query, {"node_ids": all_node_ids})
            seen_edges = set()
            while res.has_next():
                row = res.get_next()
                s, t, rtype, desc = row[0], row[1], row[2], row[3]
                edge_key = (s, t, rtype)
                if edge_key not in seen_edges:
                    seen_edges.add(edge_key)
                    links.append({
                        "source": s,
                        "target": t,
                        "type": rtype,
                        "description": desc or "",
                    })
        except Exception as e:
            logger.warning(f"[KuzuGraphEngine] Edge retrieval error: {e}")

        return {
            "nodes": list(nodes_map.values()),
            "links": links,
        }

    @classmethod
    def sync_from_postgres(cls, conn: Any) -> None:
        """Synchronize entities and relationships from PostgreSQL into Kùzu incrementally."""
        try:
            k_conn = cls.get_connection()
            pg_ent_count = conn.execute("SELECT COUNT(*) AS cnt FROM entities").fetchone()["cnt"]
            pg_rel_count = conn.execute("SELECT COUNT(*) AS cnt FROM relationships").fetchone()["cnt"]

            existing_ent_count = 0
            existing_rel_count = 0
            try:
                res_e = k_conn.execute("MATCH (e:Entity) RETURN COUNT(e)")
                if res_e.has_next():
                    existing_ent_count = int(res_e.get_next()[0])
                res_r = k_conn.execute("MATCH ()-[r:RelatesTo]->() RETURN COUNT(r)")
                if res_r.has_next():
                    existing_rel_count = int(res_r.get_next()[0])
            except Exception:
                pass

            if existing_ent_count >= pg_ent_count and existing_rel_count >= pg_rel_count and pg_ent_count > 0:
                logger.info(
                    f"[KuzuGraphEngine] Kùzu in sync ({existing_ent_count} entities, {existing_rel_count} rels)."
                )
                return

            entity_rows = conn.execute(
                "SELECT id, canonical_name, entity_type, description FROM entities"
            ).fetchall()
            cls.upsert_entities_batch(
                [
                    {
                        "entity_id": r["id"],
                        "canonical_name": r["canonical_name"],
                        "entity_type": r["entity_type"],
                        "description": r["description"] or "",
                    }
                    for r in entity_rows
                ]
            )

            rel_rows = conn.execute(
                "SELECT source_id, target_id, relationship_type, description FROM relationships"
            ).fetchall()
            cls.upsert_relationships_batch(
                [
                    {
                        "source_id": r["source_id"],
                        "target_id": r["target_id"],
                        "relationship_type": r["relationship_type"],
                        "description": r["description"] or "",
                    }
                    for r in rel_rows
                ]
            )
            logger.info(
                f"[KuzuGraphEngine] Synchronized {len(entity_rows)} entities and {len(rel_rows)} relationships from PostgreSQL."
            )
        except Exception as e:
            logger.warning(f"[KuzuGraphEngine] Sync from PostgreSQL failed: {e}")
