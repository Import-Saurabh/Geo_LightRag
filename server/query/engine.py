"""Master query engine coordinating graph retrieval, query caching, fresh research, and synthesis."""
from __future__ import annotations

import hashlib
import re
import uuid
from typing import Any

from server.database import GraphStore
from server.models import Citation, Message, QueryRequest, QueryResponse, utc_now_iso
from server.query.researcher import QueryResearcher
from server.query.retriever import GraphRetriever
from server.query.synthesizer import AnswerSynthesizer


def _merge_unique_dicts(primary: list[dict], secondary: list[dict], key: str = "id", limit: int = 12) -> list[dict]:
    seen = {item.get(key) for item in primary if item.get(key)}
    merged = list(primary)
    for item in secondary:
        val = item.get(key)
        if val and val not in seen:
            seen.add(val)
            merged.append(item)
        elif not val:
            merged.append(item)
        if len(merged) >= limit:
            break
    return merged[:limit]


class QueryEngine:
    """Coordinates end-to-end question answering grounded in graph context and fresh news research."""

    def __init__(self):
        self.retriever = GraphRetriever()
        self.researcher = QueryResearcher()
        self.synthesizer = AnswerSynthesizer()

    @staticmethod
    def _build_cache_key(question: str, graph_ts: str) -> str:
        norm_q = re.sub(r"\s+", " ", question.strip().lower())
        return hashlib.sha256(f"{norm_q}|{graph_ts}".encode("utf-8")).hexdigest()

    def answer_question(self, req: QueryRequest) -> QueryResponse:
        question = req.question.strip()
        conv_id = req.conversation_id or str(uuid.uuid4())

        conv = GraphStore.get_conversation(conv_id)
        if not conv:
            GraphStore.create_conversation(conv_id, title=question[:50])
            conv_history = []
        else:
            conv_history = conv.get("messages", [])

        user_msg_id = str(uuid.uuid4())
        user_msg = Message(
            id=user_msg_id,
            conversation_id=conv_id,
            role="user",
            content=question,
            created_at=utc_now_iso(),
        )

        # Check PostgreSQL query cache for single-turn / non-forced queries
        can_use_cache = not req.force_research and len(conv_history) == 0
        cache_key = ""
        if can_use_cache:
            latest_ts = GraphStore.get_latest_graph_timestamp()
            cache_key = self._build_cache_key(question, latest_ts)
            cached = GraphStore.get_cached_query(cache_key)
            if cached:
                asst_msg_id = str(uuid.uuid4())
                cached_meta = {**cached.get("research_metadata", {}), "cache_hit": True}
                citations = [Citation(**c) for c in cached.get("citations", [])]
                asst_msg = Message(
                    id=asst_msg_id,
                    conversation_id=conv_id,
                    role="assistant",
                    content=cached["answer"],
                    citations=[c.model_dump() for c in citations],
                    entity_ids=cached.get("entity_ids", []),
                    event_ids=cached.get("event_ids", []),
                    research_metadata=cached_meta,
                    created_at=utc_now_iso(),
                )
                GraphStore.save_turn_messages(user_msg, asst_msg)
                return QueryResponse(
                    answer=cached["answer"],
                    citations=citations,
                    entity_ids=cached.get("entity_ids", []),
                    event_ids=cached.get("event_ids", []),
                    research_metadata=cached_meta,
                    conversation_id=conv_id,
                    message_id=asst_msg_id,
                )

        # 1. Identify candidate entities + keyword-matched graph evidence (events/claims/articles)
        entities = self.retriever.identify_entities_in_text(question)
        keywords = self.retriever.extract_topic_keywords(question)
        evidence = self.retriever.search_graph_evidence(keywords, limit=8) if keywords else {
            "events": [], "claims": [], "articles": [], "entity_ids": []
        }

        if not entities and evidence.get("entity_ids"):
            fetched = GraphStore.get_entities_by_ids(evidence["entity_ids"])
            entities = [fetched[eid] for eid in evidence["entity_ids"] if eid in fetched]

        has_evidence = bool(evidence.get("events") or evidence.get("claims") or evidence.get("articles"))

        # 2. Assess if fresh news research is required
        should_research, reason = self.researcher.should_trigger_research(
            question,
            entities,
            force=req.force_research,
            has_evidence=has_evidence,
        )

        research_meta: dict[str, Any] = {"research_triggered": False, "reason": reason, "cache_hit": False}
        if should_research:
            print(f"[QueryEngine] Triggering fresh research. Reason: {reason}")
            research_meta = self.researcher.perform_research(question, entities)
            research_meta["cache_hit"] = False
            refreshed_entities = self.retriever.identify_entities_in_text(question)
            if refreshed_entities:
                entities = _merge_unique_dicts(entities, refreshed_entities, key="id", limit=15)
            elif research_meta.get("discovered_entity_ids"):
                fetched = GraphStore.get_entities_by_ids(research_meta["discovered_entity_ids"][:10])
                entities = _merge_unique_dicts(entities, list(fetched.values()), key="id", limit=15)
            if keywords:
                evidence = self.retriever.search_graph_evidence(keywords, limit=8)

        # 3. Fallback to top entities + latest articles only if both entity & FTS lookups are empty
        if not entities:
            entities = GraphStore.get_top_entities(limit=10)

        entity_ids = [e["id"] for e in entities]
        seed_entity_ids = list(entity_ids)

        # 4. Retrieve bounded, relevance-ranked graph context: subgraphs, events, claims, and articles
        subgraph = self.retriever.get_multi_hop_context(
            entity_ids,
            max_hops=2,
            seed_entity_ids=seed_entity_ids,
        )
        events = _merge_unique_dicts(
            evidence.get("events", []),
            self.retriever.get_events_for_entities(entity_ids, limit=8),
            key="id",
            limit=8,
        )
        claims = _merge_unique_dicts(
            evidence.get("claims", []),
            self.retriever.get_claims_and_evidence(entity_ids, limit=12),
            key="id",
            limit=12,
        )
        articles = _merge_unique_dicts(
            evidence.get("articles", []),
            self.retriever.get_recent_articles_for_entities(entity_ids, limit=8),
            key="url",
            limit=10,
        )
        if research_meta.get("articles"):
            articles = _merge_unique_dicts(articles, research_meta["articles"], key="url", limit=10)

        # 5. Synthesize evidence-backed response (user msg NOT committed until synthesis succeeds)
        answer, citations, ref_entity_ids, ref_event_ids = self.synthesizer.synthesize(
            question=question,
            entities=entities,
            subgraph=subgraph,
            events=events,
            claims=claims,
            articles=articles,
            conversation_history=conv_history,
            seed_entity_ids=seed_entity_ids,
        )

        # 6. Persist both user & assistant messages atomically
        asst_msg_id = str(uuid.uuid4())
        asst_msg = Message(
            id=asst_msg_id,
            conversation_id=conv_id,
            role="assistant",
            content=answer,
            citations=[c.model_dump() for c in citations],
            entity_ids=ref_entity_ids,
            event_ids=ref_event_ids,
            research_metadata=research_meta,
            created_at=utc_now_iso(),
        )
        GraphStore.save_turn_messages(user_msg, asst_msg)

        if can_use_cache and cache_key:
            GraphStore.set_cached_query(
                cache_key=cache_key,
                answer=answer,
                citations=[c.model_dump() for c in citations],
                entity_ids=ref_entity_ids,
                event_ids=ref_event_ids,
                research_metadata=research_meta,
            )

        return QueryResponse(
            answer=answer,
            citations=citations,
            entity_ids=ref_entity_ids,
            event_ids=ref_event_ids,
            research_metadata=research_meta,
            conversation_id=conv_id,
            message_id=asst_msg_id,
        )
