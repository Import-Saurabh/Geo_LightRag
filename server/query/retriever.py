"""Graph retrieval module for structured queries, multi-hop reasoning, and evidence lookup."""
from __future__ import annotations

import re
from typing import Any, Optional

from server.database import GraphStore
from server.ingestion.resolver import CANONICAL_ENTITY_ALIASES, canonicalize_slug, slugify

QUERY_STOP_WORDS = {
    "a", "an", "and", "are", "as", "at", "be", "between", "by", "can", "could",
    "current", "currently", "describe", "detail", "details", "development", "developments",
    "did", "do", "does", "explain", "for", "from", "give", "had", "happened", "happening",
    "has", "have", "how", "in", "into", "involving", "is", "it", "its", "latest",
    "major", "me", "news", "now", "of", "on", "ongoing", "or", "overview", "recent",
    "recently", "regarding", "related", "report", "reports", "said", "show", "situation",
    "status", "summarize", "summary", "tell", "that", "the", "their", "them", "there",
    "these", "this", "those", "to", "today", "update", "updates", "was", "were",
    "what", "whats", "when", "where", "which", "who", "why", "will", "with", "would",
    "yesterday",
}

SHORT_GEOPOLITICAL_TOKENS = {"us", "uk", "un", "eu", "ai", "rf"}


class GraphRetriever:
    """Retrieves structured graph context, multi-hop relationships, and supporting evidence."""

    @staticmethod
    def extract_topic_keywords(text: str) -> list[str]:
        """Extract meaningful non-stop-word keywords from a user query, preserving 2-letter acronyms."""
        raw_tokens = re.findall(r"[A-Za-z0-9][A-Za-z0-9'.-]*", text or "")
        keywords: list[str] = []
        seen: set[str] = set()
        for tok in raw_tokens:
            clean = tok.strip("'.-\"").replace("'s", "")
            low = clean.lower()
            if not clean:
                continue
            if low in QUERY_STOP_WORDS:
                continue
            if len(clean) < 3 and low not in SHORT_GEOPOLITICAL_TOKENS:
                continue
            if low not in seen:
                seen.add(low)
                keywords.append(clean)
        return keywords

    @staticmethod
    def identify_entities_in_text(text: str) -> list[dict]:
        """Identify candidate entities from text using canonical aliases, clean n-grams, and ranked FTS."""
        raw_tokens = re.findall(r"[A-Za-z0-9][A-Za-z0-9'.-]*", text or "")
        tokens: list[str] = []
        for tok in raw_tokens:
            clean = tok.strip("'.-\"").replace("'s", "")
            if clean:
                tokens.append(clean)

        candidates: list[str] = []
        seen: set[str] = set()

        def _add_candidate(phrase: str) -> None:
            p = phrase.strip()
            if not p:
                return
            low = p.lower()
            if low not in seen:
                seen.add(low)
                candidates.append(p)

        # 1. Exact canonical alias mappings first (e.g. US -> united-states, EU -> european-union)
        for tok in tokens:
            low = tok.lower()
            if low in QUERY_STOP_WORDS:
                continue
            slug = slugify(tok)
            if slug in CANONICAL_ENTITY_ALIASES:
                canon = canonicalize_slug(slug)
                _add_candidate(canon)
                _add_candidate(canon.replace("-", " "))

        # 2. Single content keywords (prioritized so they are never truncated behind 3-grams)
        for tok in tokens:
            low = tok.lower()
            if low in QUERY_STOP_WORDS:
                continue
            if len(tok) >= 3 or low in SHORT_GEOPOLITICAL_TOKENS:
                _add_candidate(tok)

        # 3. Clean 2-gram and 3-gram phrases built only from contiguous non-stop-word tokens
        n = len(tokens)
        for length in (2, 3):
            for i in range(n - length + 1):
                window = tokens[i : i + length]
                if any(w.lower() in QUERY_STOP_WORDS for w in window):
                    continue
                phrase = " ".join(window)
                _add_candidate(phrase)
                slug = slugify(phrase)
                if slug in CANONICAL_ENTITY_ALIASES:
                    canon = canonicalize_slug(slug)
                    _add_candidate(canon)
                    _add_candidate(canon.replace("-", " "))

        if not candidates:
            return []

        return GraphStore.search_entities_batch(candidates[:25], limit=15)

    @staticmethod
    def search_graph_evidence(keywords: list[str], limit: int = 8) -> dict[str, Any]:
        """Search events, claims, and articles directly by keywords."""
        return GraphStore.search_graph_evidence_by_text(keywords, limit=limit)

    @staticmethod
    def get_multi_hop_context(
        entity_ids: list[str],
        max_hops: int = 2,
        seed_entity_ids: Optional[list[str]] = None,
    ) -> dict:
        """Perform bounded multi-hop traversal and rank edges by direct relevance to query seeds."""
        effective_hops = 1 if len(entity_ids) >= 3 else max_hops
        subgraph = GraphStore.get_subgraph(entity_ids, max_hops=effective_hops)
        seeds = set(seed_entity_ids or entity_ids)
        links = list(subgraph.get("links") or [])
        if links and seeds:
            links.sort(
                key=lambda l: (
                    (1 if l.get("source") in seeds else 0) + (1 if l.get("target") in seeds else 0),
                    1 if (l.get("description") or "").strip() else 0,
                ),
                reverse=True,
            )
            subgraph["links"] = links
        return subgraph

    @staticmethod
    def get_events_for_entities(entity_ids: list[str], limit: int = 10) -> list[dict]:
        """Find events involving the target entities."""
        return GraphStore.get_events_for_entities(entity_ids, limit=limit)

    @staticmethod
    def get_claims_and_evidence(entity_ids: list[str], limit: int = 15) -> list[dict]:
        """Retrieve factual claims and supporting articles for the entities."""
        return GraphStore.get_claims_and_evidence(entity_ids, limit=limit)

    @staticmethod
    def get_recent_articles_for_entities(entity_ids: list[str], limit: int = 10) -> list[dict]:
        """Retrieve recent articles associated with these entities through claims or relationships."""
        return GraphStore.get_recent_articles_for_entities(entity_ids, limit=limit)
