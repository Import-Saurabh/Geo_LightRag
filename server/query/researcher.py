"""Query-triggered fresh news research engine."""
from __future__ import annotations

import html as html_lib
import re
from datetime import datetime, timezone
from typing import Any, Optional

from server.config import settings
from server.database import GraphStore
from server.ingestion.extractor import LLMExtractor
from server.ingestion.sources import RSSConnector, scrape_articles_parallel
from server.ingestion.writer import GraphWriter
from server.models import Article
from server.query.retriever import GraphRetriever

_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_html_text(raw: Optional[str]) -> str:
    if not raw:
        return ""
    stripped = _HTML_TAG_RE.sub(" ", raw)
    return re.sub(r"\s+", " ", html_lib.unescape(stripped)).strip()


class QueryResearcher:
    """Discovers fresh news and expands graph evidence when a user query requires it."""

    def __init__(self):
        self.sources = RSSConnector()
        self.extractor = LLMExtractor(priority=0)
        self.writer = GraphWriter()

    def should_trigger_research(
        self,
        question: str,
        matched_entities: list[dict],
        force: bool = False,
        has_evidence: bool = False,
    ) -> tuple[bool, str]:
        """Determine whether fresh news research is necessary."""
        if force:
            return True, "User requested forced live news research."

        if matched_entities:
            return False, "Existing knowledge graph context is available."

        if has_evidence:
            return False, "Matching graph events, claims, or articles are available."

        keywords = GraphRetriever.extract_topic_keywords(question)
        if not keywords:
            return False, "General overview query served from latest local knowledge graph."

        return True, "No matching local graph evidence found; discovering from news wire."

    def perform_research(
        self,
        question: str,
        matched_entities: list[dict],
    ) -> dict[str, Any]:
        """Execute targeted fresh news research for the given query without blocking on disk snapshots."""
        keywords = [
            (ent.get("canonical_name") or ent.get("label") or ent.get("id", "")).lower()
            for ent in matched_entities
            if (ent.get("canonical_name") or ent.get("label") or ent.get("id"))
        ]
        topic_tokens = GraphRetriever.extract_topic_keywords(question)
        prop_nouns = [
            pn for pn in re.findall(r"\b[A-Z][a-z]+(?:\s+[A-Z][a-z]+)*\b", question)
            if GraphRetriever.extract_topic_keywords(pn)
        ]

        search_queries: list[str] = []
        if prop_nouns:
            search_queries.append(" ".join(prop_nouns[:3]))
        if topic_tokens:
            search_queries.append(" ".join(topic_tokens[:5]))

        search_queries = list(dict.fromkeys(q.strip() for q in search_queries if q.strip()))[:2]
        print(f"[QueryResearcher] Topic search queries: {search_queries}, keywords: {keywords}")

        topic_articles: list[Article] = []
        for sq in search_queries:
            topic_articles.extend(self.sources.search_topic_articles(sq, max_articles=4))

        if not topic_articles:
            all_articles = self.sources.discover_articles(max_per_feed=2)
        else:
            all_articles = topic_articles

        seen_urls: set[str] = set()
        deduped_articles: list[Article] = []
        for a in all_articles:
            if a.url not in seen_urls:
                seen_urls.add(a.url)
                a.summary = _clean_html_text(a.summary)
                a.content_excerpt = _clean_html_text(a.content_excerpt) or a.summary or a.headline
                deduped_articles.append(a)

        relevant_articles: list[Article] = []
        match_terms = set(keywords) | {t.lower() for t in topic_tokens}
        for art in deduped_articles:
            if art.feed_source and art.feed_source.startswith("topic_search:"):
                relevant_articles.append(art)
            elif match_terms:
                text = f"{art.headline or ''} {art.summary or ''}".lower()
                if any(kw in text for kw in match_terms):
                    relevant_articles.append(art)

        if not relevant_articles:
            relevant_articles = deduped_articles[:4]
        else:
            relevant_articles = relevant_articles[:4]

        # Cap live extraction to top 2 unseen articles for interactive latency
        new_articles = [a for a in relevant_articles if not GraphStore.article_extracted_by_url(a.url)][:2]
        print(f"[QueryResearcher] Found {len(relevant_articles)} relevant articles ({len(new_articles)} new).")

        entities_created = 0
        relationships_created = 0
        discovered_entity_ids: list[str] = []

        if new_articles:
            if GraphStore.is_ingestion_paused(auto_resume=True):
                print("[QueryResearcher] Ingestion is paused due to LLM API rate limit; skipping live LLM extraction.")
            else:
                try:
                    new_articles = scrape_articles_parallel(
                        new_articles,
                        max_workers=len(new_articles),
                        timeout=2.5,
                        max_chars=getattr(settings, "max_article_text_chars", 2400),
                    )
                    extracted = self.extractor.extract(new_articles)
                    if extracted.get("paused"):
                        print(f"[QueryResearcher] LLM API limit hit during live research: {extracted.get('pause_reason')}")
                    else:
                        discovered_entity_ids = [
                            str(e.get("id")) for e in (extracted.get("entities") or []) if e.get("id")
                        ]
                        stats = self.writer.persist_extraction(
                            new_articles,
                            extracted,
                            export_snapshot=False,
                        )
                        GraphWriter.mark_snapshot_dirty()
                        entities_created = stats.get("entities_created", 0)
                        relationships_created = stats.get("relationships_created", 0)
                except Exception as e:
                    print(f"[QueryResearcher] Extraction failed during research: {e}")

        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        return {
            "research_triggered": True,
            "sources_searched": len(settings.rss_feeds),
            "articles_found": len(relevant_articles),
            "articles_new": len(new_articles),
            "entities_created": entities_created,
            "relationships_created": relationships_created,
            "discovered_entity_ids": discovered_entity_ids,
            "reporting_period": f"Current reporting as of {today_str}",
            "limitations": [] if len(relevant_articles) > 0 else ["No new matching wire articles found for specific topic"],
            "articles": [
                {
                    "id": a.id,
                    "headline": a.headline,
                    "publisher": a.publisher or a.feed_source or "News Wire",
                    "url": a.url,
                    "published_at": (a.published_at.isoformat() if hasattr(a.published_at, "isoformat") else str(a.published_at)) if a.published_at else None,
                    "summary": a.summary,
                }
                for a in relevant_articles
            ],
        }
