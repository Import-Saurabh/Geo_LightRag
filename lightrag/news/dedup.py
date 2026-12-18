"""Exact URL/hash deduplication and time-window wire-story near-duplicate detection."""

from __future__ import annotations

import math
import re
from difflib import SequenceMatcher
from typing import Any, Awaitable, Callable, Sequence

from lightrag.news.models import DeduplicationDecision, NewsArticle, NewsArticleRecord
from lightrag.news.sidecar import NewsSidecarStore


_TOKEN_RE = re.compile(r"[a-z0-9]{2,}")
_STOPWORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "that",
        "with",
        "from",
        "this",
        "will",
        "have",
        "has",
        "had",
        "are",
        "was",
        "were",
        "been",
        "into",
        "over",
        "after",
        "about",
        "says",
        "said",
    }
)


def _tokenize(text: str) -> list[str]:
    return [
        tok
        for tok in _TOKEN_RE.findall((text or "").lower())
        if tok not in _STOPWORDS
    ]


def _shingles(tokens: Sequence[str], size: int = 3) -> set[tuple[str, ...]]:
    if len(tokens) < size:
        return {tuple(tokens)} if tokens else set()
    return {tuple(tokens[i : i + size]) for i in range(len(tokens) - size + 1)}


def compute_title_similarity(title_a: str, title_b: str) -> float:
    """Blend SequenceMatcher ratio and token Jaccard for news headlines."""
    a_norm = " ".join(_tokenize(title_a))
    b_norm = " ".join(_tokenize(title_b))
    if not a_norm or not b_norm:
        return 0.0
    seq_ratio = SequenceMatcher(None, a_norm, b_norm).ratio()
    tokens_a = set(a_norm.split())
    tokens_b = set(b_norm.split())
    union = tokens_a | tokens_b
    jaccard = len(tokens_a & tokens_b) / len(union) if union else 0.0
    return 0.55 * seq_ratio + 0.45 * jaccard


def compute_text_similarity(text_a: str, text_b: str, *, max_tokens: int = 300) -> float:
    """Blend 2-gram shingle Jaccard and token Jaccard for wire-story near-duplicates."""
    toks_a = _tokenize(text_a)[:max_tokens]
    toks_b = _tokenize(text_b)[:max_tokens]
    if not toks_a or not toks_b:
        return 0.0
    shingles_a = _shingles(toks_a, size=2)
    shingles_b = _shingles(toks_b, size=2)
    shingle_union = shingles_a | shingles_b
    shingle_sim = len(shingles_a & shingles_b) / len(shingle_union) if shingle_union else 0.0

    set_a, set_b = set(toks_a), set(toks_b)
    token_sim = len(set_a & set_b) / len(set_a | set_b)
    return 0.65 * shingle_sim + 0.35 * token_sim


def compute_cosine_similarity(vec_a: Sequence[float], vec_b: Sequence[float]) -> float:
    """Compute cosine similarity between two equal-length vectors."""
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    dot = sum(a * b for a, b in zip(vec_a, vec_b))
    norm_a = math.sqrt(sum(a * a for a in vec_a))
    norm_b = math.sqrt(sum(b * b for b in vec_b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


class NewsDeduplicator:
    """Pre-insertion deduplicator guarding LightRAG from repeat polls and wire syndication."""

    def __init__(
        self,
        store: NewsSidecarStore,
        *,
        window_hours: int = 72,
        title_threshold: float = 0.80,
        text_threshold: float = 0.72,
        embedding_threshold: float = 0.88,
        embedding_func: Callable[[list[str]], Awaitable[Any]] | None = None,
        update_on_content_change: bool = False,
    ) -> None:
        self.store = store
        self.window_hours = window_hours
        self.title_threshold = title_threshold
        self.text_threshold = text_threshold
        self.embedding_threshold = embedding_threshold
        self.embedding_func = embedding_func
        self.update_on_content_change = update_on_content_change

    async def compute_article_embedding(
        self, article: NewsArticle
    ) -> list[float] | None:
        """Optionally embed title + lead text via LightRAG's configured embedding_func."""
        if self.embedding_func is None:
            return None
        snippet = f"{article.title}\n\n{article.body_text[:1200]}".strip()
        if not snippet:
            return None
        vectors = await self.embedding_func([snippet])
        if vectors is None or len(vectors) == 0:
            return None
        first = vectors[0]
        return [float(x) for x in first]

    def _compare_candidate(
        self,
        article: NewsArticle,
        candidate: NewsArticleRecord | NewsArticle,
        article_embedding: list[float] | None,
        candidate_embedding: list[float] | None,
    ) -> DeduplicationDecision | None:
        if article_embedding is not None and candidate_embedding is not None:
            cos_sim = compute_cosine_similarity(article_embedding, candidate_embedding)
            if cos_sim >= self.embedding_threshold:
                return DeduplicationDecision(
                    is_duplicate=True,
                    reason="near_duplicate_embedding",
                    matched_doc_id=candidate.doc_id,
                    similarity_score=cos_sim,
                )

        title_sim = compute_title_similarity(article.title, candidate.title)
        text_sim = compute_text_similarity(article.body_text, candidate.body_text)

        if text_sim >= self.text_threshold:
            return DeduplicationDecision(
                is_duplicate=True,
                reason="near_duplicate_wire_body",
                matched_doc_id=candidate.doc_id,
                similarity_score=text_sim,
            )

        if title_sim >= self.title_threshold and (
            text_sim >= 0.45 or min(len(article.body_text), len(candidate.body_text)) < 250
        ):
            return DeduplicationDecision(
                is_duplicate=True,
                reason="near_duplicate_headline",
                matched_doc_id=candidate.doc_id,
                similarity_score=title_sim,
            )

        return None

    async def check(
        self,
        article: NewsArticle,
        *,
        article_embedding: list[float] | None = None,
        in_flight_articles: Sequence[tuple[NewsArticle, list[float] | None]] = (),
    ) -> tuple[DeduplicationDecision, list[float] | None]:
        """Check exact doc_id/URL/hash and recent-window near-duplicates before insert()."""
        existing = await self.store.get_by_doc_id(article.doc_id)
        if existing is None and article.canonical_url:
            existing = await self.store.get_by_canonical_url(article.canonical_url)

        if existing is not None:
            if existing.content_hash == article.content_hash and existing.lightrag_status in (
                "indexed",
                "pending",
            ):
                return (
                    DeduplicationDecision(
                        is_duplicate=True,
                        reason="exact_url_and_hash",
                        matched_doc_id=existing.doc_id,
                        similarity_score=1.0,
                    ),
                    article_embedding,
                )
            if existing.lightrag_status in ("indexed", "pending"):
                if self.update_on_content_change:
                    return (
                        DeduplicationDecision(
                            is_duplicate=False,
                            reason="updated_article_content",
                            matched_doc_id=existing.doc_id,
                            similarity_score=1.0,
                            is_update=True,
                        ),
                        article_embedding,
                    )
                return (
                    DeduplicationDecision(
                        is_duplicate=True,
                        reason="exact_canonical_url",
                        matched_doc_id=existing.doc_id,
                        similarity_score=1.0,
                    ),
                    article_embedding,
                )

        same_hash = await self.store.find_by_content_hash(article.content_hash)
        if same_hash is not None:
            return (
                DeduplicationDecision(
                    is_duplicate=True,
                    reason="exact_content_hash",
                    matched_doc_id=same_hash.doc_id,
                    similarity_score=1.0,
                ),
                article_embedding,
            )

        if article_embedding is None and self.embedding_func is not None:
            article_embedding = await self.compute_article_embedding(article)

        # Check in-batch items first to catch simultaneous wire pickups
        for seen_article, seen_emb in in_flight_articles:
            if seen_article.doc_id == article.doc_id or seen_article.content_hash == article.content_hash:
                return (
                    DeduplicationDecision(
                        is_duplicate=True,
                        reason="batch_exact_duplicate",
                        matched_doc_id=seen_article.doc_id,
                        similarity_score=1.0,
                    ),
                    article_embedding,
                )
            decision = self._compare_candidate(
                article, seen_article, article_embedding, seen_emb
            )
            if decision is not None:
                return decision, article_embedding

        candidates = await self.store.get_recent_articles(
            article.published_at, window_hours=self.window_hours
        )
        for candidate in candidates:
            decision = self._compare_candidate(
                article, candidate, article_embedding, candidate.embedding
            )
            if decision is not None:
                return decision, article_embedding

        return (
            DeduplicationDecision(is_duplicate=False, reason="unique"),
            article_embedding,
        )
