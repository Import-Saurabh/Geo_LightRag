"""Environment-driven LLM and embedding provider wiring with RPM rate limiting."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from pathlib import Path
from typing import Any, Callable

from dotenv import load_dotenv

from lightrag.news.rate_limit import AsyncRPMLimiter
from lightrag.utils import EmbeddingFunc


DEFAULT_NVIDIA_BASE_URL = "https://integrate.api.nvidia.com/v1"
DEFAULT_NVIDIA_LLM_MODEL = "minimaxai/minimax-m3.1-flash"
DEFAULT_NVIDIA_EMBED_MODEL = "nvidia/nemotron-3.5-embed-1b"
DEFAULT_NVIDIA_EMBED_DIM = 2048
_EXCLUDED_NER_TYPES: frozenset[str] = frozenset({"date", "unknown", "unknow", ""})
_NEWS_DOC_ID_RE = re.compile(r"\bnews-[0-9a-f]{24}\b")


def _lookup_sidecar_links_sync(
    doc_ids: list[str], sidecar_dsn: str
) -> dict[str, tuple[str, str, str, str]]:
    """Fast read-only lookup of article title/url/source/date from SQLite sidecar."""
    if not doc_ids:
        return {}
    raw = (sidecar_dsn or "").strip()
    if raw.startswith(("postgresql://", "postgres://")):
        return {}
    if raw.startswith("sqlite:///"):
        raw = raw[len("sqlite:///") :]
    db_path = Path(raw or "./rag_storage/news_sidecar.db")
    if not db_path.is_file():
        return {}
    try:
        conn = sqlite3.connect(str(db_path), timeout=2.0)
        try:
            placeholders = ", ".join("?" for _ in doc_ids)
            rows = conn.execute(
                f"SELECT doc_id, title, canonical_url, url, source_name, published_at "
                f"FROM news_articles WHERE doc_id IN ({placeholders})",
                doc_ids,
            ).fetchall()
            return {
                r[0]: (r[1] or "", r[2] or r[3] or "", r[4] or "", r[5] or "")
                for r in rows
            }
        finally:
            conn.close()
    except Exception:
        return {}


def enrich_reference_list_prompt(system_prompt: str, sidecar_dsn: str) -> str:
    """Attach clickable news article URLs and headlines to Reference Document List entries."""
    if not system_prompt or "Reference Document List" not in system_prompt:
        return system_prompt
    doc_ids = list(dict.fromkeys(_NEWS_DOC_ID_RE.findall(system_prompt)))
    if not doc_ids:
        return system_prompt
    links = _lookup_sidecar_links_sync(doc_ids, sidecar_dsn)
    if not links:
        return system_prompt

    updated = system_prompt
    for doc_id, (title, url, source_name, published_at) in links.items():
        if not url:
            continue
        safe_title = title.replace("[", "").replace("]", "").strip() or doc_id
        date_short = published_at[:10] if published_at else ""
        meta = f"{source_name}, {date_short}".strip(", ")
        label = f"{safe_title} ({meta})" if meta else safe_title
        updated = updated.replace(doc_id, f"{doc_id} — [{label}]({url})")

    if "### References" in updated and "clickable markdown link" not in updated:
        updated = updated.replace(
            "### References",
            "### References (include each entry's clickable markdown link `[Title](url)` beside its `[n]` citation)",
            1,
        )
    return updated


def _extract_entity_names_from_text(
    raw_text: str,
    *,
    is_json: bool,
    tuple_delimiter: str = "<|#|>",
) -> set[str]:
    names: set[str] = set()
    if not raw_text:
        return names
    if is_json:
        try:
            payload = json.loads(raw_text)
        except Exception:
            return names
        if isinstance(payload, dict):
            for ent in payload.get("entities") or []:
                if isinstance(ent, dict) and ent.get("name"):
                    etype = str(ent.get("type") or "").strip().lower()
                    if etype not in _EXCLUDED_NER_TYPES:
                        names.add(str(ent["name"]).strip().lower())
        return names

    for line in raw_text.splitlines():
        parts = line.split(tuple_delimiter)
        if len(parts) >= 4 and parts[0].strip().lower() == "entity":
            etype = parts[2].strip().lower()
            if etype not in _EXCLUDED_NER_TYPES and parts[1].strip():
                names.add(parts[1].strip().lower())
    return names


def filter_news_ner_output(
    raw_output: str,
    *,
    is_json: bool,
    prior_entity_names: set[str] | None = None,
    tuple_delimiter: str = "<|#|>",
) -> str:
    """Strip excluded ``Date``/``Unknown`` entities and dangling-endpoint relations.

    Removing dangling relations (whose ``source`` or ``target`` was not extracted
    as an entity) prevents LightRAG from creating ``UNKNOWN`` placeholder nodes.
    """
    if not isinstance(raw_output, str) or not raw_output.strip():
        return raw_output

    known_prior = {n.strip().lower() for n in (prior_entity_names or set()) if n.strip()}

    if is_json:
        candidate = raw_output.strip()
        if candidate.startswith("```"):
            lines = candidate.splitlines()
            if len(lines) >= 2 and lines[-1].strip().startswith("```"):
                candidate = "\n".join(lines[1:-1]).strip()
        try:
            payload = json.loads(candidate)
        except Exception:
            return raw_output
        if not isinstance(payload, dict):
            return raw_output

        kept_entities: list[dict[str, Any]] = []
        kept_names: set[str] = set(known_prior)
        for ent in payload.get("entities") or []:
            if not isinstance(ent, dict):
                continue
            name = str(ent.get("name") or "").strip()
            etype = str(ent.get("type") or "").strip().lower()
            if not name or etype in _EXCLUDED_NER_TYPES:
                continue
            kept_entities.append(ent)
            kept_names.add(name.lower())

        kept_relations: list[dict[str, Any]] = []
        for rel in payload.get("relationships") or []:
            if not isinstance(rel, dict):
                continue
            src = str(rel.get("source") or "").strip().lower()
            tgt = str(rel.get("target") or "").strip().lower()
            if src in kept_names and tgt in kept_names:
                kept_relations.append(rel)

        return json.dumps(
            {"entities": kept_entities, "relationships": kept_relations},
            ensure_ascii=False,
        )

    kept_lines: list[str] = []
    kept_names = set(known_prior)
    pending_relations: list[tuple[str, str, str]] = []
    trailing_lines: list[str] = []

    for line in raw_output.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split(tuple_delimiter)
        prefix = parts[0].strip().lower()
        if prefix == "entity" and len(parts) >= 4:
            name = parts[1].strip()
            etype = parts[2].strip().lower()
            if name and etype not in _EXCLUDED_NER_TYPES:
                kept_names.add(name.lower())
                kept_lines.append(stripped)
        elif prefix == "relation" and len(parts) >= 5:
            src = parts[1].strip().lower()
            tgt = parts[2].strip().lower()
            pending_relations.append((src, tgt, stripped))
        else:
            trailing_lines.append(stripped)

    for src, tgt, rel_line in pending_relations:
        if src in kept_names and tgt in kept_names:
            kept_lines.append(rel_line)
    kept_lines.extend(trailing_lines)
    return "\n".join(kept_lines)


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    return float(raw) if raw else default


def build_env_llm_and_embedding(
    *,
    rpm_limiter: AsyncRPMLimiter | None = None,
    embed_rpm_limiter: AsyncRPMLimiter | None = None,
) -> tuple[Callable[..., Any], EmbeddingFunc, AsyncRPMLimiter]:
    """Build LightRAG ``llm_model_func`` and ``embedding_func`` from env vars.

    Supports OpenAI-compatible endpoints including NVIDIA NIM
    (``minimaxai/minimax-m3.1-flash`` + ``nvidia/nemotron-3.5-embed-1b``). When
    ``EMBEDDING_BINDING_API_KEY`` differs from ``LLM_BINDING_API_KEY``, LLM and
    embedding calls get independent RPM limiters (each capped under 40 RPM);
    when they share one key, both share a single RPM limiter.
    """
    load_dotenv(dotenv_path=".env", override=False)

    base_rpm = _int_env("LIGHTRAG_RPM_LIMIT", 36)
    llm_rpm_limit = _int_env("LIGHTRAG_LLM_RPM_LIMIT", base_rpm)
    embed_rpm_limit = _int_env("LIGHTRAG_EMBED_RPM_LIMIT", base_rpm)
    min_interval_raw = os.getenv("LIGHTRAG_MIN_REQUEST_INTERVAL", "").strip()
    min_interval = float(min_interval_raw) if min_interval_raw else None

    llm_limiter = rpm_limiter or AsyncRPMLimiter(
        max_rpm=llm_rpm_limit, min_interval_seconds=min_interval
    )

    llm_api_key = (
        os.getenv("LLM_BINDING_API_KEY", "").strip()
        or os.getenv("NVIDIA_API_KEY", "").strip()
        or os.getenv("OPENAI_API_KEY", "").strip()
    )
    llm_base_url = (
        os.getenv("LLM_BINDING_HOST", "").strip()
        or (DEFAULT_NVIDIA_BASE_URL if os.getenv("NVIDIA_API_KEY") else "https://api.openai.com/v1")
    )
    llm_model = os.getenv("LLM_MODEL", "").strip() or DEFAULT_NVIDIA_LLM_MODEL
    llm_max_tokens = _int_env("OPENAI_LLM_MAX_TOKENS", 4096)
    llm_temperature = _float_env("OPENAI_LLM_TEMPERATURE", 1.0)
    llm_top_p = _float_env("OPENAI_LLM_TOP_P", 0.95)

    from lightrag.llm.openai import openai_complete_if_cache

    async def rate_limited_llm(
        prompt: str,
        system_prompt: str | None = None,
        history_messages: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> Any:
        await llm_limiter.acquire()
        merged_kwargs = dict(kwargs)
        merged_kwargs.setdefault("base_url", llm_base_url)
        if llm_api_key:
            merged_kwargs.setdefault("api_key", llm_api_key)
        requested_max = merged_kwargs.get("max_tokens")
        if requested_max is None:
            merged_kwargs["max_tokens"] = llm_max_tokens
        elif "minimax" in llm_model.lower() and int(requested_max) < 4096:
            # MiniMax M3.1 Flash emits reasoning_content before final content;
            # too-small max_tokens truncates before content is produced.
            merged_kwargs["max_tokens"] = max(llm_max_tokens, 4096)
        merged_kwargs.setdefault("temperature", llm_temperature)
        merged_kwargs.setdefault("top_p", llm_top_p)
        effective_system_prompt = system_prompt
        if isinstance(system_prompt, str) and "Reference Document List" in system_prompt:
            effective_system_prompt = enrich_reference_list_prompt(
                system_prompt,
                os.getenv("LIGHTRAG_NEWS_SIDECAR_DSN", "sqlite:///./rag_storage/news_sidecar.db"),
            )
        result = await openai_complete_if_cache(
            llm_model,
            prompt,
            system_prompt=effective_system_prompt,
            history_messages=history_messages or [],
            **merged_kwargs,
        )
        is_ner_call = bool(
            isinstance(system_prompt, str)
            and "---Entity Types---" in system_prompt
            and not merged_kwargs.get("stream")
            and isinstance(result, str)
        )
        if is_ner_call:
            resp_fmt = merged_kwargs.get("response_format")
            is_json = isinstance(resp_fmt, dict) and resp_fmt.get("type") == "json_object"
            prior_names: set[str] = set()
            for msg in history_messages or []:
                if isinstance(msg, dict) and msg.get("role") == "assistant":
                    prior_names.update(
                        _extract_entity_names_from_text(
                            str(msg.get("content") or ""), is_json=is_json
                        )
                    )
            result = filter_news_ner_output(
                result, is_json=is_json, prior_entity_names=prior_names
            )
        return result

    embed_binding = os.getenv("EMBEDDING_BINDING", "").strip().lower()
    embed_api_key = (
        os.getenv("EMBEDDING_BINDING_API_KEY", "").strip()
        or llm_api_key
    )
    has_distinct_embed_key = bool(
        embed_api_key and llm_api_key and embed_api_key != llm_api_key
    )
    if embed_rpm_limiter is not None:
        active_embed_limiter = embed_rpm_limiter
    elif rpm_limiter is None and has_distinct_embed_key:
        active_embed_limiter = AsyncRPMLimiter(
            max_rpm=embed_rpm_limit, min_interval_seconds=min_interval
        )
    else:
        active_embed_limiter = llm_limiter

    embed_base_url = (
        os.getenv("EMBEDDING_BINDING_HOST", "").strip()
        or llm_base_url
    )
    is_nvidia_embed = (
        embed_binding in {"nvidia", "nvidia_openai"}
        or "integrate.api.nvidia.com" in embed_base_url.lower()
    )
    embed_model = os.getenv("EMBEDDING_MODEL", "").strip() or (
        DEFAULT_NVIDIA_EMBED_MODEL if is_nvidia_embed else "text-embedding-3-small"
    )
    embed_dim = _int_env(
        "EMBEDDING_DIM", DEFAULT_NVIDIA_EMBED_DIM if is_nvidia_embed else 1536
    )
    embed_token_limit = _int_env("EMBEDDING_TOKEN_LIMIT", 8192)

    if is_nvidia_embed:
        from lightrag.llm.nvidia_openai import nvidia_openai_embed

        async def rate_limited_embed(
            texts: list[str], context: str | None = None, **kwargs: Any
        ) -> Any:
            await active_embed_limiter.acquire()
            return await nvidia_openai_embed.func(
                texts,
                model=embed_model,
                base_url=embed_base_url,
                api_key=embed_api_key,
                context=context,
                **kwargs,
            )

        embedding_func = EmbeddingFunc(
            embedding_dim=embed_dim,
            max_token_size=embed_token_limit,
            model_name=embed_model,
            supports_asymmetric=True,
            func=rate_limited_embed,
        )
    else:
        from lightrag.llm.openai import openai_embed

        async def rate_limited_openai_embed(
            texts: list[str], context: str | None = None, **kwargs: Any
        ) -> Any:
            await active_embed_limiter.acquire()
            return await openai_embed.func(
                texts,
                model=embed_model,
                base_url=embed_base_url,
                api_key=embed_api_key,
                context=context,
                **kwargs,
            )

        embedding_func = EmbeddingFunc(
            embedding_dim=embed_dim,
            max_token_size=embed_token_limit,
            model_name=embed_model,
            supports_asymmetric=True,
            func=rate_limited_openai_embed,
        )

    return rate_limited_llm, embedding_func, llm_limiter
