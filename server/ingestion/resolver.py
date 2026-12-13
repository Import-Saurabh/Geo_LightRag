"""Deterministic + fuzzy entity/event resolution and alias management."""
from __future__ import annotations

import re
import unicodedata
from typing import Any, Optional

from rapidfuzz import fuzz

from server.database import GraphStore

# Canonical slug remappings for high-frequency geopolitical actors & institutions
CANONICAL_ENTITY_ALIASES: dict[str, str] = {
    "us": "united-states",
    "u-s": "united-states",
    "usa": "united-states",
    "u-s-a": "united-states",
    "united-states-of-america": "united-states",
    "america": "united-states",
    "uk": "united-kingdom",
    "u-k": "united-kingdom",
    "britain": "united-kingdom",
    "great-britain": "united-kingdom",
    "un": "united-nations",
    "u-n": "united-nations",
    "eu": "european-union",
    "e-u": "european-union",
    "uae": "united-arab-emirates",
    "u-a-e": "united-arab-emirates",
    "prc": "china",
    "peoples-republic-of-china": "china",
    "rf": "russia",
    "russian-federation": "russia",
    "dprk": "north-korea",
    "rok": "south-korea",
    "idf": "israel-defense-forces",
    "iaea": "international-atomic-energy-agency",
}

_TITLE_PREFIX_RE = re.compile(
    r"^(?:president|prime\s+minister|pm|chancellor|king|queen|prince|general|gen\.?|secretary|minister|ambassador)\s+",
    re.IGNORECASE,
)

# Entity types that can legitimately co-exist as aliases for the same actor
_COMPATIBLE_TYPE_GROUPS: list[set[str]] = [
    {"country", "government"},
    {"organisation", "government", "armed_group", "infrastructure"},
]


def slugify(text: str) -> str:
    """Normalize a name to a clean lowercase slug identifier."""
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^\w\s-]", "", text.lower())
    text = re.sub(r"[-\s]+", "-", text).strip("-")
    return text


def canonicalize_slug(slug: str) -> str:
    """Apply deterministic alias canonicalization to an entity slug."""
    return CANONICAL_ENTITY_ALIASES.get(slug, slug)


def _strip_title(name: str) -> str:
    return _TITLE_PREFIX_RE.sub("", (name or "").strip()).strip()


def types_compatible(type_a: Optional[str], type_b: Optional[str]) -> bool:
    """Ensure distinct entity categories (e.g. person vs country, country vs location) do not collide."""
    a = (type_a or "").strip().lower()
    b = (type_b or "").strip().lower()
    if not a or not b or a == b or "concept" in (a, b):
        return True
    for group in _COMPATIBLE_TYPE_GROUPS:
        if a in group and b in group:
            return True
    return False


class EntityResolver:
    """Resolves raw entity and event names/IDs against persistent graph records."""

    @staticmethod
    def resolve_entity_id(
        raw_id: str,
        raw_label: str,
        entity_type: Optional[str] = None,
        existing_cache: Optional[dict[str, dict]] = None,
        conn: Optional[Any] = None,
    ) -> str:
        """Resolve an entity identifier using canonical aliases, type guards, and RapidFuzz matching."""
        raw_slug = slugify(raw_id or raw_label)
        normalized_id = canonicalize_slug(raw_slug) if raw_slug else "unknown-entity"
        if not normalized_id:
            normalized_id = "unknown-entity"

        # 1. Exact ID lookup (cache first, then DB on active connection)
        existing = existing_cache.get(normalized_id) if existing_cache else None
        if existing is None:
            existing = GraphStore.get_entity(normalized_id, conn=conn)
        if existing:
            if types_compatible(entity_type, existing.get("entity_type")):
                return normalized_id
            # Disambiguate colliding slug with type suffix (e.g. georgia vs georgia-location)
            if entity_type:
                typed_slug = f"{normalized_id}-{slugify(entity_type)}"
                return typed_slug

        clean_label = (raw_label or "").strip()
        stripped_label = _strip_title(clean_label)

        # 2. Search candidate matches (in-memory cache + DB FTS/ILIKE on active connection)
        candidates: list[dict] = []
        if existing_cache:
            candidates.extend(existing_cache.values())
        if clean_label:
            candidates.extend(GraphStore.search_entities(clean_label, limit=8, conn=conn))
            if stripped_label and stripped_label.lower() != clean_label.lower():
                candidates.extend(GraphStore.search_entities(stripped_label, limit=5, conn=conn))

        seen_cand_ids: set[str] = set()
        for match in candidates:
            mid = match.get("id")
            if not mid or mid in seen_cand_ids:
                continue
            seen_cand_ids.add(mid)

            if not types_compatible(entity_type, match.get("entity_type")):
                continue

            cand_names = [match.get("canonical_name") or ""] + list(match.get("aliases") or [])
            for cname in cand_names:
                cname_clean = str(cname or "").strip()
                if not cname_clean:
                    continue
                if cname_clean.lower() == clean_label.lower():
                    return mid
                if stripped_label and _strip_title(cname_clean).lower() == stripped_label.lower():
                    return mid

                # RapidFuzz similarity guard: require both high token_sort_ratio and comparable length
                c_stripped = _strip_title(cname_clean).lower()
                s_low = (stripped_label or clean_label).lower()
                if len(s_low) >= 4 and len(c_stripped) >= 4:
                    min_len = min(len(s_low), len(c_stripped))
                    max_len = max(len(s_low), len(c_stripped))
                    if (min_len / max_len) >= 0.72 and fuzz.token_sort_ratio(s_low, c_stripped) >= 91:
                        return mid

        return normalized_id

    @staticmethod
    def resolve_event_id(
        raw_id: str,
        event_type: str,
        summary: str,
        event_time: Optional[str],
        location: Optional[str],
        recent_events: list[dict],
    ) -> str:
        """Deduplicate equivalent real-world events reported across multiple newsrooms."""
        norm_id = slugify(raw_id) if raw_id else ""
        clean_summary = (summary or "").strip().lower()
        clean_loc = (location or "").strip().lower()

        for ev in recent_events:
            if ev.get("id") == norm_id and norm_id:
                return norm_id
            if (ev.get("event_type") or "").lower() != (event_type or "").lower():
                continue
            ev_time_existing = (ev.get("event_time") or "").strip()
            if event_time and ev_time_existing and event_time[:10] != ev_time_existing[:10]:
                continue
            ev_loc_existing = (ev.get("location") or "").strip().lower()
            if clean_loc and ev_loc_existing and fuzz.token_set_ratio(clean_loc, ev_loc_existing) < 75:
                continue
            existing_sum = (ev.get("summary") or "").strip().lower()
            if clean_summary and existing_sum and fuzz.token_sort_ratio(clean_summary, existing_sum) >= 85:
                return ev["id"]

        return norm_id or slugify(summary[:60]) or "event"

    @staticmethod
    def merge_aliases(existing_aliases: list[str], new_alias: Optional[str]) -> list[str]:
        if not new_alias or not new_alias.strip():
            return existing_aliases
        clean = new_alias.strip()
        existing_lower = {a.strip().lower() for a in existing_aliases if isinstance(a, str)}
        if clean.lower() not in existing_lower:
            return existing_aliases + [clean]
        return existing_aliases
