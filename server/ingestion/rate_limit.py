"""LLM API rate-limit, RPM cooldown, and quota-exhaustion detection."""
from __future__ import annotations

import email.utils
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from server.config import settings

# Indicators that the error is a multi-hour rolling limit or hard account quota/credit exhaustion
FIVE_HOUR_OR_QUOTA_PATTERNS = (
    "5 hour",
    "5-hour",
    "5h ",
    "five hour",
    "five-hour",
    "usage limit",
    "rolling limit",
    "quota exceeded",
    "insufficient_quota",
    "insufficient balance",
    "insufficient_balance",
    "billing_limit",
    "credit",
    "credits exhausted",
    "out of credits",
    "1008",
    "2049",
    "usage_limit",
    "coding plan",
)

TRANSIENT_RATE_LIMIT_PATTERNS = (
    "429",
    "rate_limit",
    "rate limit",
    "rate limit exceeded",
    "too many requests",
    "tpm",
    "rpm",
    "1002",
    "overloaded",
    "requests per minute",
)


@dataclass
class RateLimitInspection:
    is_rate_limit: bool
    is_five_hour_limit: bool
    pause_seconds: int
    error_code: Optional[str]
    reason: str


class IngestionPausedError(RuntimeError):
    """Raised when ingestion is paused due to MiniMax API 5-hour quota exhaustion."""

    def __init__(
        self,
        reason: str,
        paused_until: str,
        error_code: Optional[str] = None,
    ):
        super().__init__(reason)
        self.reason = reason
        self.paused_until = paused_until
        self.error_code = error_code


def _extract_retry_after_seconds(exc: Exception) -> Optional[int]:
    """Parse Retry-After / reset headers or textual duration hints when available."""
    resp = getattr(exc, "response", None)
    headers = getattr(resp, "headers", None) if resp is not None else None
    if headers:
        for key in ("retry-after", "Retry-After", "x-ratelimit-reset-requests", "x-ratelimit-reset"):
            val = headers.get(key)
            if not val:
                continue
            val_str = str(val).strip()
            try:
                secs = int(float(val_str))
                if secs > 0:
                    # Epoch timestamp vs relative seconds
                    now_ts = int(datetime.now(timezone.utc).timestamp())
                    if secs > 1_700_000_000:
                        diff = secs - now_ts
                        if diff > 0:
                            return diff
                    else:
                        return secs
            except ValueError:
                try:
                    dt = email.utils.parsedate_to_datetime(val_str)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    diff = int((dt - datetime.now(timezone.utc)).total_seconds())
                    if diff > 0:
                        return diff
                except Exception:
                    pass

    # Parse textual hints like "try again in 5 hours" or "wait 300 minutes"
    msg = str(exc).lower()
    hour_match = re.search(r"(\d+(?:\.\d+)?)\s*(?:hours?|hrs?|h)\b", msg)
    if hour_match:
        try:
            hours = float(hour_match.group(1))
            if hours >= 1.0:
                return int(hours * 3600)
        except ValueError:
            pass
    min_match = re.search(r"(\d+)\s*(?:minutes?|mins?)\b", msg)
    if min_match:
        try:
            mins = int(min_match.group(1))
            if mins > 0:
                return mins * 60
        except ValueError:
            pass
    return None


def _extract_error_code(exc: Exception) -> Optional[str]:
    status_code = getattr(exc, "status_code", None)
    body = getattr(exc, "body", None)
    if isinstance(body, dict):
        base_resp = body.get("base_resp")
        if isinstance(base_resp, dict) and base_resp.get("status_code"):
            return str(base_resp.get("status_code"))
        err = body.get("error")
        if isinstance(err, dict) and err.get("code"):
            return str(err.get("code"))
        if body.get("code"):
            return str(body.get("code"))
    if status_code is not None:
        return str(status_code)
    return None


def inspect_rate_limit_error(exc: Exception) -> RateLimitInspection:
    """Inspect an LLM SDK/HTTP exception for quota exhaustion or transient 429 RPM limits."""
    status_code = getattr(exc, "status_code", None)
    body = getattr(exc, "body", None)
    err_type = exc.__class__.__name__.lower()
    combined_text = f"{err_type} {exc} {body or ''}".lower()
    error_code = _extract_error_code(exc)

    is_429 = status_code == 429 or "ratelimit" in err_type or any(
        p in combined_text for p in TRANSIENT_RATE_LIMIT_PATTERNS
    )
    has_five_hour_marker = status_code == 402 or any(
        p in combined_text for p in FIVE_HOUR_OR_QUOTA_PATTERNS
    )
    retry_after = _extract_retry_after_seconds(exc)

    default_quota_seconds = max(
        60,
        max(
            getattr(settings, "minimax_rate_limit_pause_minutes", 300),
            getattr(settings, "llm_quota_pause_minutes", 60),
        ) * 60,
    )
    transient_minutes = getattr(settings, "llm_transient_pause_minutes", None)
    if transient_minutes is None:
        transient_minutes = getattr(settings, "minimax_transient_pause_minutes", 2)
    transient_seconds = max(60, int(transient_minutes) * 60)

    # A long Retry-After (> 10 minutes) or explicit quota/5h/billing marker indicates quota exhaustion
    is_five_hour_limit = bool(
        has_five_hour_marker or (is_429 and retry_after is not None and retry_after >= 600)
    )
    is_rate_limit = is_429 or is_five_hour_limit

    if is_five_hour_limit:
        pause_seconds = max(retry_after or 0, default_quota_seconds)
        reason = (
            f"LLM API quota / rolling limit reached (code={error_code or '429'}). "
            f"Pausing ingestion for {pause_seconds // 60} minutes."
        )
    elif is_rate_limit:
        pause_seconds = retry_after if (retry_after and retry_after > 0) else transient_seconds
        reason = (
            f"LLM API RPM rate limit persisted after retries (code={error_code or '429'}). "
            f"Pausing ingestion for {max(1, pause_seconds // 60)} minutes."
        )
    else:
        pause_seconds = 0
        reason = ""

    return RateLimitInspection(
        is_rate_limit=is_rate_limit,
        is_five_hour_limit=is_five_hour_limit,
        pause_seconds=pause_seconds,
        error_code=error_code,
        reason=reason,
    )
