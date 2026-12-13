"""Shared rate-limited LLM client supporting NVIDIA NIM (OpenAI-compatible) and Anthropic APIs."""
from __future__ import annotations

import json
import logging
import random
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Optional

import httpx

from server.config import settings
from server.ingestion.rate_limit import _extract_retry_after_seconds, inspect_rate_limit_error

logger = logging.getLogger(__name__)


@dataclass
class TextBlock:
    """Anthropic-compatible text block returned inside LLMResponse.content."""

    type: str = "text"
    text: str = ""


@dataclass
class LLMResponse:
    """Unified response object matching the `.content[0].text` contract."""

    content: list[TextBlock]
    raw: Optional[dict[str, Any]] = None


class _ResponseShim:
    """Minimal response-like shim so rate_limit.py can read status_code and headers."""

    def __init__(self, status_code: int, headers: dict[str, str], text: str):
        self.status_code = status_code
        self.headers = headers
        self.text = text


class LLMHttpError(RuntimeError):
    """HTTP/API error raised by OpenAI-compatible / NVIDIA NIM providers."""

    def __init__(
        self,
        message: str,
        status_code: int,
        body: Any = None,
        headers: Optional[dict[str, str]] = None,
        raw_text: str = "",
        retries_exhausted: bool = False,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.body = body
        self.headers = dict(headers or {})
        self.response = _ResponseShim(status_code=status_code, headers=self.headers, text=raw_text)
        self.retries_exhausted = retries_exhausted


class RateLimiter:
    """Thread-safe process-wide sliding-window + smooth-interval RPM rate limiter with priority."""

    def __init__(self, rpm_limit: int = 38, min_interval_seconds: float = 1.55):
        self.rpm_limit = max(0, int(rpm_limit))
        self.min_interval_seconds = max(0.0, float(min_interval_seconds))
        self._cond = threading.Condition()
        self._timestamps: deque[float] = deque()
        self._last_dispatch: float = 0.0
        self._cooldown_until: float = 0.0
        self._high_priority_waiters: int = 0

    def configure(self, rpm_limit: Optional[int] = None, min_interval_seconds: Optional[float] = None) -> None:
        with self._cond:
            if rpm_limit is not None:
                self.rpm_limit = max(0, int(rpm_limit))
            if min_interval_seconds is not None:
                self.min_interval_seconds = max(0.0, float(min_interval_seconds))
            self._cond.notify_all()

    def notify_rate_limited(self, wait_seconds: float) -> None:
        """Push back global dispatch cooldown when any caller hits a 429 or server overload."""
        if wait_seconds <= 0:
            return
        with self._cond:
            target = time.monotonic() + float(wait_seconds)
            if target > self._cooldown_until:
                self._cooldown_until = target
            self._cond.notify_all()

    def acquire(self, priority: int = 1, abort_event: Optional[threading.Event] = None) -> bool:
        """Block until a request slot is available under the RPM budget.

        Lower priority values execute first (0 = interactive chat, 1 = background ingestion).
        Returns False if aborted via abort_event before a slot was granted.
        """
        is_high = priority <= 0
        with self._cond:
            if is_high:
                self._high_priority_waiters += 1
            try:
                while True:
                    if abort_event is not None and abort_event.is_set():
                        return False

                    now = time.monotonic()
                    cutoff = now - 60.0
                    while self._timestamps and self._timestamps[0] <= cutoff:
                        self._timestamps.popleft()

                    if self.rpm_limit <= 0:
                        self._last_dispatch = now
                        return True

                    wait_cooldown = max(0.0, self._cooldown_until - now)
                    wait_spacing = (
                        max(0.0, (self._last_dispatch + self.min_interval_seconds) - now)
                        if self._last_dispatch > 0.0
                        else 0.0
                    )
                    wait_window = (
                        max(0.0, (self._timestamps[0] + 60.0) - now)
                        if len(self._timestamps) >= self.rpm_limit
                        else 0.0
                    )
                    wait = max(wait_cooldown, wait_spacing, wait_window)

                    if not is_high and self._high_priority_waiters > 0:
                        self._cond.wait(timeout=0.25)
                        continue

                    if wait <= 0.0:
                        self._last_dispatch = now
                        self._timestamps.append(now)
                        return True

                    self._cond.wait(timeout=min(wait, 0.5))
            finally:
                if is_high:
                    self._high_priority_waiters = max(0, self._high_priority_waiters - 1)
                    self._cond.notify_all()

    def status(self) -> dict[str, Any]:
        """Return a non-blocking snapshot of current RPM utilization."""
        with self._cond:
            now = time.monotonic()
            cutoff = now - 60.0
            while self._timestamps and self._timestamps[0] <= cutoff:
                self._timestamps.popleft()
            cooldown_rem = max(0.0, self._cooldown_until - now)
            return {
                "rpm_limit": self.rpm_limit,
                "min_interval_seconds": self.min_interval_seconds,
                "requests_last_60s": len(self._timestamps),
                "cooldown_remaining_seconds": round(cooldown_rem, 2),
            }


_shared_rate_limiter_lock = threading.Lock()
_shared_rate_limiter: Optional[RateLimiter] = None


def get_shared_rate_limiter() -> RateLimiter:
    """Return the process-wide shared RateLimiter instance configured from settings."""
    global _shared_rate_limiter
    with _shared_rate_limiter_lock:
        if _shared_rate_limiter is None:
            _shared_rate_limiter = RateLimiter(
                rpm_limit=getattr(settings, "llm_rpm_limit", 38),
                min_interval_seconds=getattr(settings, "llm_min_interval_seconds", 1.55),
            )
        return _shared_rate_limiter


def reset_shared_rate_limiter(rpm_limit: Optional[int] = None, min_interval_seconds: Optional[float] = None) -> RateLimiter:
    """Reset the shared rate limiter (primarily for isolated unit tests)."""
    global _shared_rate_limiter
    with _shared_rate_limiter_lock:
        _shared_rate_limiter = RateLimiter(
            rpm_limit=getattr(settings, "llm_rpm_limit", 38) if rpm_limit is None else rpm_limit,
            min_interval_seconds=getattr(settings, "llm_min_interval_seconds", 1.55)
            if min_interval_seconds is None
            else min_interval_seconds,
        )
        return _shared_rate_limiter


def _interruptible_sleep(seconds: float, abort_event: Optional[threading.Event] = None) -> bool:
    """Sleep in short slices so abort_event can wake up immediately. Returns False if aborted."""
    deadline = time.monotonic() + max(0.0, seconds)
    while True:
        if abort_event is not None and abort_event.is_set():
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return True
        time.sleep(min(remaining, 0.25))


def _flatten_content_blocks(content: Any) -> str:
    """Convert Anthropic-style content blocks or strings into plain text."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict):
                if item.get("text"):
                    parts.append(str(item["text"]))
                elif item.get("content"):
                    parts.append(str(item["content"]))
            elif isinstance(item, str):
                parts.append(item)
        return "\n".join(parts)
    return str(content)


def _build_openai_messages(system: Any, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert Anthropic-style (system, messages) arguments to OpenAI chat completions messages."""
    out: list[dict[str, Any]] = []
    system_text = _flatten_content_blocks(system).strip()
    if system_text:
        out.append({"role": "system", "content": system_text})
    for msg in messages:
        role = msg.get("role", "user")
        content = msg.get("content")
        if isinstance(content, list):
            # Preserve multimodal OpenAI blocks (e.g. image_url) if explicitly provided,
            # otherwise flatten Anthropic text/cache_control blocks cleanly.
            is_multimodal = any(isinstance(b, dict) and b.get("type") == "image_url" for b in content)
            if not is_multimodal:
                content = _flatten_content_blocks(content)
        out.append({"role": role, "content": content})
    return out


def _resolve_chat_completions_url(base_url: str) -> str:
    base = (base_url or "https://integrate.api.nvidia.com/v1").strip().rstrip("/")
    if base.endswith("/chat/completions"):
        return base
    return f"{base}/chat/completions"


def _parse_error_payload(raw_text: str) -> Any:
    try:
        return json.loads(raw_text)
    except Exception:
        return raw_text


def _is_retryable_exception(exc: Exception) -> tuple[bool, Optional[int]]:
    """Determine if an exception is transient and worth retrying, plus any server Retry-After."""
    if isinstance(exc, (httpx.TimeoutException, httpx.TransportError)):
        return True, None

    status_code = getattr(exc, "status_code", None)
    if status_code in (401, 403, 400, 404, 422):
        return False, None

    inspection = inspect_rate_limit_error(exc)
    if inspection.is_five_hour_limit or status_code == 402:
        return False, None

    if status_code == 429 or inspection.is_rate_limit:
        return True, _extract_retry_after_seconds(exc)

    if status_code in (408, 500, 502, 503, 504, 529):
        return True, _extract_retry_after_seconds(exc)

    return False, None


class _MessagesNamespace:
    """Provides `.messages.create(...)` compatible with existing callers and tests."""

    def __init__(self, parent: "UnifiedLLMClient"):
        self._parent = parent

    def create(
        self,
        *,
        model: str,
        max_tokens: int = 8192,
        system: Any = None,
        messages: list[dict[str, Any]],
        temperature: Optional[float] = None,
        top_p: Optional[float] = None,
        seed: Optional[int] = None,
        stream: Optional[bool] = None,
        reasoning_effort: Optional[str] = None,
        priority: int = 1,
        abort_event: Optional[threading.Event] = None,
        **extra: Any,
    ) -> LLMResponse:
        return self._parent._dispatch(
            model=model,
            max_tokens=max_tokens,
            system=system,
            messages=messages,
            temperature=temperature,
            top_p=top_p,
            seed=seed,
            stream=stream,
            reasoning_effort=reasoning_effort,
            priority=priority,
            abort_event=abort_event,
            **extra,
        )


class UnifiedLLMClient:
    """Rate-limited, retry-resilient LLM client for NVIDIA NIM / OpenAI-compatible & Anthropic APIs."""

    def __init__(
        self,
        provider: Optional[str] = None,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout: Optional[int] = None,
        rate_limiter: Optional[RateLimiter] = None,
    ):
        self.provider = (provider or getattr(settings, "llm_provider", "openai")).strip().lower()
        self.timeout = int(timeout if timeout is not None else getattr(settings, "llm_timeout", 120))
        self.rate_limiter = rate_limiter or get_shared_rate_limiter()
        self.messages = _MessagesNamespace(self)

        if self.provider == "anthropic":
            self.base_url = base_url or getattr(settings, "anthropic_base_url", "")
            self.api_key = api_key if api_key is not None else getattr(settings, "anthropic_api_key", "")
            self._http_client: Optional[httpx.Client] = None
            self._anthropic_client: Any = None
        else:
            self.base_url = base_url or getattr(settings, "llm_base_url", "https://integrate.api.nvidia.com/v1")
            self.api_key = api_key if api_key is not None else getattr(settings, "llm_api_key", "")
            self._http_client = httpx.Client(
                timeout=httpx.Timeout(connect=15.0, read=float(self.timeout), write=30.0, pool=15.0),
                follow_redirects=True,
            )
            self._anthropic_client = None

    def _get_anthropic_client(self):
        if self._anthropic_client is None:
            from anthropic import Anthropic

            kwargs: dict[str, Any] = {"timeout": self.timeout}
            if self.base_url:
                kwargs["base_url"] = self.base_url
            if self.api_key:
                kwargs["api_key"] = self.api_key
            self._anthropic_client = Anthropic(**kwargs)
        return self._anthropic_client

    def close(self) -> None:
        if self._http_client is not None:
            try:
                self._http_client.close()
            except Exception:
                pass

    def _call_openai_once(
        self,
        *,
        model: str,
        max_tokens: int,
        system: Any,
        messages: list[dict[str, Any]],
        temperature: float,
        top_p: float,
        seed: Optional[int],
        stream: bool,
        reasoning_effort: Optional[str] = None,
    ) -> LLMResponse:
        if not self.api_key:
            raise LLMHttpError(
                "Missing LLM API key (set LLM_API_KEY or NVIDIA_API_KEY).",
                status_code=401,
                body={"error": {"message": "authentication_error: missing api key"}},
            )

        url = _resolve_chat_completions_url(self.base_url)
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
        }
        payload: dict[str, Any] = {
            "model": model,
            "messages": _build_openai_messages(system, messages),
            "max_tokens": max_tokens,
            "temperature": temperature,
            "top_p": top_p,
            "stream": stream,
        }
        if seed is not None:
            payload["seed"] = seed
        if reasoning_effort:
            payload["reasoning_effort"] = reasoning_effort

        assert self._http_client is not None

        if stream:
            content_parts: list[str] = []
            reasoning_parts: list[str] = []
            last_chunk: Optional[dict[str, Any]] = None
            with self._http_client.stream("POST", url, headers=headers, json=payload) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                if resp.status_code >= 400:
                    raw_err = resp.read().decode("utf-8", errors="replace")
                    raise LLMHttpError(
                        f"HTTP {resp.status_code} from LLM provider: {raw_err[:500]}",
                        status_code=resp.status_code,
                        body=_parse_error_payload(raw_err),
                        headers=resp_headers,
                        raw_text=raw_err,
                    )
                for raw_line in resp.iter_lines():
                    if not raw_line:
                        continue
                    line = raw_line.strip()
                    if not line.startswith("data:"):
                        continue
                    data_str = line[5:].strip()
                    if data_str == "[DONE]":
                        break
                    try:
                        chunk = json.loads(data_str)
                    except json.JSONDecodeError:
                        continue
                    last_chunk = chunk
                    if isinstance(chunk, dict) and chunk.get("error"):
                        err_obj = chunk["error"]
                        raise LLMHttpError(
                            f"Stream error from LLM provider: {err_obj}",
                            status_code=int(err_obj.get("code", 500)) if str(err_obj.get("code", "")).isdigit() else 500,
                            body=chunk,
                            headers=resp_headers,
                            raw_text=data_str,
                        )
                    choices = chunk.get("choices") or []
                    if not choices:
                        continue
                    delta = choices[0].get("delta") or {}
                    c_piece = delta.get("content")
                    if c_piece:
                        content_parts.append(str(c_piece))
                    r_piece = delta.get("reasoning_content")
                    if r_piece:
                        reasoning_parts.append(str(r_piece))

            text = "".join(content_parts).strip()
            if not text and reasoning_parts:
                text = "".join(reasoning_parts).strip()
            return LLMResponse(content=[TextBlock(type="text", text=text)], raw=last_chunk)

        resp = self._http_client.post(url, headers=headers, json=payload)
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        if resp.status_code >= 400:
            raw_err = resp.text
            raise LLMHttpError(
                f"HTTP {resp.status_code} from LLM provider: {raw_err[:500]}",
                status_code=resp.status_code,
                body=_parse_error_payload(raw_err),
                headers=resp_headers,
                raw_text=raw_err,
            )

        data = resp.json()
        choices = data.get("choices") or []
        text = ""
        if choices:
            message = choices[0].get("message") or {}
            text = (message.get("content") or "").strip()
            if not text and message.get("reasoning_content"):
                text = str(message["reasoning_content"]).strip()
        return LLMResponse(content=[TextBlock(type="text", text=text)], raw=data)

    def _call_anthropic_once(
        self,
        *,
        model: str,
        max_tokens: int,
        system: Any,
        messages: list[dict[str, Any]],
        extra: dict[str, Any],
    ):
        client = self._get_anthropic_client()
        kwargs: dict[str, Any] = {
            "model": model,
            "max_tokens": max_tokens,
            "messages": messages,
            **extra,
        }
        if system is not None:
            kwargs["system"] = system
        return client.messages.create(**kwargs)

    def _dispatch(
        self,
        *,
        model: str,
        max_tokens: int,
        system: Any,
        messages: list[dict[str, Any]],
        temperature: Optional[float] = None,
        top_p: Optional[float] = None,
        seed: Optional[int] = None,
        stream: Optional[bool] = None,
        reasoning_effort: Optional[str] = None,
        priority: int = 1,
        abort_event: Optional[threading.Event] = None,
        **extra: Any,
    ):
        eff_temp = getattr(settings, "llm_temperature", 1.0) if temperature is None else temperature
        eff_top_p = getattr(settings, "llm_top_p", 0.95) if top_p is None else top_p
        eff_seed = getattr(settings, "llm_seed", 0) if seed is None else seed
        eff_stream = getattr(settings, "llm_stream", True) if stream is None else stream

        max_retries = max(0, int(getattr(settings, "llm_max_retries", 4)))
        base_delay = max(0.5, float(getattr(settings, "llm_retry_base_delay", 2.5)))

        last_exc: Optional[Exception] = None
        for attempt in range(max_retries + 1):
            acquired = self.rate_limiter.acquire(priority=priority, abort_event=abort_event)
            if not acquired:
                raise LLMHttpError(
                    "LLM request aborted while waiting for rate-limit slot.",
                    status_code=429,
                    retries_exhausted=True,
                )
            try:
                if self.provider == "anthropic":
                    return self._call_anthropic_once(
                        model=model,
                        max_tokens=max_tokens,
                        system=system,
                        messages=messages,
                        extra=extra,
                    )
                return self._call_openai_once(
                    model=model,
                    max_tokens=max_tokens,
                    system=system,
                    messages=messages,
                    temperature=eff_temp,
                    top_p=eff_top_p,
                    seed=eff_seed,
                    stream=eff_stream,
                    reasoning_effort=reasoning_effort,
                )
            except Exception as exc:
                last_exc = exc
                retryable, retry_after = _is_retryable_exception(exc)
                if not retryable or attempt >= max_retries:
                    if isinstance(exc, LLMHttpError):
                        exc.retries_exhausted = True
                    else:
                        try:
                            setattr(exc, "_retries_exhausted", True)
                        except Exception:
                            pass
                    raise

                jitter = random.uniform(0.15, 0.85)
                backoff = min(60.0, max(float(retry_after or 0), base_delay * (2 ** attempt) + jitter))
                logger.warning(
                    f"[LLMClient] Transient error on attempt {attempt + 1}/{max_retries + 1} "
                    f"({exc.__class__.__name__}: {str(exc)[:180]}); backing off {backoff:.1f}s."
                )
                self.rate_limiter.notify_rate_limited(backoff)
                if not _interruptible_sleep(backoff, abort_event=abort_event):
                    raise exc

        assert last_exc is not None
        raise last_exc
