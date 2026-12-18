"""Async sliding-window RPM rate limiter for external LLM and embedding APIs."""

from __future__ import annotations

import asyncio
import time
from collections import deque


class AsyncRPMLimiter:
    """Enforces a strict requests-per-minute ceiling across async callers.

    Combines a 60-second sliding-window cap with an optional minimum spacing
    between consecutive requests so bursty LightRAG extraction batches never
    exceed provider RPM limits (e.g., NVIDIA NIM's 40 RPM cap).
    """

    def __init__(
        self,
        max_rpm: int = 36,
        *,
        min_interval_seconds: float | None = None,
        window_seconds: float = 60.0,
    ) -> None:
        self.max_rpm = max(0, int(max_rpm))
        self.window_seconds = float(window_seconds)
        if min_interval_seconds is not None:
            self.min_interval_seconds = max(0.0, float(min_interval_seconds))
        elif self.max_rpm > 0:
            self.min_interval_seconds = round(self.window_seconds / self.max_rpm, 3)
        else:
            self.min_interval_seconds = 0.0
        self._timestamps: deque[float] = deque()
        self._last_granted: float = 0.0
        self._locks: dict[int, asyncio.Lock] = {}

    def _get_lock(self) -> asyncio.Lock:
        loop_id = id(asyncio.get_running_loop())
        lock = self._locks.get(loop_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop_id] = lock
        return lock

    async def acquire(self) -> None:
        """Wait until a request slot is available under the RPM and pacing limits."""
        if self.max_rpm <= 0 and self.min_interval_seconds <= 0.0:
            return

        lock = self._get_lock()
        async with lock:
            while True:
                now = time.monotonic()
                cutoff = now - self.window_seconds
                while self._timestamps and self._timestamps[0] <= cutoff:
                    self._timestamps.popleft()

                wait_for = 0.0
                if self.max_rpm > 0 and len(self._timestamps) >= self.max_rpm:
                    wait_for = max(
                        wait_for, (self._timestamps[0] + self.window_seconds + 0.05) - now
                    )
                if self.min_interval_seconds > 0.0 and self._last_granted > 0.0:
                    wait_for = max(
                        wait_for, (self._last_granted + self.min_interval_seconds) - now
                    )

                if wait_for <= 0.0:
                    granted_at = time.monotonic()
                    self._timestamps.append(granted_at)
                    self._last_granted = granted_at
                    return

                await asyncio.sleep(wait_for)
