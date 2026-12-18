"""Background news ingestion worker decoupled from the Query API."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
from contextlib import suppress
from typing import Sequence

from lightrag.news.config import NewsConfig
from lightrag.news.models import IngestionStats
from lightrag.news.pipeline import (
    NewsIngestionPipeline,
    RemoteLightRAGIndexer,
    create_news_lightrag,
)
from lightrag.news.sidecar import create_sidecar_store


logger = logging.getLogger(__name__)


class NewsIngestionWorker:
    """Runs RSS/GNews/Newspaper4k polling and LightRAG indexing in a dedicated loop."""

    def __init__(
        self,
        pipeline: NewsIngestionPipeline,
        *,
        poll_interval_seconds: float = 300.0,
    ) -> None:
        self.pipeline = pipeline
        self.poll_interval_seconds = max(5.0, float(poll_interval_seconds))
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        """Signal the worker loop to exit cleanly after the current cycle."""
        self._stop_event.set()

    async def run_once(self) -> IngestionStats:
        """Execute a single poll -> clean -> dedup -> sidecar -> LightRAG cycle."""
        return await self.pipeline.poll_once()

    async def run_forever(self, *, max_cycles: int | None = None) -> None:
        """Run periodic polling cycles with jitter-free backoff until stopped."""
        cycles = 0
        while not self._stop_event.is_set():
            try:
                stats = await self.run_once()
                logger.info(
                    "News worker cycle complete: fetched=%d indexed=%d updated=%d "
                    "exact_dup=%d near_dup=%d empty=%d failed=%d",
                    stats.fetched,
                    stats.indexed,
                    stats.updated,
                    stats.skipped_exact,
                    stats.skipped_near_dup,
                    stats.skipped_empty,
                    stats.failed,
                )
            except Exception as exc:
                logger.exception("News worker poll cycle crashed: %s", exc)

            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break

            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.poll_interval_seconds
                )


async def _run_cli(args: argparse.Namespace) -> int:
    cfg = NewsConfig.from_env()
    if args.sidecar_dsn:
        cfg.sidecar_dsn = args.sidecar_dsn
    if args.poll_interval is not None:
        cfg.poll_interval_seconds = args.poll_interval

    sidecar = create_sidecar_store(cfg.sidecar_dsn)
    await sidecar.initialize()
    rag = None

    try:
        if args.server_url:
            pipeline = NewsIngestionPipeline(
                config=cfg,
                sidecar=sidecar,
                indexer=RemoteLightRAGIndexer(
                    args.server_url,
                    api_key=args.api_key or os.getenv("LIGHTRAG_API_KEY"),
                ),
            )
        else:
            rag = create_news_lightrag(
                working_dir=args.working_dir,
                news_config=cfg,
            )
            await rag.initialize_storages()
            pipeline = await NewsIngestionPipeline.from_lightrag(
                rag, config=cfg, sidecar=sidecar
            )

        worker = NewsIngestionWorker(
            pipeline, poll_interval_seconds=cfg.poll_interval_seconds
        )

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with suppress(NotImplementedError):
                loop.add_signal_handler(sig, worker.request_stop)

        if args.once:
            await worker.run_once()
        else:
            await worker.run_forever()
    finally:
        if rag is not None:
            await rag.finalize_storages()
        await sidecar.close()

    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the LightRAG news ingestion worker (RSS + GNews + Newspaper4k)."
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single poll-and-index cycle and exit.",
    )
    parser.add_argument(
        "--server-url",
        default=os.getenv("LIGHTRAG_SERVER_URL", ""),
        help="Push cleaned articles to a separate LightRAG server URL instead of indexing in-process.",
    )
    parser.add_argument(
        "--api-key",
        default="",
        help="Optional API key for --server-url.",
    )
    parser.add_argument(
        "--working-dir",
        default=os.getenv("WORKING_DIR", "./rag_storage"),
        help="LightRAG working directory when indexing in-process.",
    )
    parser.add_argument(
        "--sidecar-dsn",
        default="",
        help="SQLite path/URL or postgresql:// DSN for the sidecar metadata store.",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Seconds between polling cycles.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    return asyncio.run(_run_cli(args))


if __name__ == "__main__":
    raise SystemExit(main())
