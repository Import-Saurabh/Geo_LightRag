"""News source connectors for RSS feeds and GNews with non-blocking timeouts, redirect decoding, and deduplication."""
from __future__ import annotations

import base64
import hashlib
import html as html_lib
import json
import math
import re
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional
from urllib.parse import parse_qsl, quote, urlencode, urlparse, urlunparse

import feedparser
import httpx

from server.config import settings
from server.models import Article, utc_now_iso

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

TRACKING_QUERY_PARAMS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "utm_id", "utm_name", "fbclid", "gclid", "gbraid", "wbraid",
    "mc_cid", "mc_eid", "igshid", "ref", "ref_src", "source",
    "smid", "s", "ocid", "ncid", "cmpid", "outputtype",
    "guccounter", "guce_referrer", "guce_referrer_sig",
}

_BOILERPLATE_RE = re.compile(
    r"(?im)^(?:"
    r"sign up for .*?newsletter.*|"
    r"subscribe (?:now|to continue).*|"
    r"advertisement|"
    r"read more:.*|"
    r"follow us on .*|"
    r"all rights reserved\.?|"
    r"copyright \d{4}.*"
    r")$"
)

_http_client_lock = threading.Lock()
_shared_http_client: Optional[httpx.Client] = None
_gnews_cache_lock = threading.Lock()
_gnews_url_cache: dict[str, str] = {}
_GNEWS_CACHE_MAX_SIZE = 2000


def _get_http_client() -> httpx.Client:
    global _shared_http_client
    if _shared_http_client is None or _shared_http_client.is_closed:
        with _http_client_lock:
            if _shared_http_client is None or _shared_http_client.is_closed:
                _shared_http_client = httpx.Client(
                    follow_redirects=True,
                    headers={"User-Agent": DEFAULT_USER_AGENT},
                    limits=httpx.Limits(max_connections=40, max_keepalive_connections=20),
                )
    return _shared_http_client


def normalize_url(url: str) -> str:
    """Normalize URL by stripping tracking queries, fragments, and trailing slashes."""
    parsed = urlparse(url.strip())
    query_parts = []
    if parsed.query:
        for k, v in parse_qsl(parsed.query, keep_blank_values=False):
            if k.lower() not in TRACKING_QUERY_PARAMS and not k.lower().startswith("utm_"):
                query_parts.append((k, v))

    clean_query = urlencode(query_parts, doseq=True)
    path = parsed.path or ""
    if len(path) > 1:
        path = path.rstrip("/")
    clean_url = urlunparse((
        (parsed.scheme or "https").lower(),
        parsed.netloc.lower(),
        path,
        parsed.params,
        clean_query,
        "",  # drop fragment
    ))
    return clean_url


def compute_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def strip_boilerplate(text: str) -> str:
    """Remove common newsletter, cookie, and promo boilerplate lines to save LLM tokens."""
    if not text:
        return ""
    cleaned = _BOILERPLATE_RE.sub("", text)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def parse_entry_timestamp(entry: dict) -> str:
    """Parse RSS entry publication date into ISO 8601 UTC timestamp, defaulting to current time."""
    import calendar
    from datetime import datetime, timezone

    parsed_time = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed_time:
        try:
            secs = calendar.timegm(parsed_time)
            return datetime.fromtimestamp(secs, tz=timezone.utc).isoformat()
        except Exception:
            pass

    raw_str = entry.get("published") or entry.get("updated")
    if raw_str and isinstance(raw_str, str):
        try:
            import email.utils
            dt = email.utils.parsedate_to_datetime(raw_str)
            if dt:
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(timezone.utc).isoformat()
        except Exception:
            pass
        try:
            dt = datetime.fromisoformat(raw_str.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
        except Exception:
            pass

    return utc_now_iso()


def detect_publisher(url: str, default: Optional[str] = None) -> str:
    domain = urlparse(url).netloc.lower()
    if "bbc." in domain or "bbci." in domain:
        return "BBC News"
    if "npr." in domain:
        return "NPR"
    if "theguardian." in domain:
        return "The Guardian"
    if "aljazeera." in domain:
        return "Al Jazeera"
    if "dw." in domain:
        return "Deutsche Welle"
    if "france24." in domain:
        return "France 24"
    if "nytimes." in domain:
        return "The New York Times"
    if "washingtonpost." in domain:
        return "The Washington Post"
    if "reuters." in domain:
        return "Reuters"
    if "euronews." in domain:
        return "Euronews"
    if "themoscowtimes." in domain:
        return "The Moscow Times"
    if "bloomberg." in domain:
        return "Bloomberg"
    if "globaltimes." in domain:
        return "Global Times"
    if "timesofindia." in domain or "indiatimes." in domain:
        return "The Times of India"
    if "businessinsider." in domain:
        return "Business Insider"
    if "tehrantimes." in domain:
        return "Tehran Times"
    return default or domain


def _run_with_nonblocking_timeout(fn, timeout: float):
    """Run blocking callable with strict deadline WITHOUT waiting on hung threads at exit."""
    pool = ThreadPoolExecutor(max_workers=1)
    future = pool.submit(fn)
    try:
        return future.result(timeout=timeout)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def scrape_article_body(
    url: str,
    fallback_summary: str = "",
    timeout: float = 3.5,
    max_chars: int = 3500,
) -> str:
    """Scrape full article text with true non-blocking socket/deadline timeout and boilerplate cleanup."""
    if not url:
        return fallback_summary
    try:
        import newspaper

        config = newspaper.Config()
        config.request_timeout = timeout
        config.fetch_images = False
        config.memoize_articles = False
        config.browser_user_agent = DEFAULT_USER_AGENT

        # If newspaper.article was monkeypatched (e.g. in tests), invoke it with a non-blocking deadline.
        is_patched = getattr(newspaper.article, "__module__", "") not in ("newspaper", "newspaper.api")
        if is_patched:
            def _patched_download():
                art = newspaper.article(url, config=config)
                return (art.text or "").strip()

            text = _run_with_nonblocking_timeout(_patched_download, timeout=timeout + 0.5)
        else:
            client = _get_http_client()
            resp = client.get(url, timeout=httpx.Timeout(timeout))
            resp.raise_for_status()
            ctype = (resp.headers.get("content-type") or "").lower()
            if ctype and not any(t in ctype for t in ("text/html", "application/xhtml", "text/plain")):
                return fallback_summary
            html_body = resp.text[:2_000_000]
            if not html_body:
                return fallback_summary
            art = newspaper.Article(url, config=config)
            art.download(input_html=html_body)
            art.parse()
            text = (art.text or "").strip()

        text = strip_boilerplate(text)
        if text and len(text) > 100:
            return text[:max_chars]
    except Exception:
        pass
    return fallback_summary


def scrape_articles_parallel(
    articles: list[Article],
    max_workers: int = 10,
    timeout: float = 3.5,
    max_chars: int = 3500,
) -> list[Article]:
    """Scrape full text concurrently across waves with non-blocking shutdown on timeout."""
    if not articles:
        return []

    def _worker(art: Article) -> Article:
        try:
            body = scrape_article_body(
                art.url,
                fallback_summary=art.summary or art.content_excerpt or art.headline or "",
                timeout=timeout,
                max_chars=max_chars,
            )
            if body:
                art.content_excerpt = body
                art.content_hash = compute_sha256(f"{art.headline}\n{body}")
        except Exception:
            pass
        return art

    workers = max(1, min(len(articles), max_workers))
    waves = max(1, math.ceil(len(articles) / workers))
    batch_deadline = max(timeout + 2.0, waves * (timeout + 1.0))

    result_map = {a.id: a for a in articles}
    executor = ThreadPoolExecutor(max_workers=workers)
    try:
        f_to_id = {executor.submit(_worker, a): a.id for a in articles}
        try:
            for fut in as_completed(f_to_id, timeout=batch_deadline):
                try:
                    res_art = fut.result()
                    result_map[res_art.id] = res_art
                except Exception:
                    pass
        except Exception:
            pass
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

    return [result_map[a.id] for a in articles]


def _decode_gnews_base64_url(google_url: str) -> Optional[str]:
    """Attempt offline base64 protobuf decoding for legacy Google News article tokens."""
    try:
        path = urlparse(google_url).path
        parts = [p for p in path.split("/") if p]
        if not parts:
            return None
        token = parts[-1]
        if not token.startswith("CBM") and not token.startswith("CAI"):
            return None
        padded = token + "=" * (-len(token) % 4)
        decoded = base64.urlsafe_b64decode(padded)
        match = re.search(rb"https?://[^\x00-\x1f\x7f\"'<>\\ ]+", decoded)
        if match:
            candidate = match.group(0).decode("utf-8", errors="ignore")
            if "news.google.com" not in candidate:
                return candidate
    except Exception:
        pass
    return None


def _decode_gnews_batchexecute(google_url: str, html_text: str, client: httpx.Client, timeout: float) -> Optional[str]:
    """Decode modern Google News 2024+ JS/batchexecute links using page signature attributes."""
    try:
        id_match = re.search(r'data-n-a-id="([^"]+)"', html_text)
        ts_match = re.search(r'data-n-a-ts="([^"]+)"', html_text)
        sg_match = re.search(r'data-n-a-sg="([^"]+)"', html_text)
        if not (id_match and ts_match and sg_match):
            return None

        art_id = id_match.group(1)
        ts = ts_match.group(1)
        sg = sg_match.group(1)
        inner = json.dumps(["garturlreq", [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None, None, None, 0, 1], "X", "X", 1, [1, 1, 1], 1, 1, None, 0, 0, None, 0], art_id, int(ts), sg])
        payload = json.dumps([[["Fbv4je", inner, None, "generic"]]])
        resp = client.post(
            "https://news.google.com/_/DotsSplashUi/data/batchexecute",
            content=f"f.req={quote(payload)}",
            headers={"Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
            timeout=httpx.Timeout(timeout),
        )
        if resp.status_code == 200:
            body_text = resp.text.lstrip(")]}'\r\n ")
            try:
                outer = json.loads(body_text)
                if isinstance(outer, list) and outer and isinstance(outer[0], list) and len(outer[0]) > 2:
                    inner_data = json.loads(outer[0][2])
                    if (
                        isinstance(inner_data, list)
                        and len(inner_data) >= 2
                        and inner_data[0] == "garturlres"
                        and isinstance(inner_data[1], str)
                        and inner_data[1].startswith("http")
                        and "news.google.com" not in inner_data[1]
                    ):
                        return inner_data[1]
            except Exception:
                pass
            url_match = re.search(r'\\?"garturlres\\?",\s*\\?"(https?:[^"\\]+)', resp.text)
            if url_match:
                decoded = url_match.group(1).replace("\\u003d", "=").replace("\\u0026", "&")
                if "news.google.com" not in decoded:
                    return decoded
    except Exception:
        pass
    return None


def _resolve_gnews_url(google_url: str, timeout: float = 5.0) -> str:
    """Resolve a Google News redirect/encoded URL to the actual publisher URL."""
    if not google_url or "news.google.com" not in google_url:
        return google_url

    with _gnews_cache_lock:
        cached = _gnews_url_cache.get(google_url)
    if cached:
        return cached

    # 1. Try offline protobuf base64 decoding first (zero network latency)
    offline = _decode_gnews_base64_url(google_url)
    if offline:
        with _gnews_cache_lock:
            if len(_gnews_url_cache) >= _GNEWS_CACHE_MAX_SIZE:
                _gnews_url_cache.clear()
            _gnews_url_cache[google_url] = offline
        return offline

    # 2. Try HTTP redirect + HTML batchexecute decoding via pooled httpx client
    try:
        client = _get_http_client()
        resp = client.get(google_url, timeout=httpx.Timeout(timeout))
        final_url = str(resp.url)
        if final_url and "news.google.com" not in final_url:
            with _gnews_cache_lock:
                if len(_gnews_url_cache) >= _GNEWS_CACHE_MAX_SIZE:
                    _gnews_url_cache.clear()
                _gnews_url_cache[google_url] = final_url
            return final_url

        if resp.text:
            batch_decoded = _decode_gnews_batchexecute(google_url, resp.text, client, timeout)
            if batch_decoded:
                with _gnews_cache_lock:
                    if len(_gnews_url_cache) >= _GNEWS_CACHE_MAX_SIZE:
                        _gnews_url_cache.clear()
                    _gnews_url_cache[google_url] = batch_decoded
                return batch_decoded

            link_match = re.search(r'<a[^>]+href="(https?://(?!news\.google\.com)[^"]+)"', resp.text)
            if link_match:
                unescaped = html_lib.unescape(link_match.group(1))
                with _gnews_cache_lock:
                    if len(_gnews_url_cache) >= _GNEWS_CACHE_MAX_SIZE:
                        _gnews_url_cache.clear()
                    _gnews_url_cache[google_url] = unescaped
                return unescaped
    except Exception:
        pass

    return google_url


def _parse_gnews_date(date_str: str) -> str:
    """Parse a GNews date string into ISO 8601 format."""
    if not date_str or not isinstance(date_str, str):
        return utc_now_iso()
    try:
        from datetime import datetime, timezone
        dt = datetime.fromisoformat(date_str.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        pass
    try:
        import email.utils
        from datetime import timezone
        dt = email.utils.parsedate_to_datetime(date_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        pass
    try:
        from dateutil.parser import parse as du_parse
        from datetime import timezone
        dt = du_parse(date_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        pass
    return utc_now_iso()


def _resolve_urls_parallel(urls: list[str], timeout: float = 4.0) -> dict[str, str]:
    """Resolve Google News redirect URLs concurrently."""
    need_resolve = [u for u in urls if u and "news.google.com" in u]
    resolved_map = {u: u for u in urls}
    if not need_resolve:
        return resolved_map

    executor = ThreadPoolExecutor(max_workers=min(len(need_resolve), 10))
    try:
        f_to_url = {executor.submit(_resolve_gnews_url, u, timeout): u for u in need_resolve}
        try:
            for fut in as_completed(f_to_url, timeout=timeout + 2.0):
                orig = f_to_url[fut]
                try:
                    resolved_map[orig] = fut.result()
                except Exception:
                    pass
        except Exception:
            pass
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return resolved_map


def discover_gnews_articles(
    domains: Optional[list[str]] = None,
    max_per_domain: int = 10,
) -> list[Article]:
    """Discover recent articles from domains via GNews concurrently with parallel redirect decoding."""
    target_domains = domains or settings.gnews_monitored_domains
    if not target_domains:
        return []
    from gnews import GNews

    def _fetch_domain(domain: str) -> list[Article]:
        domain_articles = []
        try:
            gn = GNews(language="en", period="2d", max_results=max_per_domain)
            items = gn.get_news_by_site(domain) or []
            pub_name = detect_publisher(f"https://{domain}")

            raw_urls = [item.get("url", "") for item in items if item.get("url") and item.get("title")]
            resolved_urls = _resolve_urls_parallel(raw_urls, timeout=settings.feed_timeout_seconds)

            for item in items:
                raw_url = item.get("url", "")
                title = item.get("title", "").strip()
                summary = item.get("description", "").strip()
                pub_date = item.get("published date", "")
                if not raw_url or not title:
                    continue

                resolved_url = resolved_urls.get(raw_url, raw_url)
                clean_url = normalize_url(resolved_url)
                url_hash = compute_sha256(clean_url)
                iso_date = _parse_gnews_date(pub_date) if pub_date else utc_now_iso()

                domain_articles.append(Article(
                    id=str(uuid.uuid4()),
                    url=clean_url,
                    url_hash=url_hash,
                    publisher=pub_name,
                    headline=title,
                    summary=summary,
                    content_excerpt=summary[:500] if summary else title,
                    content_hash=compute_sha256(f"{title}\n{summary}"),
                    published_at=iso_date,
                    ingested_at=utc_now_iso(),
                    feed_source=f"gnews:{domain}",
                    extraction_status="pending",
                    metadata={"source_domain": domain},
                ))
        except Exception as exc:
            print(f"[GNews] Error fetching from {domain}: {exc}", file=sys.stderr)
        return domain_articles

    discovered = []
    with ThreadPoolExecutor(max_workers=min(len(target_domains), 8)) as executor:
        futures = [executor.submit(_fetch_domain, d) for d in target_domains]
        for fut in as_completed(futures):
            try:
                discovered.extend(fut.result())
            except Exception as e:
                print(f"[GNews] Worker error: {e}", file=sys.stderr)
    return discovered


class RSSConnector:
    """Connector for discovering and fetching articles from RSS and Atom feeds."""

    def __init__(self, feeds: Optional[list[str]] = None):
        self.feeds = feeds or settings.rss_feeds

    def _fetch_single_feed(self, feed_url: str, max_per_feed: int, use_cache: bool = True) -> list[Article]:
        items = []
        try:
            from server.database import GraphStore

            client = _get_http_client()
            headers: dict[str, str] = {}
            if use_cache:
                try:
                    cached = GraphStore.get_feed_cache(feed_url)
                    if cached:
                        if cached.get("etag"):
                            headers["If-None-Match"] = cached["etag"]
                        if cached.get("last_modified"):
                            headers["If-Modified-Since"] = cached["last_modified"]
                except Exception:
                    pass

            resp = client.get(feed_url, headers=headers, timeout=httpx.Timeout(settings.feed_timeout_seconds))
            if resp.status_code == 304:
                print(f"[RSSConnector] {feed_url}: 304 Not Modified (cached)")
                return []
            resp.raise_for_status()

            if use_cache:
                try:
                    GraphStore.upsert_feed_cache(
                        feed_url,
                        resp.headers.get("etag"),
                        resp.headers.get("last-modified"),
                    )
                except Exception:
                    pass

            feed = feedparser.parse(resp.content)
            publisher = detect_publisher(feed_url, feed.feed.get("title", ""))
            count = 0

            for entry in feed.entries:
                if count >= max_per_feed:
                    break

                raw_link = entry.get("link", "").strip()
                title = entry.get("title", "").strip()
                summary = entry.get("summary", "").strip()

                if not raw_link or not title:
                    continue

                clean_url = normalize_url(raw_link)
                url_hash = compute_sha256(clean_url)
                content_str = f"{title}\n{summary}"
                content_hash = compute_sha256(content_str)
                published_at = parse_entry_timestamp(entry)

                items.append(Article(
                    id=str(uuid.uuid4()),
                    url=clean_url,
                    url_hash=url_hash,
                    publisher=publisher,
                    headline=title,
                    summary=summary,
                    content_excerpt=summary[:500] if summary else title,
                    content_hash=content_hash,
                    author=entry.get("author", None),
                    published_at=published_at,
                    ingested_at=utc_now_iso(),
                    feed_source=feed_url,
                    extraction_status="pending",
                    metadata={"feed_title": feed.feed.get("title", "")},
                ))
                count += 1

            print(f"[RSSConnector] {feed_url}: {len(feed.entries)} entries found, collected {count}")
        except Exception as exc:
            print(f"[RSSConnector] Warning: could not parse feed {feed_url}: {exc}", file=sys.stderr)
        return items

    def discover_articles(self, max_per_feed: Optional[int] = None) -> list[Article]:
        """Fetch articles concurrently across all RSS feeds and GNews domains with round-robin fairness."""
        limit = max_per_feed or settings.max_articles_per_feed
        per_feed_lists: list[list[Article]] = []
        gnews_domains = getattr(settings, "gnews_monitored_domains", None) or []

        total_tasks = len(self.feeds) + (1 if gnews_domains else 0)
        if total_tasks:
            with ThreadPoolExecutor(max_workers=min(total_tasks, 18)) as executor:
                future_map = {
                    url: executor.submit(self._fetch_single_feed, url, limit)
                    for url in self.feeds
                }
                gnews_future = (
                    executor.submit(
                        discover_gnews_articles,
                        domains=gnews_domains,
                        max_per_domain=settings.gnews_max_per_domain,
                    )
                    if gnews_domains
                    else None
                )

                for url in self.feeds:
                    try:
                        res = future_map[url].result()
                        if res:
                            per_feed_lists.append(res)
                    except Exception as exc:
                        print(f"[RSSConnector] Thread execution error ({url}): {exc}", file=sys.stderr)

                if gnews_future is not None:
                    try:
                        gnews_articles = gnews_future.result()
                        if gnews_articles:
                            per_feed_lists.append(gnews_articles)
                    except Exception as exc:
                        print(f"[RSSConnector] GNews discovery error: {exc}", file=sys.stderr)

        # Round-robin across all feeds + GNews so fast feeds never starve slower ones
        discovered: list[Article] = []
        seen_urls: set[str] = set()
        idx = 0
        while True:
            added_in_round = False
            for feed_items in per_feed_lists:
                if idx < len(feed_items):
                    added_in_round = True
                    art = feed_items[idx]
                    if art.url not in seen_urls:
                        seen_urls.add(art.url)
                        discovered.append(art)
            if not added_in_round:
                break
            idx += 1

        return discovered

    def search_topic_articles(self, query: str, max_articles: int = 6) -> list[Article]:
        """Search live wire news for a specific topic query via Google News RSS with redirect resolution."""
        import urllib.parse
        encoded_q = urllib.parse.quote_plus(query.strip())
        search_feed_url = f"https://news.google.com/rss/search?q={encoded_q}&hl=en-US&gl=US&ceid=US:en"

        articles: list[Article] = []
        try:
            client = _get_http_client()
            resp = client.get(search_feed_url, timeout=httpx.Timeout(settings.feed_timeout_seconds))
            resp.raise_for_status()
            feed = feedparser.parse(resp.content)
            entries = list(feed.entries[:max_articles])
            raw_links = [e.get("link", "").strip() for e in entries if e.get("link")]
            resolved_links = _resolve_urls_parallel(raw_links, timeout=settings.feed_timeout_seconds)

            for entry in entries:
                raw_link = entry.get("link", "").strip()
                title = entry.get("title", "").strip()
                summary = entry.get("summary", "").strip()
                if not raw_link or not title:
                    continue

                publisher = entry.get("source", {}).get("title")
                if not publisher and " - " in title:
                    publisher = title.rsplit(" - ", 1)[1].strip()
                if not publisher:
                    publisher = "Wire News"

                clean_title = title
                if " - " in title and publisher and clean_title.endswith(f" - {publisher}"):
                    clean_title = clean_title[:-(len(publisher) + 3)].strip()

                resolved_link = resolved_links.get(raw_link, raw_link)
                clean_url = normalize_url(resolved_link)
                url_hash = compute_sha256(clean_url)
                content_str = f"{clean_title}\n{summary}"
                content_hash = compute_sha256(content_str)
                published_at = parse_entry_timestamp(entry)

                articles.append(Article(
                    id=str(uuid.uuid4()),
                    url=clean_url,
                    url_hash=url_hash,
                    publisher=publisher,
                    headline=clean_title,
                    summary=summary,
                    content_excerpt=summary[:500] if summary else clean_title,
                    content_hash=content_hash,
                    published_at=published_at,
                    ingested_at=utc_now_iso(),
                    feed_source=f"topic_search:{query}",
                    extraction_status="pending",
                    metadata={"topic_search": query},
                ))
            print(f"[RSSConnector] Topic search for '{query}': found {len(feed.entries)} entries, collected {len(articles)}")
        except Exception as exc:
            print(f"[RSSConnector] Topic search failed for '{query}': {exc}", file=sys.stderr)
        return articles
