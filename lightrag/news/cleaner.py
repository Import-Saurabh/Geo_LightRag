"""Text cleaning, URL canonicalization, date normalization, and LightRAG formatting."""

from __future__ import annotations

import hashlib
import html
import re
import time
import unicodedata
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from bs4 import BeautifulSoup
from dateutil import parser as dateutil_parser

from lightrag.news.models import NewsArticle, RawFeedItem


_TRACKING_PARAM_EXACT: frozenset[str] = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "gbraid",
        "wbraid",
        "igshid",
        "mc_cid",
        "mc_eid",
        "ocid",
        "ncid",
        "cmpid",
        "taid",
        "smid",
        "spm",
        "yclid",
        "ref",
        "ref_src",
        "ref_url",
        "sr_share",
        "guccounter",
        "outputtype",
        "rss",
    }
)

_TRACKING_PARAM_PREFIXES: tuple[str, ...] = (
    "utm_",
    "ga_",
    "_ga",
    "_gl",
    "guce_",
    "ito",
    "at_",
)

_DOMAIN_TO_SOURCE: dict[str, str] = {
    "bbc.co.uk": "BBC News",
    "bbc.com": "BBC News",
    "feeds.bbci.co.uk": "BBC News",
    "npr.org": "NPR",
    "feeds.npr.org": "NPR",
    "theguardian.com": "The Guardian",
    "aljazeera.com": "Al Jazeera",
    "dw.com": "Deutsche Welle",
    "rss.dw.com": "Deutsche Welle",
    "france24.com": "France 24",
    "nytimes.com": "The New York Times",
    "rss.nytimes.com": "The New York Times",
    "euronews.com": "Euronews",
    "themoscowtimes.com": "The Moscow Times",
    "timesofindia.indiatimes.com": "The Times of India",
    "indiatimes.com": "The Times of India",
    "businessinsider.com": "Business Insider",
    "tehrantimes.com": "Tehran Times",
    "washingtonpost.com": "The Washington Post",
    "reuters.com": "Reuters",
    "bloomberg.com": "Bloomberg",
    "globaltimes.cn": "Global Times",
}

_NOISE_TAG_PATTERNS = re.compile(
    r"(cookie|consent|gdpr|newsletter|subscribe|subscription|paywall|"
    r"related[-_]?articles?|recommended|read[-_]?more|share[-_]?bar|social|"
    r"advert(isement)?|promo|banner|sidebar|comments?|footer|navbar|breadcrumb)",
    re.IGNORECASE,
)

_BOILERPLATE_LINE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"^(?:subscribe|sign up|register|log in|already a subscriber|"
        r"continue reading|unlock this article|support our journalism)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:we use cookies|this site uses cookies|manage cookies|"
        r"accept all cookies|cookie policy|privacy policy|terms of (?:use|service))\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:related (?:articles|stories|topics)|read more|more on this story|"
        r"recommended for you|trending now|most read|up next)\s*:?$",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:share (?:this|on)|follow us on|join us on|download our app|"
        r"get the latest news|stay informed)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:all rights reserved|copyright\s*[©(]|©\s*\d{4}|"
        r"our standards:\s*the thomson reuters trust principles)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:advertisement|sponsored content|promoted content|loading\.\.\.)\s*$",
        re.IGNORECASE,
    ),
    re.compile(
        r"^click here to\b",
        re.IGNORECASE,
    ),
)

_HTML_TAG_HINT = re.compile(r"<[a-zA-Z][^>]*>")
_MULTI_SPACE = re.compile(r"[ \t\r\f\v]+")
_MULTI_NEWLINE = re.compile(r"\n{3,}")


def canonicalize_url(url: str) -> str:
    """Return a deterministic canonical URL with tracking parameters removed."""
    raw = (url or "").strip()
    if not raw:
        return ""

    parsed = urlparse(raw)
    if not parsed.scheme and parsed.netloc:
        parsed = urlparse(f"https://{raw}")
    elif not parsed.scheme and not parsed.netloc:
        return raw

    scheme = parsed.scheme.lower()
    hostname = (parsed.hostname or "").lower()
    port = parsed.port
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        port = None
    netloc = f"{hostname}:{port}" if port else hostname

    path = re.sub(r"/{2,}", "/", parsed.path or "/")
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/")

    kept_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_PARAM_EXACT
        and not k.lower().startswith(_TRACKING_PARAM_PREFIXES)
    ]
    kept_params.sort(key=lambda item: (item[0], item[1]))
    query = urlencode(kept_params, doseq=True)

    return urlunparse((scheme, netloc, path, "", query, ""))


def normalize_published_at(
    value: object,
    *,
    fallback_now: bool = True,
) -> str:
    """Convert dates (datetime, struct_time, epoch, RFC2822/ISO strings) to UTC ISO-8601."""
    dt: datetime | None = None

    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, time.struct_time):
        dt = datetime(*value[:6], tzinfo=timezone.utc)
    elif isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(float(value), tz=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if text:
            try:
                dt = dateutil_parser.parse(text)
            except (ValueError, TypeError, OverflowError):
                dt = None

    if dt is None:
        if not fallback_now:
            return ""
        dt = datetime.now(timezone.utc)

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def infer_source_name(url: str, explicit_source: str = "") -> str:
    """Resolve a canonical outlet name from known newsroom domains or explicit metadata."""
    host = (urlparse(url or "").hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]

    for domain, display in _DOMAIN_TO_SOURCE.items():
        if host == domain or host.endswith(f".{domain}"):
            return display

    cleaned = _MULTI_SPACE.sub(" ", (explicit_source or "").strip())
    if cleaned and cleaned.lower() not in {"unknown", "rss", "gnews", "news"}:
        if not cleaned.startswith(("http://", "https://")):
            return cleaned

    if host:
        parts = host.split(".")
        label = parts[-2] if len(parts) >= 2 else parts[0]
        return label.replace("-", " ").title()
    return "Unknown Source"


def _strip_html_noise(raw_html: str) -> str:
    soup = BeautifulSoup(raw_html, "lxml")

    for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form", "button", "svg"]):
        tag.decompose()

    for element in list(soup.find_all(True)):
        attrs = getattr(element, "attrs", None)
        if not isinstance(attrs, dict):
            continue
        classes = attrs.get("class") or []
        if isinstance(classes, str):
            classes = [classes]
        marker = " ".join([str(attrs.get("id") or ""), *(str(c) for c in classes)])
        if marker.strip() and _NOISE_TAG_PATTERNS.search(marker):
            element.decompose()

    text = soup.get_text(separator="\n")
    return text


def clean_article_text(raw_text: str) -> str:
    """Strip HTML tags, cookie/newsletter/paywall boilerplate, and noisy whitespace."""
    if not raw_text:
        return ""

    text = raw_text
    if _HTML_TAG_HINT.search(text):
        text = _strip_html_noise(text)

    text = html.unescape(text)
    text = unicodedata.normalize("NFKC", text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")

    cleaned_lines: list[str] = []
    prev_normalized = ""

    for raw_line in text.split("\n"):
        line = _MULTI_SPACE.sub(" ", raw_line).strip()
        if not line:
            if cleaned_lines and cleaned_lines[-1] != "":
                cleaned_lines.append("")
            continue

        if any(pattern.search(line) for pattern in _BOILERPLATE_LINE_PATTERNS):
            continue

        # Drop very short standalone UI/breadcrumb fragments like "Home > World" or "Share"
        if len(line) <= 24 and (
            line.lower() in {"share", "print", "email", "save", "comment", "comments", "menu", "search", "advertisement"}
            or ">" in line and len(line.split(">")) >= 3
        ):
            continue

        norm_key = line.lower()
        if norm_key == prev_normalized:
            continue
        prev_normalized = norm_key
        cleaned_lines.append(line)

    joined = "\n".join(cleaned_lines).strip()
    joined = _MULTI_NEWLINE.sub("\n\n", joined)
    return joined


def compute_doc_id(canonical_url: str, source_name: str = "", title: str = "", published_at: str = "") -> str:
    """Return a deterministic LightRAG document ID safe for all backends and path checks."""
    key = canonical_url.strip() or f"{source_name.strip().lower()}|{title.strip().lower()}|{published_at.strip()}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]
    return f"news-{digest}"


def compute_content_hash(title: str, body_text: str) -> str:
    """Compute a normalized SHA-256 hash of headline + cleaned article body."""
    norm_title = _MULTI_SPACE.sub(" ", (title or "").strip().lower())
    norm_body = _MULTI_SPACE.sub(" ", (body_text or "").strip().lower())
    payload = f"{norm_title}\n{norm_body}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def normalize_article(raw: RawFeedItem) -> NewsArticle:
    """Normalize a raw RSS, GNews, or Newspaper4k item into a unified NewsArticle."""
    canonical = canonicalize_url(raw.canonical_url or raw.url)
    url = (raw.url or canonical).strip()
    title = clean_article_text(raw.title).replace("\n", " ").strip()
    source_name = infer_source_name(canonical or url, raw.source_name)
    published_at = normalize_published_at(raw.published_at, fallback_now=True)
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    summary = clean_article_text(raw.summary)
    body = clean_article_text(raw.body_text)
    if not body and summary:
        body = summary

    author = _MULTI_SPACE.sub(" ", (raw.author or "").strip()) or None
    category = (raw.category or "world").strip().lower() or "world"
    doc_id = compute_doc_id(canonical or url, source_name, title, published_at)
    content_hash = compute_content_hash(title, body)

    return NewsArticle(
        doc_id=doc_id,
        title=title,
        published_at=published_at,
        source_name=source_name,
        author=author,
        url=url,
        canonical_url=canonical or url,
        body_text=body,
        summary=summary,
        category=category,
        content_hash=content_hash,
        ingest_source=raw.ingest_source,
        fetched_at=fetched_at,
        metadata=dict(raw.metadata),
    )


def format_article_for_lightrag(article: NewsArticle) -> str:
    """Prepend structured source, publication date, URL, and headline context for LightRAG."""
    header = (
        f"Source: {article.source_name} | "
        f"Published: {article.published_at} | "
        f"URL: {article.canonical_url or article.url}\n"
        f"Headline: {article.title}"
    )

    sections: list[str] = [header]
    if article.summary and article.summary.strip() and article.summary.strip() not in article.body_text:
        sections.append(f"Summary: {article.summary.strip()}")
    if article.body_text.strip():
        sections.append(article.body_text.strip())
    return "\n\n".join(sections)
