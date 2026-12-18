"""Offline tests for news text cleaning, URL canonicalization, and prompt profile."""

from __future__ import annotations

import time
from datetime import datetime, timezone

import pytest

from lightrag.news.cleaner import (
    canonicalize_url,
    clean_article_text,
    format_article_for_lightrag,
    infer_source_name,
    normalize_article,
    normalize_published_at,
)
from lightrag.news.config import DEFAULT_NEWS_PROMPT_FILE
from lightrag.news.models import RawFeedItem
from lightrag.prompt import (
    resolve_entity_extraction_prompt_profile,
    validate_entity_extraction_prompt_profile_for_mode,
)


pytestmark = pytest.mark.offline


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        (
            "https://www.reuters.com/world/europe/ecb-rate-2026/?utm_source=rss&fbclid=xyz#section1",
            "https://www.reuters.com/world/europe/ecb-rate-2026",
        ),
        (
            "HTTP://feeds.bbci.co.uk:80/news/world/rss.xml?b=2&a=1&gclid=99",
            "http://feeds.bbci.co.uk/news/world/rss.xml?a=1&b=2",
        ),
        (
            "https://www.bloomberg.com/",
            "https://www.bloomberg.com/",
        ),
    ],
)
def test_canonicalize_url_strips_tracking_and_normalizes(raw_url: str, expected: str):
    assert canonicalize_url(raw_url) == expected


@pytest.mark.parametrize(
    ("raw_date", "expected"),
    [
        ("Wed, 16 Dec 2026 14:30:00 GMT", "2026-12-16T14:30:00Z"),
        ("2026-12-16T20:00:00+05:30", "2026-12-16T14:30:00Z"),
        (datetime(2026, 12, 16, 14, 30, 0, tzinfo=timezone.utc), "2026-12-16T14:30:00Z"),
        (time.struct_time((2026, 12, 16, 14, 30, 0, 2, 350, 0)), "2026-12-16T14:30:00Z"),
    ],
)
def test_normalize_published_at_to_utc_iso(raw_date, expected: str):
    assert normalize_published_at(raw_date, fallback_now=False) == expected


def test_clean_article_text_removes_html_boilerplate_and_paywall_noise():
    raw_html = """
    <html>
      <body>
        <nav>Home > World > Europe</nav>
        <div class="cookie-banner">We use cookies to improve your experience.</div>
        <article>
          <p>Central bank officials met in Frankfurt on Wednesday to review inflation trends.</p>
          <p>Subscribe to our newsletter for daily briefings.</p>
          <p>Policy rates remained unchanged at 2.5 percent after unanimous agreement.</p>
        </article>
        <aside class="related-articles">Related articles: Read more here</aside>
        <footer>All rights reserved. Privacy Policy</footer>
      </body>
    </html>
    """
    cleaned = clean_article_text(raw_html)
    assert "Central bank officials met in Frankfurt" in cleaned
    assert "Policy rates remained unchanged at 2.5 percent" in cleaned
    assert "cookie" not in cleaned.lower()
    assert "newsletter" not in cleaned.lower()
    assert "Related articles" not in cleaned
    assert "All rights reserved" not in cleaned


def test_normalize_and_format_article_prepends_structured_metadata_header():
    raw = RawFeedItem(
        url="https://www.reuters.com/world/summit-2026?utm_medium=social",
        title="Global Leaders Convene for Climate Accord",
        source_name="",
        author="Jane Doe",
        published_at="2026-12-16T14:30:00Z",
        summary="Ministers agreed on new grid investments.",
        body_text="Ministers from 40 nations signed a clean-grid pledge in Geneva on Wednesday.",
        category="World",
        ingest_source="rss",
    )
    article = normalize_article(raw)
    assert article.doc_id.startswith("news-")
    assert article.source_name == "Reuters"
    assert article.canonical_url == "https://www.reuters.com/world/summit-2026"
    assert article.category == "world"

    formatted = format_article_for_lightrag(article)
    assert formatted.startswith(
        "Source: Reuters | Published: 2026-12-16T14:30:00Z | URL: https://www.reuters.com/world/summit-2026\n"
        "Headline: Global Leaders Convene for Climate Accord\n\n"
    )
    assert "Summary: Ministers agreed on new grid investments." in formatted
    assert "clean-grid pledge in Geneva" in formatted


def test_infer_source_name_handles_configured_newsrooms():
    assert infer_source_name("http://feeds.bbci.co.uk/news/world/rss.xml") == "BBC News"
    assert infer_source_name("https://www.globaltimes.cn/page/202612/123.shtml") == "Global Times"
    assert infer_source_name("https://www.washingtonpost.com/world/story") == "The Washington Post"


@pytest.mark.parametrize("use_json", [False, True])
def test_news_entity_prompt_profile_validates_for_both_modes(use_json: bool):
    profile = resolve_entity_extraction_prompt_profile(
        {"entity_type_prompt_file": DEFAULT_NEWS_PROMPT_FILE},
        use_json=use_json,
    )
    validated = validate_entity_extraction_prompt_profile_for_mode(
        profile, use_json=use_json, prompt_file_name=DEFAULT_NEWS_PROMPT_FILE
    )
    guidance = validated["entity_types_guidance"]
    for entity_type in ("Person", "Organization", "Location", "Event"):
        assert entity_type in guidance
    assert "- Date:" not in guidance
    if not use_json:
        rendered = "\n".join(validated["entity_extraction_examples"]).format(
            tuple_delimiter="<|#|>",
            completion_delimiter="<|COMPLETE|>",
        )
        assert "<|#|>" in rendered
        assert "<|COMPLETE|>" in rendered
        assert "<|#|>Date<|#|>" not in rendered
    else:
        assert '"type": "Date"' not in "\n".join(
            validated["entity_extraction_json_examples"]
        )
