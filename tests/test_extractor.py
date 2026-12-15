"""Hardcore unit tests for LLMExtractor JSON parsing, prompt caching, model routing, and bisection."""
import uuid

from server.config import settings
from server.ingestion.extractor import LLMExtractor, _extract_json_object
from server.models import Article, utc_now_iso


def test_extract_json_object_handles_think_tags_and_stray_braces():
    raw = (
        "<think>Consider {some: stray braces} and broken {json inside thoughts</think>\n"
        "Here is the {summary} output:\n"
        '{"entities": [{"id": "eu", "label": "European Union", "type": "organisation"}], '
        '"events": [], "relationships": [], "claims": []}\n'
        "Note: {trailing note}"
    )
    parsed = _extract_json_object(raw)
    assert parsed["entities"][0]["id"] == "eu"


def test_extractor_uses_extraction_model_and_omits_urls_from_prompt(monkeypatch):
    monkeypatch.setattr(settings, "extraction_model", "MiniMax-M3.1-Flash")
    monkeypatch.setattr(settings, "extraction_prompt_caching", True)

    captured_calls: list[dict] = []

    class MockTextBlock:
        type = "text"
        text = '{"entities": [], "events": [], "relationships": [], "claims": []}'

    class MockResp:
        content = [MockTextBlock()]

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            captured_calls.append(kwargs)
            return MockResp()

    extractor = LLMExtractor()
    monkeypatch.setattr(extractor.client, "messages", MockMessages())

    art = Article(
        id=str(uuid.uuid4()),
        url="https://secret-long-tracking-url.example.com/world/story-999",
        url_hash="h1",
        headline="Diplomatic Talks Begin",
        content_excerpt="Envoys met in Vienna to discuss energy transit.",
        published_at=utc_now_iso(),
        ingested_at=utc_now_iso(),
    )
    extractor.extract([art])

    assert len(captured_calls) == 1
    call = captured_calls[0]
    assert call["model"] == "MiniMax-M3.1-Flash"
    # Ephemeral prompt caching enabled on system prompt
    assert isinstance(call["system"], list)
    assert call["system"][0]["cache_control"] == {"type": "ephemeral"}
    # URL omitted from prompt to save tokens
    assert "secret-long-tracking-url" not in call["messages"][0]["content"]


def test_extractor_cache_control_fallback_only_on_400(monkeypatch):
    monkeypatch.setattr(settings, "extraction_prompt_caching", True)
    calls: list[dict] = []

    class Err400(Exception):
        status_code = 400

        def __str__(self):
            return "400 invalid cache_control"

    class MockTextBlock:
        type = "text"
        text = '{"entities": [{"id": "un", "label": "UN", "type": "organisation"}], "events": [], "relationships": [], "claims": []}'

    class MockResp:
        content = [MockTextBlock()]

    class MockMessages400:
        @staticmethod
        def create(**kwargs):
            calls.append(kwargs)
            if isinstance(kwargs["system"], list):
                raise Err400()
            return MockResp()

    extractor = LLMExtractor()
    monkeypatch.setattr(extractor.client, "messages", MockMessages400())
    art = Article(id="1", url="https://example.com/1", url_hash="h1", headline="H1")
    res = extractor.extract([art])
    assert len(calls) == 2
    assert isinstance(calls[1]["system"], str)
    assert res["entities"][0]["id"] == "un"

    # Now verify 500 Internal Server Error does NOT double-call without cache_control
    calls_500: list[dict] = []

    class Err500(Exception):
        status_code = 500

    class MockMessages500:
        @staticmethod
        def create(**kwargs):
            calls_500.append(kwargs)
            raise Err500("Internal Server Error")

    monkeypatch.setattr(extractor.client, "messages", MockMessages500())
    res500 = extractor.extract([art])
    assert len(calls_500) == 1
    assert res500["failed_article_count"] == 1


def test_extractor_bisects_on_batch_failure_to_isolate_poisoned_article(monkeypatch):
    monkeypatch.setattr(settings, "extractor_batch_size", 5)
    monkeypatch.setattr(settings, "extraction_prompt_caching", False)

    class MockTextBlock:
        def __init__(self, text):
            self.type = "text"
            self.text = text

    class MockResp:
        def __init__(self, text):
            self.content = [MockTextBlock(text)]

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            prompt = kwargs["messages"][0]["content"]
            # Multi-article batch fails with truncated invalid JSON
            if "from these 3 articles" in prompt:
                return MockResp('{"entities": [truncated')
            # Article 2 is the poisoned article
            if "Poisoned" in prompt:
                return MockResp("not json at all")
            if "Good One" in prompt:
                return MockResp('{"entities": [{"id": "good-1", "label": "Good 1", "type": "concept"}], "events": [], "relationships": [], "claims": [{"claim_text": "C1", "article_index": 1}]}')
            return MockResp('{"entities": [{"id": "good-3", "label": "Good 3", "type": "concept"}], "events": [], "relationships": [], "claims": [{"claim_text": "C3", "article_index": 1}]}')

    extractor = LLMExtractor()
    monkeypatch.setattr(extractor.client, "messages", MockMessages())

    a1 = Article(id="a1", url="https://ex.com/1", url_hash="h1", headline="Good One")
    a2 = Article(id="a2", url="https://ex.com/2", url_hash="h2", headline="Poisoned Article")
    a3 = Article(id="a3", url="https://ex.com/3", url_hash="h3", headline="Good Three")

    res = extractor.extract([a1, a2, a3])
    assert res["failed_article_count"] == 1
    assert a1.extraction_status == "extracted"
    assert a2.extraction_status == "failed"
    assert a3.extraction_status == "extracted"
    assert {e["id"] for e in res["entities"]} == {"good-1", "good-3"}
    assert [c["article_index"] for c in res["claims"]] == [1, 3]


def test_extractor_merges_entity_aliases_and_bounds_article_index(monkeypatch):
    monkeypatch.setattr(settings, "extractor_batch_size", 2)
    monkeypatch.setattr(settings, "extractor_max_concurrency", 1)
    monkeypatch.setattr(settings, "extraction_prompt_caching", False)

    class MockTextBlock:
        def __init__(self, text):
            self.type = "text"
            self.text = text

    class MockResp:
        def __init__(self, text):
            self.content = [MockTextBlock(text)]

    call_idx = 0

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            nonlocal call_idx
            call_idx += 1
            if call_idx == 1:
                return MockResp(
                    '{"entities": [{"id": "us", "label": "United States", "type": "country", "aliases": ["USA"]}], '
                    '"events": [], "relationships": [], "claims": [{"claim_text": "Out of range idx", "article_index": 99}]}'
                )
            return MockResp(
                '{"entities": [{"id": "us", "label": "U.S.", "type": "country", "description": "North American nation", "aliases": ["America"]}], '
                '"events": [], "relationships": [], "claims": []}'
            )

    extractor = LLMExtractor()
    monkeypatch.setattr(extractor.client, "messages", MockMessages())

    articles = [
        Article(id=f"a{i}", url=f"https://ex.com/{i}", url_hash=f"h{i}", headline=f"H{i}")
        for i in range(4)
    ]
    res = extractor.extract(articles)
    assert len(res["entities"]) == 1
    ent = res["entities"][0]
    assert ent["description"] == "North American nation"
    assert set(ent["aliases"]) >= {"USA", "America", "U.S."}
    # Out-of-bounds article_index 99 safely defaults to 1 (+ offset 0 = 1)
    assert res["claims"][0]["article_index"] == 1


def test_extractor_aborts_immediately_on_401_auth_error(monkeypatch):
    monkeypatch.setattr(settings, "extractor_batch_size", 2)
    monkeypatch.setattr(settings, "extractor_max_concurrency", 1)
    monkeypatch.setattr(settings, "extraction_prompt_caching", False)

    calls = 0

    class Err401(Exception):
        status_code = 401

        def __str__(self):
            return "Error code: 401 - {'type': 'error', 'error': {'type': 'authentication_error', 'message': 'invalid api key'}}"

    class MockMessages:
        @staticmethod
        def create(**kwargs):
            nonlocal calls
            calls += 1
            raise Err401()

    extractor = LLMExtractor()
    monkeypatch.setattr(extractor.client, "messages", MockMessages())

    articles = [
        Article(id=f"a{i}", url=f"https://ex.com/{i}", url_hash=f"h{i}", headline=f"H{i}")
        for i in range(6)
    ]
    res = extractor.extract(articles)
    # Must abort immediately on 401 instead of bisecting or hitting remaining chunks
    assert calls == 1
    assert res["failed_article_count"] == 6
    assert all(a.extraction_status == "failed" for a in articles)
