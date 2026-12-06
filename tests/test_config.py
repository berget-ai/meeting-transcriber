"""Regression tests for language defaults and safe Outline feature gating."""
from dataclasses import replace

from src.config import config


def test_default_language_is_english_and_model_stays_pianissimo():
    assert config.languages == ["en"]
    assert config.tolk_source_lang == "en"
    assert config.model == "klang/pianissimo"


def test_outline_qa_requires_explicit_enable_key_and_collection_allowlist():
    assert not config.outline_qa_enabled
    configured = replace(
        config,
        outline_qa_requested=True,
        outline_api_key="",
        outline_collection_ids=[],
    )
    assert not configured.outline_qa_enabled
    configured = replace(
        configured,
        outline_api_key="read-only-key",
        outline_collection_ids=["approved-collection"],
    )
    assert configured.outline_qa_enabled
