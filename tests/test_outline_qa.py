"""Tests for question extraction and collection-scoped Outline answers."""
import pytest

from src.outline_qa import (
    NO_OUTLINE_ANSWER,
    OutlineDocument,
    OutlineQA,
    extract_questions,
)


def make_qa(**kwargs):
    return FakeOutlineQA(
        outline_base_url="https://outline.test",
        outline_api_key="outline-key",
        collection_ids=kwargs.pop("collection_ids", ["collection-1"]),
        berget_api_base="https://api.test",
        berget_api_key="berget-key",
        model="test-model",
        **kwargs,
    )


def test_extracts_all_question_mark_questions_only():
    text = "A statement. What is the first question? Another statement! And the second one?"
    assert extract_questions(text) == [
        "What is the first question?",
        "And the second one?",
    ]
    assert extract_questions("No question mark here") == []


class FakeOutlineQA(OutlineQA):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.calls = []
        self.responses = []
        self.chat_calls = []

    async def _post(self, path, payload):
        self.calls.append((path, payload))
        return self.responses.pop(0)

    async def _chat(self, question, documents):
        self.chat_calls.append((question, documents))
        return "A grounded answer [1]."


@pytest.mark.asyncio
async def test_search_is_collection_scoped_and_fetches_full_documents():
    qa = FakeOutlineQA(
        outline_base_url="https://outline.test",
        outline_api_key="key",
        collection_ids=["collection-1"],
        berget_api_base="https://api.test",
        berget_api_key="key",
        model="model",
    )
    qa.responses = [
        {
            "data": [
                {"document": {"id": "doc-1", "collectionId": "collection-1"}},
                {"document": {"id": "doc-2", "collectionId": "collection-2"}},
            ]
        },
        {
            "data": {
                "id": "doc-1",
                "collectionId": "collection-1",
                "title": "Approved doc",
                "text": "The answer lives here.",
                "url": "/doc/approved",
            }
        },
    ]

    documents = await qa.search("Where is the answer?")

    assert [doc.id for doc in documents] == ["doc-1"]
    assert documents[0].url == "https://outline.test/doc/approved"
    assert qa.calls[0][1]["collectionId"] == "collection-1"
    assert qa.calls[1] == ("/api/documents.info", {"id": "doc-1"})


@pytest.mark.asyncio
async def test_document_collection_is_verified_again_on_fetch():
    qa = FakeOutlineQA(
        outline_base_url="https://outline.test",
        outline_api_key="key",
        collection_ids=["collection-1"],
        berget_api_base="https://api.test",
        berget_api_key="key",
        model="model",
    )
    qa.responses = [
        {"data": [{"document": {"id": "moved-doc"}}]},
        {
            "data": {
                "id": "moved-doc",
                "collectionId": "collection-2",
                "title": "No longer approved",
                "text": "Must not be used.",
            }
        },
    ]

    assert await qa.search("Question?") == []


@pytest.mark.asyncio
async def test_answer_uses_only_search_documents_and_returns_sources():
    qa = make_qa()

    async def fake_search(question):
        return [
            OutlineDocument(
                id="doc-1",
                title="Product handbook",
                text="The supported limit is 42.",
                url="https://outline.test/doc/handbook",
                collection_id="collection-1",
            )
        ]

    qa.search = fake_search
    answer = await qa.answer("What is the limit?")

    assert answer.text == "A grounded answer [1]."
    assert answer.sources[0].title == "Product handbook"
    question, documents = qa.chat_calls[0]
    assert question == "What is the limit?"
    assert documents == [
        {
            "marker": 1,
            "title": "Product handbook",
            "url": "https://outline.test/doc/handbook",
            "text": "The supported limit is 42.",
        }
    ]


@pytest.mark.asyncio
async def test_no_search_results_skips_llm_and_returns_explicit_not_found():
    qa = make_qa()

    async def fake_search(question):
        return []

    qa.search = fake_search
    answer = await qa.answer("Unknown question?")

    assert answer.text == NO_OUTLINE_ANSWER
    assert answer.sources == ()
    assert qa.chat_calls == []


@pytest.mark.asyncio
async def test_http_session_is_reused_and_closed(monkeypatch):
    instances = []

    class FakeResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def json(self):
            return {"data": []}

    class FakeSession:
        def __init__(self):
            self.closed = False
            self.calls = []
            instances.append(self)

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return FakeResponse()

        async def close(self):
            self.closed = True

    monkeypatch.setattr("src.outline_qa.aiohttp.ClientSession", FakeSession)
    qa = OutlineQA(
        outline_base_url="https://outline.test",
        outline_api_key="key",
        collection_ids=["collection-1"],
        berget_api_base="https://api.test",
        berget_api_key="key",
        model="model",
    )

    await qa._post("/api/documents.search", {"query": "First?"})
    await qa._post("/api/documents.search", {"query": "Second?"})
    await qa.close()

    assert len(instances) == 1
    assert len(instances[0].calls) == 2
    assert instances[0].closed
    assert qa._http is None
