"""Tests for Outline answer video rendering, publication and queueing."""
import asyncio
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw

from src.main import Bot, CallContext
from src.outline_qa import OUTLINE_UNAVAILABLE, OutlineAnswer, OutlineSource
from src.video_answers import (
    VIDEO_HEIGHT,
    VIDEO_WIDTH,
    LiveKitAnswerVideo,
    OutlineQAVideoWorker,
    _font,
    _wrapped_lines,
    render_answer_frame,
)


def make_answer(text="A sourced answer [1]."):
    return OutlineAnswer(
        question="What does Outline say?",
        text=text,
        sources=(OutlineSource("Handbook", "https://outline.test/doc/handbook"),),
    )


def test_render_answer_frame_is_rgba_and_changes_with_answer():
    first = render_answer_frame("Ada", make_answer())
    second = render_answer_frame("Ada", make_answer("A different answer [1]."))

    assert len(first) == VIDEO_WIDTH * VIDEO_HEIGHT * 4
    assert first != second


def test_livekit_screen_share_publish_options_match_pinned_sdk():
    from livekit import rtc

    options = rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_SCREENSHARE)
    assert options.source == rtc.TrackSource.SOURCE_SCREENSHARE


def test_wrapped_lines_mark_omitted_text_with_ellipsis():
    draw = ImageDraw.Draw(Image.new("RGBA", (1280, 720)))
    lines = _wrapped_lines(draw, "many words " * 200, _font(28), 500, 3)
    assert len(lines) == 3
    assert lines[-1].endswith("…")


class FakeVideo:
    def __init__(self):
        self.shown = []
        self.closed = False

    async def show(self, speaker, answer):
        self.shown.append((speaker, answer))

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_worker_processes_every_question_and_suppresses_duplicates():
    answered = []
    posted = []
    video = FakeVideo()

    async def answerer(question):
        answered.append(question)
        await asyncio.sleep(0.01)
        return OutlineAnswer(question, "Answer")

    async def on_answer(speaker, answer):
        posted.append((speaker, answer.question))

    worker = OutlineQAVideoWorker(
        answerer=answerer,
        video=video,
        on_answer=on_answer,
        dedup_seconds=60,
    )
    assert worker.submit("Ada", "Statement. First question? Second question?") == 2
    assert worker.submit("Ada", "first question?") == 0
    worker.start()
    await asyncio.wait_for(worker.queue.join(), timeout=1)
    await worker.close()

    assert answered == ["First question?", "Second question?"]
    assert posted == [("Ada", "First question?"), ("Ada", "Second question?")]
    assert len(video.shown) == 2
    assert video.closed


@pytest.mark.asyncio
async def test_answer_failure_is_contained_and_shown_without_stopping_worker():
    video = FakeVideo()
    posted = []

    async def answerer(question):
        raise RuntimeError("backend unavailable")

    async def on_answer(speaker, answer):
        posted.append(answer)

    worker = OutlineQAVideoWorker(answerer=answerer, video=video, on_answer=on_answer)
    worker.submit("Ada", "Will this fail?")
    worker.start()
    await asyncio.wait_for(worker.queue.join(), timeout=1)
    await worker.close()

    assert posted[0].text == OUTLINE_UNAVAILABLE
    assert video.shown[0][1].text == OUTLINE_UNAVAILABLE


@pytest.mark.asyncio
async def test_close_resolves_queued_work_and_dedup_reservations():
    started = asyncio.Event()
    video = FakeVideo()

    async def answerer(question):
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def on_answer(speaker, answer):
        pass

    worker = OutlineQAVideoWorker(answerer=answerer, video=video, on_answer=on_answer)
    worker.submit("Ada", "First blocked question?")
    worker.submit("Ada", "Second queued question?")
    worker.start()
    await asyncio.wait_for(started.wait(), timeout=1)

    await worker.close()
    await asyncio.wait_for(worker.queue.join(), timeout=1)
    assert worker.inflight == set()
    assert video.closed


@pytest.mark.asyncio
async def test_livekit_video_publishes_screen_share_captures_and_cleans_up(monkeypatch):
    captured = []
    closed = []
    published = []
    unpublished = []
    prepared = []

    class FakeSource:
        def __init__(self, width, height, *, is_screencast):
            assert (width, height, is_screencast) == (VIDEO_WIDTH, VIDEO_HEIGHT, True)

        def capture_frame(self, frame, *, timestamp_us):
            captured.append((frame, timestamp_us))

        async def aclose(self):
            closed.append(True)

    class FakeFrame:
        def __init__(self, width, height, buffer_type, data):
            self.width = width
            self.height = height
            self.buffer_type = buffer_type
            self.data = data

    class FakeParticipant:
        async def publish_track(self, track, options):
            published.append((track, options))
            return SimpleNamespace(sid="video-track-1")

        async def unpublish_track(self, sid):
            unpublished.append(sid)

    fake_rtc = SimpleNamespace(
        VideoSource=FakeSource,
        LocalVideoTrack=SimpleNamespace(
            create_video_track=lambda name, source: SimpleNamespace(name=name, source=source)
        ),
        TrackPublishOptions=lambda *, source: SimpleNamespace(source=source),
        TrackSource=SimpleNamespace(SOURCE_SCREENSHARE="screen-share"),
        VideoFrame=FakeFrame,
        VideoBufferType=SimpleNamespace(RGBA="rgba"),
    )
    monkeypatch.setattr("src.video_answers.rtc", fake_rtc)
    room = SimpleNamespace(local_participant=FakeParticipant())

    async def before_publish():
        prepared.append(True)

    video = LiveKitAnswerVideo(
        room, frame_interval=0.005, before_publish=before_publish
    )

    await video.show("Ada", make_answer())
    await video.show("Ada", make_answer("Updated answer [1]."))
    await asyncio.sleep(0.02)
    await video.close()

    assert prepared == [True]  # key distribution runs once, before first publish
    assert published[0][0].name == "outline-answers"
    assert published[0][1].source == "screen-share"
    assert len(captured) >= 2  # latest frame repeats for late/new subscribers
    assert len(captured[0][0].data) == VIDEO_WIDTH * VIDEO_HEIGHT * 4
    timestamps = [timestamp for _, timestamp in captured]
    assert timestamps == sorted(timestamps)
    assert unpublished == ["video-track-1"]
    assert closed == [True]


@pytest.mark.asyncio
async def test_cancellation_during_publish_closes_video_source(monkeypatch):
    started = asyncio.Event()
    closed = []

    class FakeSource:
        def __init__(self, *args, **kwargs):
            pass

        async def aclose(self):
            closed.append(True)

    class FakeParticipant:
        async def publish_track(self, track, options):
            started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    fake_rtc = SimpleNamespace(
        VideoSource=FakeSource,
        LocalVideoTrack=SimpleNamespace(
            create_video_track=lambda name, source: SimpleNamespace(name=name)
        ),
        TrackPublishOptions=lambda *, source: SimpleNamespace(source=source),
        TrackSource=SimpleNamespace(SOURCE_SCREENSHARE="screen-share"),
    )
    monkeypatch.setattr("src.video_answers.rtc", fake_rtc)
    video = LiveKitAnswerVideo(SimpleNamespace(local_participant=FakeParticipant()))

    task = asyncio.ensure_future(video.show("Ada", make_answer()))
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await video.close()
    assert closed == [True]


@pytest.mark.asyncio
async def test_outline_text_fallback_does_not_depend_on_transcript_posting():
    posted = []

    async def post_message(room_id, body, **kwargs):
        posted.append((room_id, body, kwargs))
        return "$answer"

    fake_self = SimpleNamespace(matrix=SimpleNamespace(post_message=post_message))
    ctx = CallContext("!room:test", thread_root="$root")
    answer = OutlineAnswer(
        "Is <b>this</b> escaped?",
        "Yes, <script>unsafe</script> is escaped [1].",
        (OutlineSource("A <source>", "https://outline.test/doc/a?x=1&y=2"),),
    )

    await Bot._post_outline_answer(fake_self, ctx, "Ada", answer)

    assert len(posted) == 1
    _, body, kwargs = posted[0]
    assert kwargs["thread_root"] == "$root"
    assert "<script>" not in kwargs["html"]
    assert "&lt;script&gt;" in kwargs["html"]
    assert "https://outline.test/doc/a?x=1&y=2" in body


@pytest.mark.asyncio
async def test_outline_thread_creation_failure_is_contained_and_retried():
    attempts = 0
    posted = []

    async def post_message(room_id, body, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("Matrix unavailable")
        posted.append((body, kwargs))
        return "$root" if attempts == 2 else "$answer"

    fake_self = SimpleNamespace(matrix=SimpleNamespace(post_message=post_message))
    ctx = CallContext("!room:test")
    answer = make_answer()

    await Bot._post_outline_answer(fake_self, ctx, "Ada", answer)
    assert ctx.thread_root is None
    assert posted == []

    await Bot._post_outline_answer(fake_self, ctx, "Ada", answer)
    assert ctx.thread_root == "$root"
    assert len(posted) == 2
    assert posted[-1][1]["thread_root"] == "$root"
