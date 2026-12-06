"""Render Outline answers and publish them as one LiveKit screen-share track."""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from livekit import rtc
from PIL import Image, ImageDraw, ImageFont

from .outline_qa import (
    OUTLINE_UNAVAILABLE,
    OutlineAnswer,
    extract_questions,
    question_key,
)

log = logging.getLogger(__name__)

VIDEO_WIDTH = 1280
VIDEO_HEIGHT = 720


def _font(size: int):
    # Pillow's embedded font keeps the production image free of font packages.
    return ImageFont.load_default(size=size)


def _ellipsize(draw: ImageDraw.ImageDraw, text: str, font, max_width: int, *, force: bool = False) -> str:
    if not force and draw.textlength(text, font=font) <= max_width:
        return text
    suffix = "…"
    while text and draw.textlength(text + suffix, font=font) > max_width:
        text = text[:-1]
    return text.rstrip() + suffix


def _wrapped_lines(
    draw: ImageDraw.ImageDraw,
    text: str,
    font,
    max_width: int,
    max_lines: int,
) -> list[str]:
    words = " ".join(text.split()).split(" ")
    lines: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip()
        if current and draw.textlength(candidate, font=font) > max_width:
            lines.append(current)
            current = word
            if len(lines) == max_lines:
                break
        else:
            current = candidate
    if len(lines) < max_lines and current:
        lines.append(current)
    if len(lines) > max_lines:
        lines = lines[:max_lines]
    consumed = " ".join(lines)
    normalized = " ".join(text.split())
    if lines and len(consumed) < len(normalized):
        lines[-1] = _ellipsize(draw, lines[-1], font, max_width, force=True)
    return [_ellipsize(draw, line, font, max_width) for line in lines]


def _draw_lines(draw, xy, lines, *, font, fill, line_height):
    x, y = xy
    for line in lines:
        draw.text((x, y), line, font=font, fill=fill)
        y += line_height


def render_answer_frame(
    speaker: str,
    answer: OutlineAnswer,
    *,
    width: int = VIDEO_WIDTH,
    height: int = VIDEO_HEIGHT,
) -> bytes:
    """Render one static RGBA answer card suitable for rtc.VideoFrame."""
    image = Image.new("RGBA", (width, height), "#0b1018")
    draw = ImageDraw.Draw(image)
    margin = 64
    text_width = width - 2 * margin
    draw.rounded_rectangle((0, 0, 12, height), fill="#8b5cf6")
    draw.text((margin, 40), "BERGET  /  OUTLINE ANSWER", font=_font(24), fill="#a8b3c7")

    question = f"{speaker}: {answer.question}" if speaker else answer.question
    question_lines = _wrapped_lines(draw, question, _font(36), text_width, 3)
    _draw_lines(draw, (margin, 96), question_lines, font=_font(36), fill="#ffffff", line_height=46)

    draw.line((margin, 244, width - margin, 244), fill="#2b3546", width=2)
    answer_lines = _wrapped_lines(draw, answer.text, _font(28), text_width, 8)
    _draw_lines(draw, (margin, 274), answer_lines, font=_font(28), fill="#edf2f7", line_height=38)

    if answer.sources:
        sources = "   ".join(
            f"[{index}] {source.title}" for index, source in enumerate(answer.sources, start=1)
        )
        source_lines = _wrapped_lines(draw, f"Sources: {sources}", _font(20), text_width, 2)
        _draw_lines(draw, (margin, height - 86), source_lines, font=_font(20), fill="#a8b3c7", line_height=28)
    return image.tobytes()


class LiveKitAnswerVideo:
    """Lazy, persistent screen-share publication; one instance per call."""

    def __init__(
        self,
        room,
        *,
        width: int = VIDEO_WIDTH,
        height: int = VIDEO_HEIGHT,
        frame_interval: float = 1.0,
        before_publish: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.room = room
        self.width = width
        self.height = height
        self.frame_interval = frame_interval
        self.before_publish = before_publish
        self.source = None
        self.publication = None
        self.latest_frame: bytes | None = None
        self.pump_task: asyncio.Task | None = None
        self.timestamp_us = 0

    async def show(self, speaker: str, answer: OutlineAnswer) -> None:
        if self.source is None:
            if self.before_publish is not None:
                await self.before_publish()
            source = rtc.VideoSource(self.width, self.height, is_screencast=True)
            published = False
            try:
                track = rtc.LocalVideoTrack.create_video_track("outline-answers", source)
                options = rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_SCREEN_SHARE)
                self.publication = await self.room.local_participant.publish_track(track, options)
                published = True
            finally:
                # CancelledError is BaseException on supported Python versions;
                # finally closes the native source on failure AND cancellation.
                if not published:
                    await source.aclose()
            self.source = source
        self.latest_frame = render_answer_frame(
            speaker, answer, width=self.width, height=self.height
        )
        if self.pump_task is None or self.pump_task.done():
            self.pump_task = asyncio.ensure_future(self._pump_frames())

    async def _pump_frames(self) -> None:
        """Repeat the latest card for late joiners and renewed subscriptions."""
        try:
            while self.source is not None:
                if self.latest_frame is not None:
                    frame = rtc.VideoFrame(
                        self.width,
                        self.height,
                        rtc.VideoBufferType.RGBA,
                        self.latest_frame,
                    )
                    self.source.capture_frame(frame, timestamp_us=self.timestamp_us)
                    self.timestamp_us += int(self.frame_interval * 1_000_000)
                await asyncio.sleep(self.frame_interval)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Outline answer video frame pump failed")

    async def close(self) -> None:
        if self.pump_task is not None:
            self.pump_task.cancel()
            await asyncio.gather(self.pump_task, return_exceptions=True)
            self.pump_task = None
        publication, source = self.publication, self.source
        self.publication = None
        self.source = None
        self.latest_frame = None
        if publication is not None:
            try:
                await self.room.local_participant.unpublish_track(publication.sid)
            except Exception:
                log.exception("Outline answer video unpublish failed")
        if source is not None:
            try:
                await source.aclose()
            except Exception:
                log.exception("Outline answer video source close failed")


@dataclass(frozen=True)
class _Question:
    speaker: str
    text: str
    key: str


Answerer = Callable[[str], Awaitable[OutlineAnswer]]
AnswerCallback = Callable[[str, OutlineAnswer], Awaitable[None]]


class OutlineQAVideoWorker:
    """Serialize all questions for a call without blocking transcription."""

    def __init__(
        self,
        *,
        answerer: Answerer,
        video,
        on_answer: AnswerCallback,
        queue_size: int = 4,
        dedup_seconds: int = 60,
    ) -> None:
        self.answerer = answerer
        self.video = video
        self.on_answer = on_answer
        self.dedup_seconds = dedup_seconds
        self.queue = asyncio.Queue(maxsize=max(1, queue_size))
        self.task: asyncio.Task | None = None
        self.closed = False
        self.inflight: set[str] = set()
        self.recent: dict[str, float] = {}

    def start(self) -> None:
        if self.task is None and not self.closed:
            self.task = asyncio.ensure_future(self._run())

    def submit(self, speaker: str, text: str) -> int:
        """Queue every detected question; return the number accepted."""
        if self.closed:
            return 0
        accepted = 0
        now = time.monotonic()
        for question in extract_questions(text):
            key = question_key(question)
            if key in self.inflight or now - self.recent.get(key, -float("inf")) < self.dedup_seconds:
                continue
            self.inflight.add(key)  # reserve before enqueue: callbacks share the event loop
            try:
                self.queue.put_nowait(_Question(speaker, question, key))
                accepted += 1
            except asyncio.QueueFull:
                self.inflight.discard(key)
                log.warning("Outline Q&A queue full; dropping question %.80r", question)
        # Bound TTL bookkeeping during long, question-heavy calls.
        if len(self.recent) > 256:
            cutoff = now - self.dedup_seconds
            self.recent = {key: ts for key, ts in self.recent.items() if ts >= cutoff}
        return accepted

    async def _run(self) -> None:
        while True:
            item = await self.queue.get()
            try:
                try:
                    answer = await self.answerer(item.text)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Outline answer generation failed")
                    answer = OutlineAnswer(item.text, OUTLINE_UNAVAILABLE)
                try:
                    await self.on_answer(item.speaker, answer)
                except Exception:
                    log.exception("Outline text answer post failed")
                try:
                    await self.video.show(item.speaker, answer)
                except Exception:
                    log.exception("Outline answer video update failed")
            finally:
                self.inflight.discard(item.key)
                self.recent[item.key] = time.monotonic()
                self.queue.task_done()

    async def close(self) -> None:
        self.closed = True
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
        # Resolve rejected-but-not-started work so queue.join() cannot hang and
        # no dedup reservations leak past the worker's lifetime.
        while True:
            try:
                item = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self.inflight.discard(item.key)
            self.queue.task_done()
        self.inflight.clear()
        await self.video.close()
