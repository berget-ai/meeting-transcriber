"""Orchestrator: poll joined rooms for active MatrixRTC sessions, join, transcribe.

One CallTask per room with an active session; the task joins LiveKit, spawns
one RealtimeSession per remote audio track (per speaker) and posts completed
turns to the Matrix room from the bot account — as HTML-formatted thread
replies under a per-meeting root message. When the call ends the collected
transcript is renskriven (cleaned up/summarised) via the Berget LLM API and
posted in the same thread.
"""
from __future__ import annotations

import asyncio
import html
import logging
import secrets
import time
from dataclasses import dataclass, field
from typing import Any

from .config import config
from .matrixing import Matrixing, RtcDevice
from .outline_qa import OutlineAnswer, OutlineQA
from .rtc import CallRoom, fetch_sfu_credentials
from .summarize import summarize
from .tolk import INSIGHT_CATEGORIES, TolkClient, extract_insights, format_insight
from .transcribe import RealtimeSession
from .video_answers import LiveKitAnswerVideo, OutlineQAVideoWorker

log = logging.getLogger(__name__)


class SegmentPoster:
    """Coalesces consecutive utterances by the same speaker into ONE thread
    message (edited in place via m.replace); a new message starts when the
    speaker changes or the segment grows past max_chars."""

    def __init__(self, matrix: Matrixing, room_id: str, thread_root: str | None, max_chars: int = 3000):
        self.matrix = matrix
        self.room_id = room_id
        self.thread_root = thread_root
        self.max_chars = max_chars
        self.speaker: str | None = None
        self.event_id: str | None = None
        self.text = ""

    async def add(self, speaker: str, text: str) -> None:
        merged = f"{self.text} {text}".strip()
        if self.speaker == speaker and self.event_id and len(merged) <= self.max_chars:
            self.text = merged
            await self.matrix.edit_message(
                self.room_id,
                self.event_id,
                f"{speaker}: {self.text}",
                html=f"<b>{html.escape(speaker)}:</b> {html.escape(self.text)}",
            )
            return
        self.speaker = speaker
        self.text = text
        self.event_id = await self.matrix.post_message(
            self.room_id,
            f"{speaker}: {text}",
            html=f"<b>{html.escape(speaker)}:</b> {html.escape(text)}",
            thread_root=self.thread_root,
        )


@dataclass
class CallContext:
    """Shared per-call state between the call task and per-track tasks."""

    room_id: str
    thread_root: str | None = None
    transcript: list[str] = field(default_factory=list)
    started: float = field(default_factory=time.time)
    # Set once the LiveKit room connects — heartbeat target for audio pumps.
    call: Any | None = None
    # Set when the thread root exists — coalesces same-speaker utterances.
    poster: SegmentPoster | None = None
    # Tolk (LiveText): per-call session client, created when TOLK_INGEST_KEY
    # is set — gets every finalized turn + rolling insights upserts.
    tolk: TolkClient | None = None
    # Optional serialized Outline Q&A pipeline and its LiveKit video track.
    outline_qa: OutlineQAVideoWorker | None = None
    # Current RTC membership fingerprints and this participant's outbound key.
    rtc_devices: frozenset[RtcDevice] = frozenset()
    outline_media_key: bytes | None = field(default=None, repr=False)
    outline_media_key_index: int = -1
    outline_key_members: frozenset[RtcDevice] = frozenset()
    outline_key_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def add(self, speaker: str, text: str) -> None:
        self.transcript.append(f"{speaker}: {text}")

    def touch(self) -> None:
        if self.call is not None:
            self.call.touch()


class Bot:
    def __init__(self):
        self.cfg = config
        self.matrix = Matrixing(self.cfg)
        self.matrix.on_call_key = self._on_call_key
        self.calls: dict[str, asyncio.Task] = {}
        self.active_calls: dict[str, CallRoom] = {}
        self.call_contexts: dict[str, CallContext] = {}
        # Keys that arrived before the matching LiveKit connect (publishers
        # share their current key the moment they see our membership state).
        self.pending_keys: dict[str, list[tuple[str, str, bytes, int]]] = {}
        self.display_cache: dict[str, str] = {}
        self._prev_joined: set[str] = set()
        self._membership_guard: dict[str, float] = {}

    async def _on_call_key(
        self, room_id: str, sender: str, device_id: str, key: bytes, index: int
    ) -> None:
        # Our lk-jwt stack issues Legacy tokens → LiveKit identity is the
        # plain "{user_id}:{device_id}" form.
        identity = f"{sender}:{device_id}"
        call = self.active_calls.get(room_id)
        if call is not None:
            try:
                if call.set_participant_key(identity, key, index):
                    return
            except ValueError:
                log.warning("rejected invalid call key from %s", identity)
                return
        self.pending_keys.setdefault(room_id, []).append((sender, device_id, key, index))
        log.info("buffered call key from %s for %s (pre-connect)", identity, room_id)

    async def _sync_outline_video_encryption(
        self,
        ctx: CallContext,
        *,
        initialize: bool,
    ) -> None:
        """Distribute/rotate our key before publishing or RTC membership changes."""
        if not initialize and ctx.outline_media_key is None:
            return
        async with ctx.outline_key_lock:
            # Always fetch under the same lock as installation. A snapshot taken
            # earlier by tick() could otherwise overwrite a newer first publish.
            devices = await self.matrix.active_rtc_devices(ctx.room_id)
            current = frozenset(
                device
                for device in devices
                if (device.user_id, device.device_id)
                != (self.cfg.user_id, self.cfg.device_id)
            )
            ctx.rtc_devices = current
            if ctx.outline_media_key is None and not initialize:
                return
            if (
                ctx.outline_media_key is not None
                and ctx.outline_key_members == current
            ):
                return

            initial = ctx.outline_media_key is None
            index = 0 if initial else (ctx.outline_media_key_index + 1) % 255
            if (
                initial
                and not current
                and getattr(getattr(ctx.call, "room", None), "remote_participants", {})
            ):
                raise RuntimeError("No eligible MatrixRTC devices for outbound video key")
            key = secrets.token_bytes(32)
            recipients = sorted(current, key=lambda d: d.target)
            await self.matrix.distribute_call_key(ctx.room_id, key, index, recipients)
            # Element Call waits before using a rotated key so receivers have
            # the to-device event before frames encrypted with it arrive. This
            # also applies when the 255-slot index wraps back to zero.
            if not initial:
                await asyncio.sleep(1)
            if ctx.call is None:
                raise RuntimeError("Cannot install an outbound key before LiveKit connects")
            ctx.call.set_local_media_key(key, index)
            ctx.outline_media_key = key
            ctx.outline_media_key_index = index
            ctx.outline_key_members = current

    async def run(self) -> None:
        syncer = asyncio.ensure_future(self.matrix.sync_forever())
        health = asyncio.ensure_future(_start_health_server())
        try:
            while True:
                try:
                    await self.tick()
                except Exception:
                    log.exception("tick failed")
                await asyncio.sleep(self.cfg.poll_interval)
        finally:
            syncer.cancel()
            health.cancel()

    async def tick(self) -> None:
        await self.matrix.sweep_invited_rooms()
        joined = await self.matrix.joined_rooms()
        # Kick/leave detection: rooms we were in but no longer are → arm the
        # invite cooldown so we can't be bounced straight back in.
        prev = self._prev_joined
        for gone in prev - set(joined):
            if gone not in self.cfg.room_ids:
                self.matrix.invite_cooldowns[gone] = time.time()
                log.info("Departed room %s — invite cooldown armed", gone)
        self._prev_joined = set(joined)

        our_membership = f"{self.cfg.user_id}:{self.cfg.device_id}"
        for room_id in joined:
            try:
                sessions, _ = await self.matrix.active_rtc_state(room_id)
            except Exception:
                # One unreadable room must not stall discovery in later rooms.
                log.exception("[%s] MatrixRTC state fetch failed", room_id)
                continue
            ctx = self.call_contexts.get(room_id)
            if ctx is not None and ctx.outline_qa is not None:
                try:
                    await self._sync_outline_video_encryption(ctx, initialize=False)
                except Exception:
                    # A failed rotation keeps the previous key and is retried on
                    # the next poll without affecting transcription/other rooms.
                    log.exception("[%s] outbound call-key rotation failed", room_id)
            # msc3401 member state can hold stale entries until their
            # delayed-leave expires; a 5 s cool-down after each call keeps us
            # from re-joining instantly on those tails.
            if sessions and room_id not in self.calls:
                if len(self.calls) >= self.cfg.max_concurrent_calls:
                    log.warning(
                        "max_concurrent_calls=%d reached, not joining %s",
                        self.cfg.max_concurrent_calls, room_id,
                    )
                    continue
                log.info("Active MatrixRTC session in %s (%d source-lists); joining", room_id, len(sessions))
                self.calls[room_id] = asyncio.ensure_future(
                    self._call_task(room_id)
                )
            elif not sessions and room_id in self.calls:
                log.info("Session ended in %s", room_id)
            # Membership guard: any room member can overwrite our msc3401
            # state (PL 0 event type, Matrix doesn't auth state_key owners),
            # which silently cuts us out of key distribution. Republish.
            elif sessions and room_id in self.calls and not any(
                s.get("membershipID") == our_membership for s in sessions
            ):
                last = self._membership_guard.get(room_id, 0)
                if time.time() - last > 60:
                    log.warning("our call membership in %s was removed — republishing", room_id)
                    await self.matrix.set_call_membership(room_id, True)
                    self._membership_guard[room_id] = time.time()

    async def _call_task(self, room_id: str) -> None:
        call = CallRoom(room_id)
        ctx = CallContext(room_id)
        self.call_contexts[room_id] = ctx
        track_tasks: dict[tuple[str, str], asyncio.Task] = {}
        insights_task: asyncio.Task | None = None
        outline_answerer: OutlineQA | None = None
        try:
            # Force a real leave→join transition BEFORE connecting: publishers
            # only Olm-encrypt their current media key when they see a member
            # JOIN (or rotate on leave). A bot that re-connects with an
            # already-published membership looks unchanged and gets no keys —
            # its fresh LiveKit KeyProvider would stay empty (chiffertext in,
            # noise out). Clearing first makes the rejoin visible.
            await self.matrix.set_call_membership(room_id, False)
            openid = await self.matrix.openid_token()
            creds = await fetch_sfu_credentials(self.cfg.sfu_get_url, openid, room_id)
            await call.connect(creds["url"], creds["jwt"])
            self.active_calls[room_id] = call
            ctx.call = call
            # Advertise ourselves as a call member so other participants
            # Olm-encrypt their media keys to our device.
            await self.matrix.set_call_membership(room_id, True)
            for sender, device_id, key, index in self.pending_keys.pop(room_id, []):
                call.set_participant_key(f"{sender}:{device_id}", key, index)
            # Q&A gets a thread even when raw transcript posting is disabled:
            # its sourced text answer is the accessibility/failure fallback.
            if self.cfg.post_to_room or self.cfg.outline_qa_enabled:
                if self.cfg.post_to_room:
                    banner = (
                        "📝 Transcription active — audio is transcribed with "
                        "Berget Realtime. Replies are in this thread."
                    )
                else:
                    banner = "📚 Outline Q&A active — answers and sources appear in this thread."
                try:
                    ctx.thread_root = await self.matrix.post_message(room_id, banner)
                except Exception:
                    # Optional posting must never tear down audio transcription.
                    log.exception("[%s] meeting thread creation failed", room_id)
                if self.cfg.post_to_room:
                    ctx.poster = SegmentPoster(self.matrix, room_id, ctx.thread_root)
            # Tolk (LiveText): en session per samtal — länken postas i tråden,
            # segment och insikter pushas löpande. Kräver tråden för synlighet.
            if self.cfg.post_to_room and self.cfg.tolk_enabled and ctx.thread_root is not None:
                ctx.tolk = TolkClient(
                    self.cfg.tolk_base_url,
                    self.cfg.tolk_ingest_key,
                    self.cfg.tolk_source_lang,
                )
                if url := await ctx.tolk.create_session():
                    await self._post_tolk_link(ctx, url)
                insights_task = asyncio.ensure_future(self._insights_loop(ctx))

            if self.cfg.outline_qa_requested and not self.cfg.outline_qa_enabled:
                log.warning(
                    "Outline Q&A requested but disabled: OUTLINE_API_KEY and "
                    "OUTLINE_COLLECTION_IDS are also required"
                )
            if self.cfg.outline_qa_enabled:
                outline_answerer = OutlineQA(
                    outline_base_url=self.cfg.outline_base_url,
                    outline_api_key=self.cfg.outline_api_key,
                    collection_ids=self.cfg.outline_collection_ids,
                    berget_api_base=self.cfg.berget_api_base,
                    berget_api_key=self.cfg.berget_api_key,
                    model=self.cfg.outline_qa_model,
                    search_limit=self.cfg.outline_search_limit,
                )
                ctx.outline_qa = OutlineQAVideoWorker(
                    answerer=outline_answerer.answer,
                    video=LiveKitAnswerVideo(
                        call.room,
                        before_publish=lambda: self._sync_outline_video_encryption(
                            ctx, initialize=True
                        ),
                    ),
                    on_answer=lambda speaker, answer: self._post_outline_answer(
                        ctx, speaker, answer
                    ),
                    queue_size=self.cfg.outline_qa_queue_size,
                    dedup_seconds=self.cfg.outline_qa_dedup_seconds,
                )
                ctx.outline_qa.start()

            membership_refresh = time.time()
            empty_since: float | None = None
            while True:
                # Manage track tasks
                wanted = {
                    (p.identity, track.sid): (p, track, enc)
                    for p, track, enc in call.remote_audio()
                }
                for key in list(track_tasks):
                    if key not in wanted:
                        track_tasks.pop(key).cancel()
                for key, (participant, track, enc) in wanted.items():
                    if key not in track_tasks:
                        speaker = await self._speaker_name(room_id, participant)
                        log.info(
                            "[%s] subscribing audio track %s from %s (encryption_type=%d, 0=NONE)",
                            room_id, track.sid, participant.identity, enc,
                        )
                        track_tasks[key] = asyncio.ensure_future(
                            self._track_task(ctx, speaker, track)
                        )

                # Zombie-room exits: server closed the room instance under us
                # (disconnect event) or nothing at all has happened for a
                # long time — leave so tick() re-joins the fresh instance.
                if call.dead:
                    log.info("[%s] connection dead, leaving to rejoin", room_id)
                    return
                if call.stale(self.cfg.stale_seconds):
                    log.info(
                        "[%s] no LiveKit activity for %ds, rejoining",
                        room_id, self.cfg.stale_seconds,
                    )
                    return
                # Leave when everyone else is gone for a while
                if call.empty:
                    empty_since = empty_since or time.time()
                    if time.time() - empty_since > 60:
                        log.info("[%s] room idle for 60 s, leaving call", room_id)
                        return
                else:
                    empty_since = None
                # Keep the membership fresh (clients treat it as stale after
                # its 4 h `expires` window without a rewrite).
                if time.time() - membership_refresh > 1800:
                    await self.matrix.set_call_membership(room_id, True)
                    membership_refresh = time.time()
                await asyncio.sleep(2)
        except Exception:
            log.exception("[%s] call task failed", room_id)
        finally:
            if insights_task is not None:
                insights_task.cancel()
                await asyncio.gather(insights_task, return_exceptions=True)
            for t in track_tasks.values():
                t.cancel()
            if track_tasks:
                await asyncio.gather(*track_tasks.values(), return_exceptions=True)
            if ctx.outline_qa is not None:
                await ctx.outline_qa.close()
            if outline_answerer is not None:
                await outline_answerer.close()
            await call.close()
            self.active_calls.pop(room_id, None)
            self.call_contexts.pop(room_id, None)
            self.pending_keys.pop(room_id, None)
            ctx.outline_media_key = None
            try:
                await self.matrix.set_call_membership(room_id, False)
            except Exception:
                log.exception("[%s] membership clear failed", room_id)
            await self._close_call(ctx, int(time.time() - ctx.started))
            # Dedup-delay before allowing re-join on sticky sessions
            await asyncio.sleep(5)
            self.calls.pop(room_id, None)

    async def _post_tolk_link(self, ctx: CallContext, url: str, updated: bool = False) -> None:
        """Posts the tolk listen URL in the meeting thread (or its replacement
        when the tolk pod restarted and the session had to be recreated)."""
        if not self.cfg.post_to_room or ctx.thread_root is None:
            return
        prefix = "📡 Live captions + insights (new link)" if updated else "📡 Live captions + insights"
        try:
            await self.matrix.post_message(
                ctx.room_id,
                f"{prefix}: {url}",
                html=f'{prefix}: <a href="{html.escape(url)}">{html.escape(url)}</a>',
                thread_root=ctx.thread_root,
            )
        except Exception:
            log.exception("[%s] tolk link post failed", ctx.room_id)

    async def _insights_loop(self, ctx: CallContext) -> None:
        """Every TOLK_INSIGHTS_INTERVAL_SECONDS: extract rolling structured
        insights from the transcript so far and upsert them to tolk (one row
        per category — the panel updates in place instead of stacking)."""
        assert ctx.tolk is not None
        last_transcript_len = 0
        last_pushed: dict[str, str] = {}
        while True:
            await asyncio.sleep(self.cfg.tolk_insights_interval)
            # Hoppa över orörda eller alldeles för tunna transkript.
            if len(ctx.transcript) == last_transcript_len or len(ctx.transcript) < 3:
                continue
            last_transcript_len = len(ctx.transcript)
            data = await extract_insights(
                self.cfg.berget_api_base,
                self.cfg.berget_api_key,
                self.cfg.tolk_insights_model,
                ctx.transcript,
            )
            for key, kind in INSIGHT_CATEGORIES:
                items = data.get(key)
                if not items:
                    continue
                text = format_insight(items)
                if text == last_pushed.get(key):
                    continue
                new_url = await ctx.tolk.push_insight(kind, text, key)
                if new_url:
                    await self._post_tolk_link(ctx, new_url, updated=True)
                last_pushed[key] = text

    async def _post_outline_answer(
        self, ctx: CallContext, speaker: str, answer: OutlineAnswer
    ) -> None:
        """Accessible text companion to the video card, with clickable sources."""
        if ctx.thread_root is None:
            try:
                ctx.thread_root = await self.matrix.post_message(
                    ctx.room_id,
                    "📚 Outline Q&A active — answers and sources appear in this thread.",
                )
            except Exception:
                log.exception("[%s] Q&A thread retry failed", ctx.room_id)
                return
            if ctx.thread_root is None:
                return
        plain = (
            f"📚 Outline answer — {speaker}\n"
            f"Q: {answer.question}\n\n{answer.text}"
        )
        html_parts = [
            f"📚 <b>Outline answer</b> — {html.escape(speaker)}",
            f"<b>Q:</b> {html.escape(answer.question)}",
            html.escape(answer.text).replace("\n", "<br>"),
        ]
        if answer.sources:
            source_lines = [
                f"[{index}] {source.title}: {source.url}"
                for index, source in enumerate(answer.sources, start=1)
            ]
            plain += "\n\nSources:\n" + "\n".join(source_lines)
            html_parts.append("<b>Sources:</b>")
            html_parts.extend(
                f'[{index}] <a href="{html.escape(source.url, quote=True)}">'
                f"{html.escape(source.title)}</a>"
                for index, source in enumerate(answer.sources, start=1)
            )
        await self.matrix.post_message(
            ctx.room_id,
            plain,
            html="<br>".join(html_parts),
            thread_root=ctx.thread_root,
        )

    async def _close_call(self, ctx: CallContext, duration_s: int) -> None:
        """Post end-of-call notes: LLM renskrivning, raw transcript fallback."""
        room_id = ctx.room_id
        if not self.cfg.post_to_room or ctx.thread_root is None:
            return
        minutes = max(1, duration_s // 60)
        if not ctx.transcript:
            try:
                await self.matrix.post_message(
                    room_id,
                    "📝 Transcription ended — no speech was captured.",
                    thread_root=ctx.thread_root,
                )
            except Exception:
                log.exception("[%s] closing post failed", room_id)
            return

        summary_html = None
        if self.cfg.post_summary:
            summary_html = await summarize(
                self.cfg.berget_api_base,
                self.cfg.berget_api_key,
                self.cfg.summary_model,
                ctx.transcript,
            )
        # Fallback: råtranskriptet rakt av om LLM-renskrivningen misslyckas.
        if not summary_html:
            summary_html = "<br>".join(html.escape(line) for line in ctx.transcript)
        plain = f"📄 Meeting notes ({minutes} min)\n\n" + "\n".join(ctx.transcript)
        body = f"📄 <b>Meeting notes</b> ({minutes} min)<br>{summary_html}"
        try:
            await self.matrix.post_message(
                room_id,
                plain,
                html=body,
                thread_root=ctx.thread_root,
            )
        except Exception:
            log.exception("[%s] summary post failed", room_id)

    async def _track_task(self, ctx: CallContext, speaker: str, track) -> None:
        from livekit.rtc import AudioStream

        # AudioStream resamples/decodes internally; output is 24 kHz mono s16 PCM,
        # exactly the format our realtime session is configured for.
        stream = AudioStream(track, sample_rate=24000, num_channels=1)

        async def on_text(sp: str, text: str, final: bool) -> None:
            if not final:
                return
            log.info("[%s] %s: %s", ctx.room_id, sp, text)
            ctx.add(sp, text)
            if ctx.outline_qa is not None:
                ctx.outline_qa.submit(sp, text)
            if self.cfg.post_to_room and ctx.poster is not None:
                try:
                    await ctx.poster.add(sp, text)
                except Exception:
                    log.exception("[%s] transcript post failed", ctx.room_id)
            if ctx.tolk is not None:
                try:
                    new_url = await ctx.tolk.push_segment(sp, text)
                    if new_url:
                        await self._post_tolk_link(ctx, new_url, updated=True)
                except Exception:
                    log.exception("[%s] tolk segment push failed", ctx.room_id)

        session = RealtimeSession(self.cfg, speaker, on_text, on_audio=ctx.touch)
        try:
            await session.run(stream)
        finally:
            await session.close()
            await stream.aclose()

    async def _speaker_name(self, room_id: str, participant) -> str:
        ident = participant.identity
        if ident.startswith("@"):
            # Legacy token style identity: "@user:server:device"
            base = ident.split(":", 2)[0] + ":" + ident.split(":", 2)[1]
            if base not in self.display_cache:
                self.display_cache[base] = await self.matrix.display_name(room_id, base)
            return self.display_cache[base]
        # Slot-style identity (base64 hash) — no reliable matrix mapping server-side.
        return f"Participant {ident[:6]}"


async def _start_health_server(port: int = 8080) -> None:
    """Minimal /health for k8s probes (template convention)."""
    from aiohttp import web

    app = web.Application()
    app.router.add_get("/health", lambda request: web.Response(text="ok"))
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    bot = Bot()
    asyncio.run(bot.run())


if __name__ == "__main__":
    main()
