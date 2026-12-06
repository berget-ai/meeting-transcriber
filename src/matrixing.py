"""Matrix client operations: invites, room membership state, posting text,
E2EE device keys (vodozemac) and MatrixRTC call-key reception/distribution."""
from __future__ import annotations

import asyncio
import base64
import logging
import os
from dataclasses import dataclass
from typing import Any, Callable, Awaitable

import aiohttp
import time

from nio import AsyncClient, AsyncClientConfig, RoomMessageText
from nio.api import Api
from nio.crypto import TrustState
from nio.crypto.olm_machine import Olm
from nio.event_builders.direct_messages import ToDeviceMessage
from nio.events.to_device import OlmEvent, UnknownToDeviceEvent
from nio.exceptions import OlmUnverifiedDeviceError
from nio.responses import (
    KeysClaimError,
    KeysQueryError,
    KeysQueryResponse,
    RoomSendError,
    ToDeviceError,
)

from .config import Config

log = logging.getLogger(__name__)

MSC3401_MEMBER = "org.matrix.msc3401.call.member"
CALL_KEYS_EVENT = "io.element.call.encryption_keys"
CALL_KEY_RING_SIZE = 255  # LiveKit native currently clamps a 256 request to 255 slots.


@dataclass(frozen=True)
class RtcDevice:
    """One live MatrixRTC membership and its authenticated Olm target."""

    user_id: str
    device_id: str
    membership_id: str
    created_ts: int

    @property
    def target(self) -> tuple[str, str]:
        return self.user_id, self.device_id


def build_call_key_content(
    room_id: str,
    user_id: str,
    device_id: str,
    key: bytes,
    index: int,
) -> dict[str, Any]:
    """Legacy MatrixRTC per-participant key event, compatible with Element Call."""
    if len(key) not in (16, 32) or not 0 <= index < CALL_KEY_RING_SIZE:
        raise ValueError("Invalid MatrixRTC media key or key-ring index")
    member_id = f"{user_id}:{device_id}"
    media_key = {"key": base64.b64encode(key).decode("ascii"), "index": index}
    return {
        "room_id": room_id,
        "member_id": member_id,
        "member": {"id": member_id, "claimed_device_id": device_id},
        "media_key": media_key,
        "keys": media_key,  # deprecated duplicate retained by matrix-js-sdk
    }


def _patch_olm_custom_events() -> None:
    """nio 0.26 decrypts Olm to-device events but DROPS any payload whose type
    it doesn't know (m.room_key/m.forwarded_room_key/m.dummy only) — the event
    is consumed from the ratchet and no callback fires. Element Call's
    io.element.call.encryption_keys hits exactly that path. Wrap the payload
    in UnknownToDeviceEvent instead so add_to_device_callback can see it."""
    original = Olm._handle_olm_event

    def patched(self, sender, sender_key, payload):
        if payload.get("type") == CALL_KEYS_EVENT:
            log.info("decrypted %s from %s", CALL_KEYS_EVENT, payload.get("sender"))
            return UnknownToDeviceEvent(
                payload, payload.get("sender", sender), payload["type"]
            )
        return original(self, sender, sender_key, payload)

    Olm._handle_olm_event = patched


def _patch_olm_debug_logging() -> None:
    """DEBUG: log every incoming Olm event's sender + target curve keys vs our
    current identity key. Answers the question 'which key do senders encrypt
    to?' when decryption fails with 'doesn't contain ciphertext for our key'.
    Also logs the type of every successfully decrypted to-device payload."""
    original_decrypt_event = Olm.decrypt_event
    original_handle = Olm._handle_olm_event

    def patched_decrypt_event(self, event, room_id=None):
        if isinstance(event, OlmEvent):
            own = self.account.identity_keys["curve25519"]
            targets = list(getattr(event, "ciphertext", {}).keys())
            log.info(
                "olm rx: sender=%s sender_key=%.8s targets=%s own=%.8s match=%s",
                getattr(event, "sender", "?"),
                getattr(event, "sender_key", "?"),
                [f"{t:.8}" for t in targets],
                own,
                own in targets,
            )
        return original_decrypt_event(self, event, room_id)

    def patched_handle(self, sender, sender_key, payload):
        if payload.get("type") != CALL_KEYS_EVENT:
            log.info(
                "olm decrypted: type=%s sender=%s",
                payload.get("type"), payload.get("sender", sender),
            )
        return original_handle(self, sender, sender_key, payload)

    Olm.decrypt_event = patched_decrypt_event
    Olm._handle_olm_event = patched_handle


class Matrixing:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        _patch_olm_custom_events()
        _patch_olm_debug_logging()
        # nio's peewee store does not create the parent dir itself.
        os.makedirs(cfg.store_path, exist_ok=True)
        pickle_key = cfg.pickle_key or cfg.access_token
        if not cfg.pickle_key:
            log.warning(
                "NIO_PICKLE_KEY unset — store pickled with the access token it "
                "protects (defense-in-depth gap; set it in OpenBao)"
            )
        config = AsyncClientConfig(
            encryption_enabled=True,
            store_sync_tokens=True,
            pickle_key=pickle_key,
        )
        self.client = AsyncClient(
            cfg.homeserver,
            cfg.user_id,
            device_id=cfg.device_id or None,
            store_path=cfg.store_path,
            config=config,
        )
        self.client.restore_login(
            user_id=cfg.user_id,
            device_id=cfg.device_id,
            access_token=cfg.access_token,
        )
        self.client.add_to_device_callback(self._on_to_device, UnknownToDeviceEvent)
        self.client.add_event_callback(self._on_room_message, RoomMessageText)
        # Set by main.Bot: (room_id, sender, claimed_device_id, key_bytes, index)
        self.on_call_key: Callable[[str, str, str, bytes, int], Awaitable[None]] | None = None
        # room_id → epoch when we left/were kicked; re-invites are refused
        # during cfg.invite_cooldown_seconds (kick-respect).
        self.invite_cooldowns: dict[str, float] = {}
        # Stable created_ts across 30-minute membership refreshes; replacing it
        # would make Element Call treat every refresh as a new RTC membership.
        self._call_membership_created: dict[str, int] = {}
        # Serialize query+claim across calls sharing this nio client/store.
        self._call_key_session_lock = asyncio.Lock()
        # ClientSession is created lazily: it must exist inside a running
        # event loop, so __init__ (called synchronously) cannot own it.
        self._http: aiohttp.ClientSession | None = None

    async def _on_room_message(self, room, event) -> None:
        """Leave command: any room member can evict the bot by chat."""
        sender = getattr(event, "sender", "")
        if sender == self.cfg.user_id:
            return
        body = (getattr(event, "body", "") or "").strip().lower()
        if body not in ("!transcriber leave", "!transkriber leave", "!transcriber lämna"):
            return
        log.info("leave command from %s in %s", sender, room.room_id)
        try:
            await self.post_message(
                room.room_id,
                "Okay — I'll leave the room and stop transcribing here. 👋",
            )
        except Exception:
            pass
        try:
            await self.client.room_leave(room.room_id)
        except Exception:
            log.exception("room_leave failed for %s", room.room_id)

    async def _on_to_device(self, event: UnknownToDeviceEvent) -> None:
        if event.type != CALL_KEYS_EVENT or self.on_call_key is None:
            return
        parsed = parse_call_key_event(event.source.get("content", {}))
        if parsed is None:
            log.warning("malformed %s from %s", CALL_KEYS_EVENT, event.sender)
            return
        room_id, device_id, key_bytes, index = parsed
        await self.on_call_key(room_id, event.sender, device_id, key_bytes, index)

    async def _session(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession(
                headers={"Authorization": f"Bearer {self.cfg.access_token}"}
            )
        return self._http

    async def sync_forever(self) -> None:
        first = True
        while True:
            try:
                # Raw sync() (not client.sync_forever) → we must drive key
                # uploads ourselves (identity keys + one-time keys on first
                # run, OTK top-ups later). Without this nobody can Olm-encrypt
                # call keys to us.
                if self.client.should_upload_keys:
                    await self.client.keys_upload()
                # First sync after boot needs full_state: with a persisted
                # store the resumed sync token yields zero room frames, and
                # nio's joined_rooms cache would stay empty forever.
                resp = await self.client.sync(timeout=15_000, full_state=first)
                first = False
                # nio types SyncResponse.rooms as a Rooms dataclass, not dict
                invites = getattr(resp.rooms, "invite", None) or {}
                for room_id in invites:
                    try:
                        await self._handle_invite(room_id)
                    except Exception:
                        log.exception("invite handling failed for %s", room_id)
            except Exception:
                log.exception("sync failed")
                await asyncio.sleep(5)
            await asyncio.sleep(1)

    async def sweep_invited_rooms(self) -> None:
        """Safety net: nio keeps invited rooms in client.invited_rooms even
        if a sync frame was missed — join any allowed one."""
        for room_id in list(getattr(self.client, "invited_rooms", {}) or []):
            try:
                await self._handle_invite(room_id)
            except Exception:
                log.exception("sweep-invite handling failed for %s", room_id)

    def inviter_allowed(self, inviter: str | None) -> bool:
        """Invite policy: exact user match, else same-homeserver (suffix)."""
        if not inviter:
            return False
        if inviter in self.cfg.accept_invites_from:
            return True
        server = inviter.rsplit(":", 1)[-1]
        return server in self.cfg.allowed_inviter_homeservers

    async def _handle_invite(self, room_id: str) -> None:
        if room_id in self.client.rooms:
            return  # already joined
        if room_id in self.cfg.room_ids:
            await self._join_and_greet(room_id)
            return
        # Kick/leave respect: refuse re-invites during the cooldown window.
        cooled = self.invite_cooldowns.get(room_id)
        if cooled and time.time() - cooled < self.cfg.invite_cooldown_seconds:
            log.info("Ignoring re-invite to %s (cooldown)", room_id)
            return
        # Circuit breaker: bounded blast radius for invite abuse.
        if len(await self.joined_rooms()) >= self.cfg.max_rooms:
            log.warning("Ignoring invite to %s (max_rooms=%d)", room_id, self.cfg.max_rooms)
            return
        inviter = None
        try:
            # The bot's m.room.member state event for an invite is authored by
            # the inviter, so its sender field identifies who to check.
            resp = await self.client.room_get_state_event(room_id, "m.room.member", self.cfg.user_id)
            inviter = getattr(resp, "sender", None)
        except Exception:
            pass
        if not self.inviter_allowed(inviter):
            log.info("Ignoring invite to %s (inviter %r not allowed)", room_id, inviter)
            return
        await self._join_and_greet(room_id)

    async def _join_and_greet(self, room_id: str) -> None:
        log.info("Joining invited room %s", room_id)
        resp = await self.client.join(room_id)
        if getattr(resp, "message", None):
            log.warning("join(%s) returned %s", room_id, resp.message)
            return
        try:
            await self.post_message(
                room_id,
                "📝 Transcription bot added. I transcribe video calls in this "
                "room and post text + meeting notes in threads. Type "
                "`!transcriber leave` or remove me to stop.",
            )
        except Exception:
            log.exception("greeting post failed in %s", room_id)

    async def joined_rooms(self) -> list[str]:
        # Authoritative REST lookup instead of nio's cache: with a resumed
        # sync token the cache can lag/empty even when full_state ran.
        http = await self._session()
        url = f"{self.cfg.homeserver}/_matrix/client/v3/joined_rooms"
        rooms = set(self.cfg.room_ids)
        try:
            async with http.get(url) as resp:
                if resp.status == 200:
                    rooms.update((await resp.json()).get("joined_rooms", []))
        except Exception:
            log.exception("joined_rooms fetch failed, falling back to nio cache")
            rooms.update(self.client.rooms.keys())
        return sorted(rooms)

    async def active_rtc_state(self, room_id: str) -> tuple[list[dict[str, Any]], list[RtcDevice]]:
        """Return call membership contents plus authenticated, unexpired devices."""
        http = await self._session()
        url = f"{self.cfg.homeserver}/_matrix/client/v3/rooms/{room_id}/state"
        async with http.get(url) as resp:
            if resp.status != 200:
                # Unknown membership must never look like an authoritative empty
                # call: that would rotate video to a key no recipient received.
                raise RuntimeError(f"Matrix room-state fetch returned HTTP {resp.status}")
            events = await resp.json()
        return extract_sessions(events), extract_rtc_devices(events)

    async def active_rtc_sessions(self, room_id: str) -> list[dict[str, Any]]:
        """Active per-device MSC3401 call.member contents (may be [])."""
        try:
            sessions, _ = await self.active_rtc_state(room_id)
        except RuntimeError:
            return []
        return sessions

    async def active_rtc_devices(self, room_id: str) -> list[RtcDevice]:
        _, devices = await self.active_rtc_state(room_id)
        return devices

    async def distribute_call_key(
        self,
        room_id: str,
        key: bytes,
        index: int,
        recipients: list[RtcDevice],
    ) -> None:
        """Olm-encrypt one outbound media key to the selected RTC devices.

        No key material is logged. Any failed recipient aborts the rollout so
        the caller keeps using its previous key and can retry the complete set.
        """
        targets = sorted(
            {
                (device.user_id, device.device_id)
                for device in recipients
                if (device.user_id, device.device_id)
                != (self.cfg.user_id, self.cfg.device_id)
            }
        )
        if not targets:
            return
        content = build_call_key_content(
            room_id, self.cfg.user_id, self.cfg.device_id, key, index
        )
        await self._prepare_call_key_sessions(targets)
        for user_id, device_id in targets:
            device = next(
                (
                    candidate
                    for candidate in self.client.device_store.active_user_devices(user_id)
                    if candidate.device_id == device_id
                ),
                None,
            )
            if device is None:
                raise RuntimeError(f"Missing Olm device for {user_id}:{device_id}")
            if device.trust_state == TrustState.unset:
                # Match the bot's existing TOFU policy, but only for the exact
                # RTC recipient rather than verifying every known device.
                self.client.verify_device(device)
            if device.trust_state != TrustState.verified:
                raise RuntimeError(f"Untrusted Olm device for {user_id}:{device_id}")
            session = self.client.olm.session_store.get(device.curve25519)
            if session is None:
                raise RuntimeError(f"Missing Olm session for {user_id}:{device_id}")
            # nio 0.26 has no public encrypt-to-device helper. Keep the private
            # call isolated here; it adds authenticated sender/recipient fields.
            encrypted = self.client.olm._olm_encrypt(
                session, device, CALL_KEYS_EVENT, content
            )
            message = ToDeviceMessage(
                type="m.room.encrypted",
                recipient=user_id,
                recipient_device=device_id,
                content=encrypted,
            )
            response = await self.client.to_device(message)
            if isinstance(response, ToDeviceError):
                raise RuntimeError(
                    f"Call-key send failed for {user_id}:{device_id}: {response.status_code}"
                )
        log.info("distributed call media key index %d to %d RTC devices", index, len(targets))

    async def _prepare_call_key_sessions(self, targets: list[tuple[str, str]]) -> None:
        """Ensure device keys and Olm sessions only for selected RTC devices."""
        async with self._call_key_session_lock:
            users = sorted({user_id for user_id, _ in targets})
            # AsyncClient.keys_query() uses a shared, ever-growing user set.
            # Build the request explicitly so unrelated rooms/users are excluded.
            method, path, data = Api.keys_query(self.client.access_token, users)
            response = await self.client._send(KeysQueryResponse, method, path, data)
            if isinstance(response, KeysQueryError):
                raise RuntimeError(f"Device-key query failed: {response.status_code}")
            wanted = set(targets)
            missing = self.client.olm.get_missing_sessions(users)
            missing = {
                user_id: [
                    device_id
                    for device_id in device_ids
                    if (user_id, device_id) in wanted
                ]
                for user_id, device_ids in missing.items()
            }
            missing = {user_id: ids for user_id, ids in missing.items() if ids}
            if missing:
                response = await self.client.keys_claim(missing)
                if isinstance(response, KeysClaimError):
                    raise RuntimeError(f"Olm one-time-key claim failed: {response.status_code}")

    async def openid_token(self) -> dict[str, Any]:
        http = await self._session()
        url = f"{self.cfg.homeserver}/_matrix/client/v3/user/{self.cfg.user_id}/openid/request_token"
        async with http.post(url, json={}) as resp:
            resp.raise_for_status()
            return await resp.json()

    async def post_message(
        self,
        room_id: str,
        body: str,
        html: str | None = None,
        thread_root: str | None = None,
    ) -> str | None:
        """Post a message (plain or HTML-formatted, optionally as thread reply).

        Returns the new event id (transcript thread root). Element renders
        `formatted_body` (org.matrix.custom.html) instead of `body` when given.
        """
        content: dict[str, Any] = {"msgtype": "m.text", "body": body}
        if html:
            content["format"] = "org.matrix.custom.html"
            content["formatted_body"] = html
        if thread_root:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": thread_root,
                # Without is_falling_back Element renders the reply fallback
                # as a normal quote-reply in the main timeline instead of
                # grouping the message into the thread view.
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": thread_root},
            }
        return await self._send_content(room_id, content)

    async def edit_message(
        self,
        room_id: str,
        target_event_id: str,
        body: str,
        html: str | None = None,
    ) -> str | None:
        """Replace a previous message's content (m.replace edit).

        Used to grow the current speaker's transcript segment in place
        instead of spamming one thread message per utterance."""
        new_content: dict[str, Any] = {"msgtype": "m.text", "body": body}
        if html:
            new_content["format"] = "org.matrix.custom.html"
            new_content["formatted_body"] = html
        content = {
            "msgtype": "m.text",
            "body": f"* {body}",
            "m.new_content": new_content,
            "m.relates_to": {"rel_type": "m.replace", "event_id": target_event_id},
        }
        return await self._send_content(room_id, content)

    async def _send_content(self, room_id: str, content: dict[str, Any]) -> str | None:
        try:
            resp = await self.client.room_send(
                room_id,
                message_type="m.room.message",
                content=content,
            )
        except OlmUnverifiedDeviceError:
            # Encrypted room: nio refuses to share our Megolm session with
            # unverified devices. The bot's whole job is posting into rooms it
            # was invited to, so trust-on-first-use for every device it has
            # seen there, then retry once.
            log.info("trusting all known devices after OlmUnverifiedDeviceError")
            self._trust_all_devices()
            resp = await self.client.room_send(
                room_id,
                message_type="m.room.message",
                content=content,
            )
        if isinstance(resp, RoomSendError):
            log.warning("[%s] post failed: %s", room_id, resp)
            return None
        return getattr(resp, "event_id", None)

    def _trust_all_devices(self) -> None:
        """TOFU-verify every device in the store (all are colleagues' devices
        seen in rooms the bot was invited to)."""
        from nio.crypto import TrustState

        for user_devices in self.client.device_store.values():
            for device in user_devices.values():
                if device.trust_state in (TrustState.unset, TrustState.ignored):
                    try:
                        self.client.verify_device(device)
                    except Exception:
                        log.exception("verify_device failed for %s", device)

    async def set_call_membership(self, room_id: str, active: bool) -> None:
        """Publish/clear our own msc3401 call.member state.

        Other participants only Olm-encrypt their call media keys TO call
        members (they iterate memberships for user/device pairs) — without
        this state event nobody sends us keys. Content mirrors what Element
        Call writes (per-device state key `_<user>_<device>_m.call`)."""
        state_key = f"_{self.cfg.user_id}_{self.cfg.device_id}_m.call"
        content: dict[str, Any] = {}
        if active:
            now_ms = int(time.time() * 1000)
            created_ts = self._call_membership_created.setdefault(room_id, now_ms)
            content = {
                "application": "m.call",
                "call_id": "",
                "created_ts": created_ts,
                "device_id": self.cfg.device_id,
                # created_ts stays stable, but the relative lifetime grows on
                # each refresh so absolute expiry remains now + four hours.
                "expires": 14_400_000 + max(0, now_ms - created_ts),
                "foci_preferred": [
                    {
                        "livekit_alias": room_id,
                        "livekit_service_url": "https://matrix-rtc.berget.ai",
                        "type": "livekit",
                    }
                ],
                "focus_active": {"focus_selection": "multi_sfu", "type": "livekit"},
                "m.call.intent": "video",
                "membershipID": f"{self.cfg.user_id}:{self.cfg.device_id}",
                "scope": "m.room",
            }
        else:
            self._call_membership_created.pop(room_id, None)
        http = await self._session()
        url = (
            f"{self.cfg.homeserver}/_matrix/client/v3/rooms/{room_id}"
            f"/state/{MSC3401_MEMBER}/{state_key}"
        )
        async with http.put(url, json=content) as resp:
            if resp.status != 200:
                log.warning(
                    "membership publish %s -> %s: %s",
                    room_id, resp.status, (await resp.text())[:200],
                )
            else:
                log.info("call membership %s in %s", "published" if active else "cleared", room_id)

    async def display_name(self, room_id: str, user_id: str) -> str:
        try:
            resp = await self.client.room_get_state_event(room_id, "m.room.member", user_id)
            if resp and getattr(resp, "content", None):
                return resp.content.get("displayname") or user_id
        except Exception:
            pass
        return user_id


def extract_sessions(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Pure parser: MSC3401 membership from a room-state event list.

    Modern MSC3401 stores membership as per-device state events whose content
    is a single membership object — active when that object is non-empty.
    The first spec draft used one event at state_key "" holding a list of
    memberships; accept both shapes (unit-tested).
    """
    out: list[dict[str, Any]] = []
    for event in events:
        if event.get("type") != MSC3401_MEMBER:
            continue
        content = event.get("content")
        if isinstance(content, dict) and content:
            out.append(content)
        elif isinstance(content, list):
            out.extend(m for m in content if isinstance(m, dict) and m)
    return out


def extract_rtc_devices(
    events: list[dict[str, Any]], *, now_ms: int | None = None
) -> list[RtcDevice]:
    """Extract unexpired RTC devices with stable replacement fingerprints.

    Event sender is the Olm user, while device_id/membershipID come from the
    membership content. created_ts distinguishes a genuine rejoin from an
    unchanged refresh; origin_server_ts is only the backward-compatible fallback.
    """
    now = int(time.time() * 1000) if now_ms is None else now_ms
    joined_users = {
        event.get("state_key")
        for event in events
        if event.get("type") == "m.room.member"
        and isinstance(event.get("content"), dict)
        and event["content"].get("membership") == "join"
        and isinstance(event.get("state_key"), str)
    }
    devices: set[RtcDevice] = set()
    for event in events:
        if event.get("type") != MSC3401_MEMBER:
            continue
        content = event.get("content")
        if isinstance(content, dict):
            memberships = [content] if content else []
        elif isinstance(content, list):
            memberships = [m for m in content if isinstance(m, dict) and m]
        else:
            memberships = []
        sender = event.get("sender")
        if (
            not isinstance(sender, str)
            or not sender.startswith("@")
            or sender not in joined_users
        ):
            continue
        for membership in memberships:
            device_id = membership.get("device_id")
            if not isinstance(device_id, str) or not device_id:
                continue
            if membership.get("application", "m.call") != "m.call":
                continue
            if membership.get("scope", "m.room") != "m.room":
                continue
            try:
                created_ts = int(
                    membership.get("created_ts") or event.get("origin_server_ts") or 0
                )
                # MSC3401's normal four-hour default; zero/negative/missing
                # timestamps are not accepted as an immortal membership.
                expires = int(membership.get("expires", 14_400_000))
            except (TypeError, ValueError):
                continue
            if created_ts <= 0 or expires <= 0 or created_ts + expires <= now:
                continue
            membership_id = str(
                membership.get("membershipID") or f"{sender}:{device_id}"
            )
            devices.add(RtcDevice(sender, device_id, membership_id, created_ts))
    return sorted(
        devices,
        key=lambda d: (d.user_id, d.device_id, d.membership_id, d.created_ts),
    )


def parse_call_key_event(
    content: dict[str, Any],
) -> tuple[str, str, bytes, int] | None:
    """Parse io.element.call.encryption_keys content (unit-tested).

    Current shape: {room_id, member_id, media_key:{index,key}, member:
    {claimed_device_id,id}}; `keys` is the deprecated duplicate of media_key.
    Key is padded/unpadded base64 with 16 raw bytes (legacy) or 32 (current).
    LiveKit's native key ring accepts indices 0…254. None when malformed.
    """
    room_id = content.get("room_id")
    member = content.get("member") or {}
    device_id = member.get("claimed_device_id")
    key_obj = content.get("media_key") or content.get("keys")
    if not (room_id and device_id and isinstance(key_obj, dict)):
        return None
    raw = key_obj.get("key", "")
    if not isinstance(raw, str):
        return None
    # Spec comment says unpadded base64; js-sdk currently emits padded.
    raw += "=" * (-len(raw) % 4)
    try:
        key_bytes = base64.b64decode(raw)
    except Exception:
        return None
    if len(key_bytes) not in (16, 32):
        return None
    try:
        index = int(key_obj.get("index", 0))
    except (TypeError, ValueError):
        return None
    if not 0 <= index < CALL_KEY_RING_SIZE:
        return None
    return room_id, device_id, key_bytes, index
