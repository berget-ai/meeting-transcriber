"""Tests for outbound MatrixRTC media-key distribution and rotation."""
import asyncio
import base64
import json
from types import SimpleNamespace

import pytest
from nio.crypto import TrustState
from nio.crypto.device import DeviceStore
from nio.responses import ToDeviceError

from src.main import Bot, CallContext
from src.matrixing import (
    CALL_KEYS_EVENT,
    MSC3401_MEMBER,
    Matrixing,
    RtcDevice,
    extract_rtc_devices,
)

NOW = 1_000_000


def rtc_device(user="@alice:test", device="DEV", created=NOW - 1_000):
    return RtcDevice(user, device, f"{user}:{device}", created)


def membership_event(
    content,
    *,
    sender="@alice:test",
    origin=NOW - 1_000,
):
    return {
        "type": MSC3401_MEMBER,
        "sender": sender,
        "origin_server_ts": origin,
        "content": content,
    }


def room_member(user="@alice:test", membership="join"):
    return {
        "type": "m.room.member",
        "state_key": user,
        "sender": user,
        "content": {"membership": membership},
    }


def test_extract_rtc_devices_filters_expiry_and_keeps_stable_fingerprint():
    events = [
        room_member(),
        room_member("@left:test", "leave"),
        membership_event(
            {
                "application": "m.call",
                "device_id": "DEV",
                "membershipID": "membership-1",
                "created_ts": NOW - 1_000,
                "expires": 10_000,
            }
        ),
        membership_event(
            {
                "application": "m.call",
                "device_id": "OLD",
                "created_ts": NOW - 10_000,
                "expires": 5_000,
            }
        ),
        membership_event(
            {"application": "screenshare", "device_id": "WRONG-APP"}
        ),
        membership_event(
            {"application": "m.call", "scope": "m.user", "device_id": "WRONG-SCOPE"}
        ),
        membership_event(
            {"application": "m.call", "device_id": "NO-SENDER"},
            sender="not-a-user",
        ),
        membership_event(
            {"application": "m.call", "device_id": "LEFT-DEVICE"},
            sender="@left:test",
        ),
    ]

    devices = extract_rtc_devices(events, now_ms=NOW)

    assert len(devices) == 1
    assert devices[0].target == ("@alice:test", "DEV")
    assert devices[0].membership_id == "membership-1"
    assert devices[0].created_ts == NOW - 1_000


def test_extract_rtc_devices_created_ts_distinguishes_rejoin_from_refresh():
    refreshed = membership_event(
        {"device_id": "DEV", "created_ts": NOW - 1_000, "expires": 10_000},
        origin=NOW + 1_000,
    )
    assert extract_rtc_devices([room_member(), refreshed], now_ms=NOW)[0].created_ts == NOW - 1_000
    rejoined = membership_event(
        {"device_id": "DEV", "created_ts": NOW + 1_000, "expires": 10_000},
        origin=NOW + 1_000,
    )
    assert extract_rtc_devices([room_member(), rejoined], now_ms=NOW)[0].created_ts == NOW + 1_000


def test_extract_rtc_devices_missing_expiry_uses_default_but_zero_is_rejected():
    base = {
        "application": "m.call",
        "device_id": "DEV",
        "created_ts": NOW - 1_000,
    }
    missing_expiry = membership_event(dict(base))
    assert len(extract_rtc_devices([room_member(), missing_expiry], now_ms=NOW)) == 1
    for expires in (0, -1):
        invalid = membership_event({**base, "expires": expires})
        assert extract_rtc_devices([room_member(), invalid], now_ms=NOW) == []


class FakeOlm:
    def __init__(self):
        self.session_store = SimpleNamespace(get=lambda curve: object())
        self.encryptions = []

    def get_missing_sessions(self, users):
        return {
            "@alice:test": ["DEV", "UNRELATED"],
            "@mallory:test": ["NOT-A-TARGET"],
        }

    def _olm_encrypt(self, session, device, message_type, content):
        self.encryptions.append((session, device, message_type, content))
        return {"algorithm": "m.olm.v1.curve25519-aes-sha2", "ciphertext": {}}


class FakeClient:
    def __init__(self, *, fail_send=False):
        device = SimpleNamespace(
            user_id="@alice:test",
            id="DEV",
            device_id="DEV",
            deleted=False,
            curve25519="alice-curve",
            trust_state=TrustState.verified,
        )
        # Exercise nio's real DeviceStore API so dict-shaped fakes cannot hide
        # integration drift in outbound key distribution.
        self.device_store = DeviceStore()
        self.device_store.add(device)
        self.users_for_key_query = {"@unrelated:test"}
        self.access_token = "test-token"
        self.olm = FakeOlm()
        self.sent = []
        self.queries = []
        self.claims = []
        self.fail_send = fail_send

    async def _send(self, response_class, method, path, data):
        self.queries.append((method, path, json.loads(data)))
        return SimpleNamespace()

    async def keys_claim(self, missing):
        self.claims.append(missing)
        return SimpleNamespace()

    async def to_device(self, message):
        self.sent.append(message)
        if self.fail_send:
            return ToDeviceError("failed", "500")
        return SimpleNamespace()

    def verify_device(self, device):
        device.trust_state = TrustState.verified


def fake_matrixing(client):
    matrix = Matrixing.__new__(Matrixing)
    matrix.cfg = SimpleNamespace(user_id="@bot:test", device_id="BOTDEV")
    matrix.client = client
    matrix._call_key_session_lock = asyncio.Lock()
    return matrix


@pytest.mark.asyncio
async def test_distribute_call_key_targets_only_rtc_devices_and_uses_olm():
    client = FakeClient()
    matrix = fake_matrixing(client)
    key = bytes(range(32))
    recipients = [rtc_device(), rtc_device("@bot:test", "BOTDEV")]

    await matrix.distribute_call_key("!room:test", key, 3, recipients)

    assert client.users_for_key_query == {"@unrelated:test"}  # shared set untouched
    assert client.queries[0][2] == {"device_keys": {"@alice:test": []}}
    assert client.claims == [{"@alice:test": ["DEV"]}]
    assert len(client.sent) == 1
    message = client.sent[0]
    assert message.type == "m.room.encrypted"
    assert message.recipient == "@alice:test"
    assert message.recipient_device == "DEV"
    _, _, event_type, content = client.olm.encryptions[0]
    assert event_type == CALL_KEYS_EVENT
    assert content["room_id"] == "!room:test"
    assert content["member_id"] == "@bot:test:BOTDEV"
    assert content["member"]["claimed_device_id"] == "BOTDEV"
    assert content["media_key"] == content["keys"]
    assert content["media_key"]["index"] == 3
    assert base64.b64decode(content["media_key"]["key"]) == key


@pytest.mark.asyncio
async def test_failed_recipient_send_aborts_key_rollout():
    matrix = fake_matrixing(FakeClient(fail_send=True))

    with pytest.raises(RuntimeError, match="Call-key send failed"):
        await matrix.distribute_call_key("!room:test", bytes(32), 0, [rtc_device()])


class FakeMatrix:
    def __init__(self):
        self.devices = [rtc_device()]
        self.distributions = []
        self.fail = False

    async def active_rtc_devices(self, room_id):
        return self.devices

    async def distribute_call_key(self, room_id, key, index, recipients):
        if self.fail:
            raise RuntimeError("send failed")
        self.distributions.append((room_id, key, index, recipients))


class FakeCall:
    def __init__(self):
        self.local_keys = []

    def set_local_media_key(self, key, index):
        self.local_keys.append((key, index))


def fake_bot(matrix):
    return SimpleNamespace(
        cfg=SimpleNamespace(user_id="@bot:test", device_id="BOTDEV"),
        matrix=matrix,
    )


@pytest.mark.asyncio
async def test_key_sync_initializes_once_and_rotates_on_membership_replacement(monkeypatch):
    matrix = FakeMatrix()
    bot = fake_bot(matrix)
    ctx = CallContext("!room:test")
    ctx.call = FakeCall()
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("src.main.asyncio.sleep", fake_sleep)

    await Bot._sync_outline_video_encryption(bot, ctx, initialize=True)
    first_key = ctx.outline_media_key
    assert first_key is not None and len(first_key) == 32
    assert ctx.outline_media_key_index == 0
    assert len(matrix.distributions) == 1

    # Unchanged refresh does not redistribute or rotate.
    await Bot._sync_outline_video_encryption(bot, ctx, initialize=True)
    assert len(matrix.distributions) == 1

    # Same user/device with a new created_ts is a genuine rejoin → rotate.
    matrix.devices = [rtc_device(created=NOW + 1_000)]
    await Bot._sync_outline_video_encryption(bot, ctx, initialize=False)
    assert ctx.outline_media_key_index == 1
    assert ctx.outline_media_key != first_key
    assert len(matrix.distributions) == 2
    assert ctx.call.local_keys == [(first_key, 0), (ctx.outline_media_key, 1)]
    assert sleeps == [1]


@pytest.mark.asyncio
async def test_failed_distribution_preserves_current_key():
    matrix = FakeMatrix()
    bot = fake_bot(matrix)
    ctx = CallContext("!room:test")
    ctx.call = FakeCall()
    await Bot._sync_outline_video_encryption(bot, ctx, initialize=True)
    first_key = ctx.outline_media_key
    first_members = ctx.outline_key_members

    matrix.fail = True
    matrix.devices = [rtc_device(created=NOW + 1_000)]
    with pytest.raises(RuntimeError, match="send failed"):
        await Bot._sync_outline_video_encryption(bot, ctx, initialize=False)

    assert ctx.outline_media_key == first_key
    assert ctx.outline_media_key_index == 0
    assert ctx.outline_key_members == first_members
    assert ctx.call.local_keys == [(first_key, 0)]


@pytest.mark.asyncio
async def test_key_ring_wrap_to_zero_still_waits_before_sender_switch(monkeypatch):
    matrix = FakeMatrix()
    bot = fake_bot(matrix)
    ctx = CallContext("!room:test")
    ctx.call = FakeCall()
    await Bot._sync_outline_video_encryption(bot, ctx, initialize=True)
    ctx.outline_media_key_index = 254
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr("src.main.asyncio.sleep", fake_sleep)
    matrix.devices = [rtc_device(created=NOW + 1_000)]
    await Bot._sync_outline_video_encryption(bot, ctx, initialize=False)

    assert ctx.outline_media_key_index == 0
    assert matrix.distributions[-1][2] == 0
    assert sleeps == [1]


@pytest.mark.asyncio
async def test_initial_video_publish_fails_closed_without_eligible_recipients():
    matrix = FakeMatrix()
    matrix.devices = []
    bot = fake_bot(matrix)
    ctx = CallContext("!room:test")
    ctx.call = SimpleNamespace(
        room=SimpleNamespace(remote_participants={"participant": object()})
    )

    with pytest.raises(RuntimeError, match="No eligible MatrixRTC devices"):
        await Bot._sync_outline_video_encryption(bot, ctx, initialize=True)
    assert matrix.distributions == []


@pytest.mark.asyncio
async def test_membership_created_ts_is_stable_until_leave(monkeypatch):
    timestamps = iter([100, 101, 102])
    monkeypatch.setattr("src.matrixing.time.time", lambda: next(timestamps))

    class FakeHttp:
        def __init__(self):
            self.status = 200
            self.payloads = []

        def put(self, url, *, json):
            self.payloads.append(json)
            return self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

    http = FakeHttp()
    matrix = Matrixing.__new__(Matrixing)
    matrix.cfg = SimpleNamespace(
        homeserver="https://matrix.test",
        user_id="@bot:test",
        device_id="BOTDEV",
    )
    matrix._call_membership_created = {}

    async def session():
        return http

    matrix._session = session
    await matrix.set_call_membership("!room:test", True)
    await matrix.set_call_membership("!room:test", True)
    await matrix.set_call_membership("!room:test", False)
    await matrix.set_call_membership("!room:test", True)

    assert http.payloads[0]["created_ts"] == 100_000
    assert http.payloads[1]["created_ts"] == 100_000
    first_expiry = http.payloads[0]["created_ts"] + http.payloads[0]["expires"]
    second_expiry = http.payloads[1]["created_ts"] + http.payloads[1]["expires"]
    assert second_expiry == 101_000 + 14_400_000
    assert second_expiry > first_expiry
    assert http.payloads[2] == {}
    assert http.payloads[3]["created_ts"] == 102_000


@pytest.mark.asyncio
async def test_one_room_state_failure_does_not_stall_later_rooms():
    state_calls = []
    started = []

    class Matrix:
        invite_cooldowns = {}

        async def sweep_invited_rooms(self):
            pass

        async def joined_rooms(self):
            return ["!bad:test", "!good:test"]

        async def active_rtc_state(self, room_id):
            state_calls.append(room_id)
            if room_id == "!bad:test":
                raise RuntimeError("HTTP 500")
            return ([{"membershipID": "@alice:test:DEV"}], [])

    bot = SimpleNamespace(
        cfg=SimpleNamespace(
            user_id="@bot:test",
            device_id="BOTDEV",
            room_ids=[],
            max_concurrent_calls=3,
        ),
        matrix=Matrix(),
        _prev_joined=set(),
        _membership_guard={},
        call_contexts={},
        calls={},
    )

    async def fake_call_task(room_id):
        started.append(room_id)

    bot._call_task = fake_call_task
    await Bot.tick(bot)
    await asyncio.sleep(0)

    assert state_calls == ["!bad:test", "!good:test"]
    assert started == ["!good:test"]
    await asyncio.gather(*bot.calls.values(), return_exceptions=True)
