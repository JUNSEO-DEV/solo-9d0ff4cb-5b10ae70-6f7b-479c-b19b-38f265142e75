"""Round-trip clock-sync scheduling: two-direction timing, gap packing,
punctual replies, busy rejection and advance-step invariance."""

from __future__ import annotations

import base64
import random

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.simulation import (
    MAX_SYNC_BYTES,
    RoundtripInProgressError,
    LinkEngine,
)

client = TestClient(app)


@pytest.fixture(autouse=True)
def _reset_http_engine():
    client.post("/reset")
    yield
    client.post("/reset")


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _image(n: int) -> bytes:
    return bytes((i * 7 + 11) % 251 for i in range(n))


def _timeline(eng: LinkEngine) -> list[tuple]:
    return [
        (
            f.frame_id,
            f.kind,
            f.direction,
            f.frame_role,
            f.started_ms,
            f.first_byte_arrival_ms,
            f.last_byte_arrival_ms,
            f.completed_ms,
            f.wire_bytes,
            f.content_bytes,
            f.shortened_for_gap,
            f.gap_rt_id,
            f.rt_id,
        )
        for f in eng.frames
    ]


def _run_headline(
    chunk: int | None = None,
    *,
    prepare_ms: int = 5,
    with_oneway: bool = True,
    image_size: int = 490,
    limit: int = 22,
    advance_before: int = 33,
):
    """Reproduce the spec's headline scenario on a fresh engine."""
    eng = LinkEngine(segment_limit=limit)
    eng.submit_image("cam", _image(image_size))

    def advance(n: int) -> None:
        if chunk is None:
            eng.advance(n)
            return
        done = 0
        while done < n:
            step = min(chunk, n - done)
            eng.advance(step)
            done += step

    advance(advance_before)
    request_payload = b"TC-RT-REQ-patrol"  # 16 bytes
    reply_payload = b"TC-RT-ACK"  # 9 bytes
    sub = eng.submit_sync(
        request_payload,
        note="rt request",
        reply_content=reply_payload,
        prepare_ms=prepare_ms,
    )
    if with_oneway:
        eng.submit_sync(b"OW-SYNC")  # 7 bytes, lands behind the RT request
    advance(10_000)
    rt = eng.get_roundtrip(sub["roundtrip_id"])
    return eng, rt


# ------------------------------------------------------- basic two-way timing
def test_roundtrip_basic_timing_rtt_and_directions():
    eng, rt = _run_headline()
    assert rt["status"] == "done"
    # Request waits for the in-flight 22-byte segment (22..44), then runs
    # 16 bytes at 44..60.
    assert rt["request_started_ms"] == 44
    assert rt["request_first_byte_arrival_ms"] == 45
    assert rt["request_last_byte_arrival_ms"] == 60
    assert rt["prepare_started_ms"] == 60
    assert rt["prepare_ends_ms"] == 65  # 60 + prepare 5
    # Gap G=5 cannot hold the 7-byte one-way head nor a 22-byte segment;
    # the image segment is shortened to exactly 5 wire bytes (2 hdr + 3 data)
    # and fills 60..65.
    assert [f["wire_bytes"] for f in rt["gap_image_segments"]] == [5]
    gap_seg = rt["gap_image_segments"][0]
    assert gap_seg["shortened_for_gap"] is True
    assert gap_seg["started_ms"] == 60
    assert gap_seg["completed_ms"] == 65
    assert rt["gap_idle_ms"] == 0
    # Reply is dispatched the instant preparation ends, reverse direction.
    assert rt["reply_started_ms"] == 65
    assert rt["reply_first_byte_arrival_ms"] == 66
    assert rt["reply_last_byte_arrival_ms"] == 74
    assert rt["reply_completed_ms"] == 74
    assert rt["reply"]["direction"] == "down"
    assert rt["reply"]["frame_role"] == "rt_reply"
    assert rt["request"]["direction"] == "up"
    assert rt["request"]["frame_role"] == "rt_request"
    # RTT anchored at request going on-wire (44) to reply fully received (74).
    assert rt["rtt_ms"] == 30
    assert rt["rtt_breakdown_ms"] == {
        "request_wire_ms": 16,
        "prepare_ms": 5,
        "reply_wire_ms": 9,
    }
    assert rt["rtt_ms"] == sum(rt["rtt_breakdown_ms"].values())
    assert base64.b64decode(rt["reply"]["payload_base64"]) == b"TC-RT-ACK"
    assert base64.b64decode(rt["request"]["payload_base64"]) == b"TC-RT-REQ-patrol"
    # The deferred 7-byte one-way sync goes only after the reply (74..81).
    assert len(rt["gap_sync_frames"]) == 0
    sync_frames = eng.get_received(kind="sync")["frames"]
    oneway = [f for f in sync_frames if f["frame_role"] == "oneway_sync"]
    assert len(oneway) == 1
    assert oneway[0]["started_ms"] == 74
    assert oneway[0]["completed_ms"] == 81
    # The shortened segment did not corrupt reassembly.
    image = eng.get_image(1)
    assert image["status"] == "delivered"
    assert image["verified"] is True
    assert image["data_bytes_assembled"] == 490


def test_roundtrip_prepare_zero_replies_immediately():
    eng, rt = _run_headline(prepare_ms=0, with_oneway=False)
    assert rt["status"] == "done"
    assert rt["prepare_ends_ms"] == rt["request_last_byte_arrival_ms"]
    assert rt["reply_started_ms"] == rt["request_last_byte_arrival_ms"]
    assert rt["gap_idle_ms"] == 0
    assert rt["gap_frames"] == []
    assert rt["rtt_ms"] == 16 + 0 + 9
    assert eng.get_image(1)["verified"] is True


def test_roundtrip_gap_smaller_than_minimum_segment_is_idle():
    eng, rt = _run_headline(prepare_ms=1, with_oneway=False)
    assert rt["status"] == "done"
    # Gap of 1 ms cannot fit even a 3-byte minimum segment: the line idles.
    assert rt["gap_idle_ms"] == 1
    assert rt["gap_frames"] == []
    assert rt["reply_started_ms"] == rt["request_last_byte_arrival_ms"] + 1
    assert rt["rtt_ms"] == 16 + 1 + 9
    assert eng.get_image(1)["status"] == "delivered"


def test_roundtrip_gap_with_fitting_oneway_sync_uses_it_first():
    eng = LinkEngine(segment_limit=22)
    eng.submit_image("cam", _image(120))
    eng.advance(33)
    # RT request is 4 bytes; it finishes after the in-flight segment.  Then
    # queue a 3-byte one-way sync that fits inside a prepared gap of 10 ms.
    sub = eng.submit_sync(b"REQ1", reply_content=b"ACK1", prepare_ms=10)
    eng.submit_sync(b"S1")  # 2 bytes, head of the gap queue -> fits
    eng.advance(10_000)
    rt = eng.get_roundtrip(sub["roundtrip_id"])
    assert rt["status"] == "done"
    gap_syncs = rt["gap_sync_frames"]
    assert [f["frame_role"] for f in gap_syncs] == ["oneway_sync"]
    assert gap_syncs[0]["wire_bytes"] == 2
    assert gap_syncs[0]["completed_ms"] <= rt["reply_started_ms"]
    # The sync occupied the first 2 ms of the 10 ms gap; the remaining gap
    # is filled by an image segment (normal 22 > 8 remaining -> shortened).
    assert rt["gap_image_segments"]
    assert all(
        f["completed_ms"] <= rt["reply_started_ms"]
        for f in rt["gap_frames"]
    )
    assert eng.get_image(1)["verified"] is True


def test_roundtrip_sync_head_too_big_is_deferred_until_after_reply():
    eng = LinkEngine(segment_limit=22)
    eng.submit_image("cam", _image(200))
    eng.advance(10)  # segment 1 (22 wire) 10/22 in flight
    eng.submit_sync(b"REQ", reply_content=b"ACK", prepare_ms=4)
    big_sync = b"Z" * 12  # 12-byte head, gap is only 4 ms
    eng.submit_sync(big_sync)
    eng.advance(10_000)
    rt = eng.get_roundtrip(1)
    assert rt["status"] == "done"
    assert rt["gap_sync_frames"] == []
    # Image segment is shortened to 4 wire bytes and fills the whole gap.
    assert [f["wire_bytes"] for f in rt["gap_image_segments"]] == [4]
    # The oversized one-way sync goes after the reply, FIFO intact.
    sync_frames = eng.get_received(kind="sync")["frames"]
    deferred = [f for f in sync_frames if f["frame_role"] == "oneway_sync"][0]
    reply = rt["reply"]
    assert deferred["started_ms"] >= reply["completed_ms"]
    assert deferred["wire_bytes"] == 12
    assert deferred["payload_base64"] == _b64(big_sync)


# ------------------------------------------------------------- busy rejection
def test_second_roundtrip_rejected_while_outstanding_oneway_queues():
    eng = LinkEngine(segment_limit=22)
    eng.submit_image("cam", _image(100))
    eng.advance(5)
    first = eng.submit_sync(b"R1", reply_content=b"A1", prepare_ms=100)
    assert first["mode"] == "roundtrip"
    assert eng.get_state()["active_roundtrip"]["roundtrip_id"] == 1

    with pytest.raises(RoundtripInProgressError) as excinfo:
        eng.submit_sync(b"R2", reply_content=b"A2", prepare_ms=1)
    assert excinfo.value.active_roundtrip["roundtrip_id"] == 1

    # Rejection allocates nothing.
    assert eng.get_state()["counts"]["roundtrips_submitted"] == 1
    assert len(eng.sync_queue) == 1  # only the first RT request
    # One-way sync frames are still accepted and queued.
    ow = eng.submit_sync(b"ONLY-ONEWAY")
    assert ow["mode"] == "oneway"
    assert len(eng.sync_queue) == 2

    eng.advance(10_000)
    assert eng.get_roundtrip(first["roundtrip_id"])["status"] == "done"
    assert eng.get_state()["active_roundtrip"] is None
    # A new round trip is allowed once the previous one is fully complete.
    second = eng.submit_sync(b"R3", reply_content=b"A3", prepare_ms=0)
    assert second["roundtrip_id"] == 2
    eng.advance(10_000)
    assert eng.get_roundtrip(2)["status"] == "done"
    assert eng.get_state()["counts"]["roundtrips_completed"] == 2


def test_roundtrip_validation_rejects_oversized_reply():
    eng = LinkEngine()
    with pytest.raises(ValueError):
        eng.submit_sync(b"R", reply_content=b"x" * (MAX_SYNC_BYTES + 1))
    with pytest.raises(ValueError):
        eng.submit_sync(b"R", reply_content=b"", prepare_ms=0)


# ------------------------------------------------------------- invariance
@pytest.mark.parametrize("chunk", [1, 2, 3, 7, 22, 37])
def test_roundtrip_timeline_is_invariant_to_advance_step(chunk):
    big_eng, big_rt = _run_headline(chunk=None)
    small_eng, small_rt = _run_headline(chunk=chunk)
    assert _timeline(small_eng) == _timeline(big_eng)
    assert small_rt["rtt_ms"] == big_rt["rtt_ms"]
    assert small_rt["reply_started_ms"] == big_rt["reply_started_ms"]
    assert small_rt["gap_idle_ms"] == big_rt["gap_idle_ms"]
    assert small_eng.get_image(1)["delivered_ms"] == big_eng.get_image(1)["delivered_ms"]


def test_roundtrip_random_operation_scripts_are_slice_invariant():
    for seed in range(60):
        rnd = random.Random(seed)
        image_size = rnd.randint(1, 900)
        actions: list[tuple] = [("image", image_size)]
        actions.append(("limit", rnd.choice([3, 5, 7, 10, 22, 40, 100])))
        for _ in range(30):
            actions.append(
                ("advance", rnd.choice([1, 2, 3, 5, 8, 13, 21, 50, 100]))
            )
            roll = rnd.random()
            if roll < 0.22:
                actions.append(("oneway", rnd.randint(1, 40)))
            elif roll < 0.34:
                actions.append(("limit", rnd.choice([3, 4, 6, 9, 22, 40])))
            elif roll < 0.5:
                actions.append(("rt", rnd.randint(1, 24), rnd.randint(0, 14)))
        actions.append(("drain", 50_000))

        def build(chunk: int | None) -> LinkEngine:
            eng = LinkEngine(segment_limit=22)
            for action in actions:
                kind = action[0]
                if kind == "image":
                    eng.submit_image("cam", _image(action[1]))
                elif kind == "limit":
                    eng.change_segment_limit(action[1])
                elif kind == "advance":
                    n = action[1]
                    if chunk is None:
                        eng.advance(n)
                    else:
                        done = 0
                        while done < n:
                            s = min(chunk, n - done)
                            eng.advance(s)
                            done += s
                elif kind == "oneway":
                    eng.submit_sync(b"O" * action[1])
                elif kind == "rt":
                    _rid, prep = action[1], action[2]
                    try:
                        eng.submit_sync(
                            b"REQ" + bytes([action[1] % 256]),
                            reply_content=b"ACK" + bytes([prep % 256]),
                            prepare_ms=prep,
                        )
                    except RoundtripInProgressError:
                        pass  # identical script on both engines -> same reject
                elif kind == "drain":
                    eng.advance(action[1])
            return eng

        big = build(None)
        tiny = build(1)
        assert _timeline(tiny) == _timeline(big), f"seed {seed} timeline diverged"
        for img in big.get_images():
            assert img["status"] == "delivered", (seed, img)
            assert img["verified"] is True
        for rt_big, rt_small in zip(big.get_roundtrips(), tiny.get_roundtrips()):
            assert rt_small["rtt_ms"] == rt_big["rtt_ms"]
            assert rt_small["reply_started_ms"] == rt_big["reply_started_ms"]


# ------------------------------------------------------------- HTTP contract
def test_sync_roundtrip_http_contract_and_busy_409():
    img = _image(120)
    client.post("/images", json={"content_base64": _b64(img)})
    client.post("/segment-limit", json={"limit": 12})
    client.post("/advance", json={"ms": 4})

    resp = client.post(
        "/sync",
        json={
            "content_base64": _b64(b"HTTP-REQ"),
            "note": "via docs form",
            "reply_content_base64": _b64(b"HTTP-ACK"),
            "prepare_ms": 3,
        },
    )
    assert resp.status_code == 201
    body = resp.json()
    assert body["mode"] == "roundtrip"
    assert body["roundtrip_id"] == 1
    assert body["prepare_ms"] == 3
    assert body["reply_wire_bytes"] == len(b"HTTP-ACK")

    dup = client.post(
        "/sync",
        json={
            "content_base64": _b64(b"AGAIN"),
            "reply_content_base64": _b64(b"NO"),
            "prepare_ms": 0,
        },
    )
    assert dup.status_code == 409
    assert dup.json()["reason"] == "roundtrip_in_progress"
    assert dup.json()["active_roundtrip"]["roundtrip_id"] == 1

    # Alias field names and explicit roundtrip flag are accepted.
    alias = client.post(
        "/sync",
        json={"content_base64": _b64(b"PLAIN"), "prepare_ms": 0},
    )
    assert alias.status_code == 201
    assert alias.json()["mode"] == "oneway"

    client.post("/advance", json={"ms": 5000})
    rt = client.get("/roundtrips/1").json()
    assert rt["status"] == "done"
    assert rt["rtt_ms"] == len(b"HTTP-REQ") + 3 + len(b"HTTP-ACK")
    assert client.get("/roundtrips/999").status_code == 404

    down = client.get("/received", params={"direction": "down"}).json()
    assert [f["frame_role"] for f in down["frames"]] == ["rt_reply"]
    assert down["frames"][0]["direction"] == "down"
    up = client.get("/received", params={"direction": "up", "kind": "sync"}).json()
    roles = {f["frame_role"] for f in up["frames"]}
    assert "rt_request" in roles and "oneway_sync" in roles


def test_sync_accepts_alias_and_roundtrip_flag_default_reply():
    # Alias for reply content.
    r1 = client.post(
        "/sync",
        json={
            "content_base64": _b64(b"ALIAS-REQ"),
            "reply_base64": _b64(b"ALIAS-ACK"),
            "prepare_time_ms": 2,
        },
    )
    assert r1.status_code == 201, r1.text
    assert r1.json()["mode"] == "roundtrip"
    client.post("/advance", json={"ms": 2000})
    rt = client.get("/roundtrips/1").json()
    assert rt["status"] == "done"
    assert base64.b64decode(rt["reply"]["payload_base64"]) == b"ALIAS-ACK"

    client.post("/reset")
    r2 = client.post(
        "/sync",
        json={"content_base64": _b64(b"FLAG-REQ"), "roundtrip": True},
    )
    assert r2.status_code == 201
    assert r2.json()["mode"] == "roundtrip"
    client.post("/advance", json={"ms": 2000})
    rt2 = client.get("/roundtrips/1").json()
    assert base64.b64decode(rt2["reply"]["payload_base64"]) == b"TC-RT-ACK"

    # prepare_ms>0 without any reply specification is a 422.
    bad = client.post(
        "/sync", json={"content_base64": _b64(b"X"), "prepare_ms": 4}
    )
    assert bad.status_code == 422


def test_roundtrip_alias_routes_and_openapi():
    schema = client.get("/openapi.json").json()["paths"]
    for path in ("/roundtrips", "/roundtrips/{rt_id}", "/demo/roundtrip", "/sync/roundtrip"):
        assert path in schema
    r = client.post(
        "/roundtrips",
        json={
            "content_base64": _b64(b"ALIAS-ROUTE"),
            "response_content_base64": _b64(b"ALIAS-ROUTE-ACK"),
            "preparation_ms": 1,
        },
    )
    assert r.status_code == 201
    assert r.json()["roundtrip_id"] == 1
    client.post("/advance", json={"ms": 2000})
    listing = client.get("/roundtrips").json()
    assert listing["roundtrips"][0]["status"] == "done"
    r2 = client.post(
        "/sync/roundtrip",
        json={
            "content_base64": _b64(b"ALIAS-ROUTE-2"),
            "reply_content_base64": _b64(b"ACK2"),
            "prepare_ms": 0,
        },
    )
    assert r2.status_code == 201
    assert r2.json()["mode"] == "roundtrip"
    assert r2.json()["roundtrip_id"] == 2


def test_demo_roundtrip_endpoint_passes_all_gap_probes_and_invariance():
    resp = client.post("/demo/roundtrip", json={"prepare_ms": 6})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["ok"] is True
    assert body["primary"]["checks"]["all_passed"] is True
    assert body["primary"]["roundtrip"]["status"] == "done"
    # Default primary prepare=6 with limit 22 -> first gap segment wire 6.
    assert body["primary"]["checks"]["gap_image_segment_lengths"] == [6]
    probe_by_name = {p["name"]: p for p in body["probes"]}
    assert probe_by_name["gap_too_small_for_normal_segment_shortens"]["ok"] is True
    shorten = probe_by_name["gap_too_small_for_normal_segment_shortens"]["roundtrip"]
    assert shorten["gap_image_segments"][0]["wire_bytes"] == 5
    idle_probe = probe_by_name["gap_smaller_than_minimum_segment_idles"]["roundtrip"]
    assert idle_probe["gap_idle_ms"] == 1
    assert idle_probe["gap_frames"] == []
    zero_probe = probe_by_name["zero_prepare_replies_immediately"]["roundtrip"]
    assert zero_probe["reply_started_ms"] == zero_probe["request_last_byte_arrival_ms"]
    assert body["invariance"]["identical"] is True
    assert body["invariance"]["mismatched_chunk_steps_ms"] == []
    # The response state belongs to the process-wide engine running the
    # primary scenario; the three probes/invariance replays use throwaway
    # engines, so exactly one completed session is visible in /state.
    assert body["state"]["counts"]["roundtrips_submitted"] == 1
    assert body["state"]["counts"]["roundtrips_completed"] == 1
    assert len(body["probes"]) == 3
