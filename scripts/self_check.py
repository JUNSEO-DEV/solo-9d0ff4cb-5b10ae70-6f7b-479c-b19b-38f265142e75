#!/usr/bin/env python3
"""Live self-check against a running instance (default http://127.0.0.1:8000).

Covers:
  1. The original mid-image one-way sync + segment-limit scenario.
  2. Round-trip sync during image transfer: 409 on a second outstanding
     round trip, one-way sync still enqueued, gap packing (shortened
     segment / idle), punctual reverse reply, RTT accounting, and
     byte-for-byte timeline invariance between coarse and 1ms-stepped
     advance calls over HTTP.

Requires only the Python standard library.
Usage: python3 scripts/self_check.py [base_url]
"""

from __future__ import annotations

import base64
import hashlib
import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method: str, path: str, body: dict | None = None) -> dict:
    status, payload = call_capture(method, path, body)
    if status >= 400:
        raise RuntimeError(f"{method} {path} -> {status}: {payload}")
    return payload


def call_capture(
    method: str, path: str, body: dict | None = None
) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.load(exc)
        except Exception:
            return exc.code, {"raw": exc.read().decode("utf-8", "replace")}


def get_text(path: str) -> tuple[int, str]:
    with urllib.request.urlopen(BASE + path, timeout=30) as resp:
        return resp.status, resp.read().decode("utf-8", "replace")


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def patrol_image() -> bytes:
    return "".join(
        f"PATROL-CAM line={i:03d} {'ABCDEFGHIJ' * (i % 3 + 1)}\n"
        for i in range(1, 9)
    ).encode()


def timeline_fingerprint(frames: list[dict]) -> list[tuple]:
    return [
        (
            f["frame_id"],
            f["kind"],
            f.get("direction"),
            f.get("frame_role"),
            f["started_ms"],
            f["first_byte_arrival_ms"],
            f["last_byte_arrival_ms"],
            f["completed_ms"],
            f["wire_bytes"],
            f["content_bytes"],
            f.get("shortened_for_gap"),
            f.get("gap_rt_id"),
        )
        for f in frames
    ]


# ----------------------------------------------------------- original scenario
def legacy_scenario(checks: dict[str, object]) -> None:
    image = patrol_image()
    sha = hashlib.sha256(image).hexdigest()

    call("POST", "/reset")
    call("POST", "/segment-limit", {"limit": 22})
    img = call("POST", "/images", {"content_base64": b64(image), "name": "self-check"})

    mid = call("POST", "/advance", {"ms": 33})
    in_flight = mid["state"]["in_flight_frame"]
    print(f"t=33ms  in-flight segment #{in_flight['frame_id']} "
          f"wire={in_flight['wire_bytes']} sent={in_flight['bytes_received']}")

    sync = call("POST", "/sync", {
        "content_base64": b64(b"TCX-SYNC clock=33ms"),
        "note": "inserted mid-image",
    })
    print(f"sync queued at t={sync['clock_ms']}ms, position={sync['queued_position']}, "
          f"wire={sync['wire_bytes']}B")

    limit = call("POST", "/segment-limit", {"limit": 40})
    print(f"limit 22 -> 40 applied={limit['applied']}, "
          f"effective_from={limit['effective_from']}")
    rejected = call("POST", "/segment-limit", {"limit": 2})
    print(f"limit 2 rejected={not rejected['applied']}, reason={rejected['reason']}, "
          f"limit still {rejected['current_limit']}")
    checks["invalid_limit_rejected"] = not rejected["applied"]
    checks["limit_unchanged_after_reject"] = rejected["current_limit"] == 40

    tail = call("POST", "/advance", {"ms": 2000})

    detail = call("GET", f"/images/{img['image_id']}")
    checks["delivered"] = detail["status"] == "delivered"
    checks["sha256_matches"] = detail["received_sha256"] == sha
    checks["bytes_match"] = detail["data_bytes_assembled"] == len(image)

    received = call("GET", "/received")
    sync_frames = [f for f in received["frames"] if f["kind"] == "sync"
                    and f.get("frame_role") in (None, "oneway_sync")]
    image_frames = [f for f in received["frames"] if f["kind"] == "image"]
    checks["sync_sent_before_image_finished"] = (
        sync_frames[0]["started_ms"] < detail["delivered_ms"]
    )
    checks["sync_payload_intact"] = (
        base64.b64decode(sync_frames[0]["payload_base64"]) == b"TCX-SYNC clock=33ms"
    )
    checks["every_segment_has_header"] = all(
        f["header_bytes"] == 2 for f in image_frames
    )
    checks["no_segment_over_limit"] = max(f["wire_bytes"] for f in image_frames) <= 40
    checks["wire_bytes_accounted"] = (
        sum(f["wire_bytes"] for f in received["frames"])
        == received["total_bytes_received"]
    )

    print("\nsegment timeline (wire bytes / content bytes / start..end ms):")
    for f in image_frames:
        print(f"  frame {f['frame_id']:>2} seq={f['segment_seq']:>2} "
              f"wire={f['wire_bytes']:>2} data={f['content_bytes']:>2} "
              f"{f['started_ms']}..{f['completed_ms']}"
              f"{'  LAST' if f['last_segment'] else ''}")
    print(f"\nsync frame {sync_frames[0]['frame_id']}: "
          f"{sync_frames[0]['started_ms']}..{sync_frames[0]['completed_ms']} ms, "
          f"note={sync_frames[0]['note']}")
    print(f"image delivered at {detail['delivered_ms']} ms "
          f"({detail['original_bytes']}B image + "
          f"{sum(f['wire_bytes'] for f in received['frames']) - detail['original_bytes']}B "
          f"headers+sync)")
    print(f"idle after delivery: {tail['idle_ms']} ms")


# ----------------------------------------------------------- roundtrip scenario
RT_REQ = b"TC-RT-REQ selfcheck"   # 19 bytes
RT_ACK = b"TC-RT-ACK selfcheck"   # 19 bytes
RT_OW = b"OW-SYNC"                # 7 bytes (does not fit a 5 ms gap)
RT_PREPARE = 5


def run_rt_scenario(step_ms: int | None) -> dict:
    """Run the round-trip scenario; ``step_ms=None`` uses coarse advances."""
    call("POST", "/reset")
    call("POST", "/segment-limit", {"limit": 22})
    image = patrol_image()
    img = call("POST", "/images",
               {"content_base64": b64(image), "name": "rt-selfcheck"})

    def advance(ms: int) -> None:
        if step_ms is None:
            call("POST", "/advance", {"ms": ms})
            return
        done = 0
        while done < ms:
            step = min(step_ms, ms - done)
            call("POST", "/advance", {"ms": step})
            done += step

    advance(33)

    rt_sub = call("POST", "/sync", {
        "content_base64": b64(RT_REQ),
        "note": "live roundtrip request",
        "reply_content_base64": b64(RT_ACK),
        "prepare_ms": RT_PREPARE,
    })
    rt_id = rt_sub["roundtrip_id"]

    # A second round trip while the first is outstanding must be rejected.
    busy_status, busy_body = call_capture("POST", "/sync", {
        "content_base64": b64(b"RT-SECOND"),
        "reply_content_base64": b64(b"RT-SECOND-ACK"),
        "prepare_ms": 1,
    })

    # A plain one-way sync still enqueues (and will miss the 5 ms gap).
    ow_sub = call("POST", "/sync", {"content_base64": b64(RT_OW),
                                    "note": "one-way during wait"})

    advance(3000)

    rt = call("GET", f"/roundtrips/{rt_id}")
    received = call("GET", "/received")
    image_detail = call("GET", f"/images/{img['image_id']}")
    return {
        "rt": rt,
        "frames": received["frames"],
        "image": image_detail,
        "busy_status": busy_status,
        "busy_body": busy_body,
        "ow_mode": ow_sub.get("mode"),
        "fingerprint": timeline_fingerprint(received["frames"]),
    }


def roundtrip_section(checks: dict[str, object]) -> None:
    print("\n" + "=" * 72)
    print("round-trip sync live check (gap-insufficient -> punctual reply)")
    print("=" * 72)

    docs_status, docs_html = get_text("/docs")
    checks["docs_page_served"] = docs_status == 200 and "swagger" in docs_html.lower()
    schema = call("GET", "/openapi.json")
    checks["openapi_has_roundtrip_paths"] = all(
        p in schema["paths"]
        for p in ("/sync", "/roundtrips", "/roundtrips/{rt_id}", "/demo/roundtrip")
    )

    coarse = run_rt_scenario(step_ms=None)
    fine = run_rt_scenario(step_ms=1)

    rt = coarse["rt"]
    checks["rt_done"] = rt["status"] == "done"
    checks["rt_busy_returns_409"] = (
        coarse["busy_status"] == 409
        and coarse["busy_body"].get("reason") == "roundtrip_in_progress"
    )
    checks["rt_oneway_still_accepted"] = coarse["ow_mode"] == "oneway"

    w_req, w_ack = len(RT_REQ), len(RT_ACK)
    expected_rtt = w_req + RT_PREPARE + w_ack
    checks["rt_rtt_accounting"] = rt["rtt_ms"] == expected_rtt
    checks["rt_reply_punctual"] = (
        rt["reply_started_ms"]
        == rt["request_last_byte_arrival_ms"] + RT_PREPARE
    )
    checks["rt_two_directions_recorded"] = (
        rt["request"]["direction"] == "up"
        and rt["request"]["frame_role"] == "rt_request"
        and rt["reply"]["direction"] == "down"
        and rt["reply"]["frame_role"] == "rt_reply"
    )
    checks["rt_payloads_intact"] = (
        base64.b64decode(rt["request"]["payload_base64"]) == RT_REQ
        and base64.b64decode(rt["reply"]["payload_base64"]) == RT_ACK
    )
    gap_lens = [f["wire_bytes"] for f in rt["gap_image_segments"]]
    checks["rt_gap_shortened_segment_length_5"] = gap_lens == [RT_PREPARE]
    checks["rt_gap_segment_marked_shortened"] = all(
        f["shortened_for_gap"] for f in rt["gap_image_segments"]
    )
    checks["rt_gap_idle_zero_when_shortened"] = rt["gap_idle_ms"] == 0
    checks["rt_deferred_oneway_after_reply"] = (
        any(
            f.get("frame_role") == "oneway_sync"
            and f["started_ms"] >= rt["reply_completed_ms"]
            and base64.b64decode(f["payload_base64"]) == RT_OW
            for f in coarse["frames"]
            if f.get("payload_base64")
        )
    )
    checks["rt_image_delivered_verified"] = (
        coarse["image"]["status"] == "delivered"
        and coarse["image"]["verified"] is True
        and coarse["image"]["received_sha256"]
        == hashlib.sha256(patrol_image()).hexdigest()
    )
    checks["rt_step_invariance_coarse_vs_1ms"] = (
        coarse["fingerprint"] == fine["fingerprint"]
    )

    print(
        f"request #{rt['request_frame_id']} up  "
        f"{rt['request_started_ms']}..{rt['request_last_byte_arrival_ms']} "
        f"({rt['request_wire_bytes']}B)"
    )
    print(
        f"prepare {rt['prepare_started_ms']}..{rt['prepare_ends_ms']} "
        f"({RT_PREPARE}ms)  "
        f"gap image segment wire lengths={gap_lens} idle={rt['gap_idle_ms']}ms"
    )
    print(
        f"reply #{rt['reply_frame_id']} down "
        f"{rt['reply_started_ms']}..{rt['reply_completed_ms']} "
        f"({rt['reply_wire_bytes']}B)  "
        f"RTT(request online -> reply complete)={rt['rtt_ms']}ms "
        f"= {w_req}+{RT_PREPARE}+{w_ack}"
    )
    print(f"duplicate round trip -> HTTP {coarse['busy_status']} "
          f"reason={coarse['busy_body'].get('reason')}")
    print(f"coarse vs 1ms-stepped timeline identical: "
          f"{coarse['fingerprint'] == fine['fingerprint']} "
          f"({len(coarse['fingerprint'])} frames)")
    print(f"image delivered at {coarse['image']['delivered_ms']}ms, "
          f"verified={coarse['image']['verified']}")

    # Edge probes against the live server through the one-click demo.
    demo = call("POST", "/demo/roundtrip", {"prepare_ms": RT_PREPARE})
    checks["demo_roundtrip_ok"] = demo["ok"] is True
    checks["demo_invariance_reported"] = demo["invariance"]["identical"] is True
    for probe in demo["probes"]:
        print(f"  probe {probe['name']}: ok={probe['ok']} "
              f"prepare={probe['prepare_ms']} "
              f"gap_lens={probe['checks']['gap_image_segment_lengths']} "
              f"idle={probe['checks']['gap_idle_ms']} "
              f"punctual={probe['checks']['reply_punctual']}")


def main() -> int:
    checks: dict[str, object] = {}
    try:
        legacy_scenario(checks)
        roundtrip_section(checks)
    except Exception as exc:  # noqa: BLE001 - report and fail the self-check
        print(f"\nSELF-CHECK ERROR: {type(exc).__name__}: {exc}")
        return 2

    print("\n" + "=" * 72)
    print("CHECK SUMMARY")
    print("=" * 72)
    failed = [k for k, v in checks.items() if not v]
    for key, value in checks.items():
        print(f"  [{'PASS' if value else 'FAIL'}] {key}")
    print(f"\n{len(checks) - len(failed)}/{len(checks)} checks passed")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
