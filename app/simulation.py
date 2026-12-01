"""Deterministic low-speed link simulator.

The simulated line transports exactly one byte per simulated millisecond.
A single shared line carries frames in two directions:

* ``up``   (camera -> receiver): image segments (each with a 2-byte header),
  ordinary one-way time-sync frames, and round-trip sync *requests*;
* ``down`` (receiver -> camera): round-trip sync *replies*.

Two logical queues share the forward direction:

* image segments (FIFO per image, FIFO across images), each carrying a
  2-byte segment header that is part of the on-wire segment length;
* time-sync frames (FIFO), which are dispatched with priority at every
  frame boundary.

An image is cut into segments lazily, at the moment a segment starts.  This
is what makes a segment-limit change apply to the *remaining* image bytes
while the segment already on the wire finishes untouched.

Round-trip sync (``submit_sync(..., reply_content=..., prepare_ms=...)``)
adds a session on top of the same line:

1. The request is an ordinary sync-queue frame (priority over images, FIFO
   among sync frames).
2. The receiver starts preparing only after the request's last byte arrives;
   preparation lasts ``prepare_ms`` simulated milliseconds (0 is allowed).
3. When preparation ends the reply is dispatched immediately, reverse along
   the same line, and is sent to completion like every other frame.
4. While a session is in its preparation window the forward scheduler packs
   frames into the gap ``[request_last_arrival, reply_start)``.  Queued
   one-way sync heads get priority in FIFO order when they wholly fit; a head
   that cannot fit is deferred until after the reply.  Image segments fill
   the remaining gap: a normal cut is used when it fits, otherwise the
   segment may be cut short to fit (``shortened_for_gap``), and if even a
   minimal 3-byte segment cannot fit the gap is left idle (``gap_idle_ms``).
   Because every gap placement is size-checked against the absolute reply
   deadline, the line is free exactly when the reply must go out: the reply
   is always punctual, independent of how ``advance`` calls are chunked.

At most one round-trip session may be outstanding; a second round-trip
request is rejected with :class:`RoundtripInProgressError`, while ordinary
one-way sync frames keep enqueuing.
"""

from __future__ import annotations

import base64
import hashlib
import os
import struct
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

BYTES_PER_MS = 1
SEGMENT_HEADER_BYTES = 2
MIN_SEGMENT_LIMIT = SEGMENT_HEADER_BYTES + 1  # header + at least one data byte
MAX_SEGMENT_LIMIT = 4096
MAX_IMAGE_BYTES = 32_768  # 15-bit sequence numbers: 0..32767
MAX_SYNC_BYTES = 256
MAX_PREPARE_MS = 10_000_000

# Directions / frame roles.
DIRECTION_UP = "up"      # camera -> receiver
DIRECTION_DOWN = "down"  # receiver -> camera

ROLE_IMAGE_SEGMENT = "image_segment"
ROLE_ONEWAY_SYNC = "oneway_sync"
ROLE_RT_REQUEST = "rt_request"
ROLE_RT_REPLY = "rt_reply"

# Round-trip session lifecycle.
RT_STATUS_QUEUED = "queued"                # request still in the sync queue
RT_STATUS_REQUEST_SENDING = "request_sending"
RT_STATUS_PREPARING = "preparing"         # request fully received, preparing
RT_STATUS_REPLY_SENDING = "reply_sending"
RT_STATUS_DONE = "done"

# 2-byte, big-endian header:
#   bit 15      = LAST segment of the image
#   bits 14..0  = zero-based segment sequence number
_HEADER_LAST_MASK = 0x8000
_HEADER_SEQ_MASK = 0x7FFF

_DEFAULT_LIMIT_FALLBACK = 22


class RoundtripInProgressError(RuntimeError):
    """Raised when a new round-trip request arrives while one is outstanding."""

    def __init__(self, active_roundtrip: dict[str, Any]) -> None:
        self.active_roundtrip = active_roundtrip
        super().__init__(
            "A round-trip sync is already in progress; new round-trip "
            "requests are rejected until its reply is fully received."
        )


def _default_segment_limit() -> int:
    raw = os.environ.get("DEFAULT_SEGMENT_LIMIT", str(_DEFAULT_LIMIT_FALLBACK))
    try:
        value = int(raw)
    except ValueError:
        return _DEFAULT_LIMIT_FALLBACK
    if MIN_SEGMENT_LIMIT <= value <= MAX_SEGMENT_LIMIT:
        return value
    return _DEFAULT_LIMIT_FALLBACK


@dataclass
class FrameRecord:
    """One frame that has entered the line (complete or still in flight)."""

    frame_id: int
    kind: str  # "image" | "sync"
    wire_bytes: int
    content_bytes: int
    started_ms: int
    header: bytes = b""
    content: bytes = b""
    image_id: Optional[int] = None
    sync_id: Optional[int] = None
    segment_seq: Optional[int] = None
    last_segment: Optional[bool] = None
    note: Optional[str] = None
    bytes_received: int = 0
    first_byte_arrival_ms: Optional[int] = None
    last_byte_arrival_ms: Optional[int] = None
    completed_ms: Optional[int] = None
    # Two-direction / round-trip metadata.  All legacy frames default to the
    # forward direction and the plain roles, so old timelines are unchanged.
    direction: str = DIRECTION_UP
    frame_role: Optional[str] = None
    rt_id: Optional[int] = None
    gap_rt_id: Optional[int] = None
    shortened_for_gap: bool = False
    gap_deadline_ms: Optional[int] = None

    @property
    def completed(self) -> bool:
        return self.completed_ms is not None

    @property
    def header_bytes(self) -> int:
        return len(self.header)


@dataclass
class ImageJob:
    image_id: int
    name: str
    content: bytes
    sha256: str
    submitted_ms: int
    enqueue_order: int
    status: str = "queued"  # queued | transmitting | delivered | error
    offset: int = 0
    seq_to_send: int = 0
    expected_seq: int = 0
    segments: list[FrameRecord] = field(default_factory=list)
    reassembled: bytes = b""
    delivered_ms: Optional[int] = None
    verified: bool = False
    error: Optional[str] = None

    @property
    def original_bytes(self) -> int:
        return len(self.content)


@dataclass
class SyncJob:
    sync_id: int
    content: bytes
    note: Optional[str]
    submitted_ms: int
    enqueue_order: int
    frame_id: Optional[int] = None
    started_ms: Optional[int] = None
    completed_ms: Optional[int] = None
    rt_id: Optional[int] = None  # set when this sync frame is an RT request

    @property
    def wire_bytes(self) -> int:
        return len(self.content)


@dataclass
class RoundTripSession:
    """One round-trip sync exchange: request up, preparation, reply down."""

    rt_id: int
    sync_id: int
    request_content: bytes
    reply_content: bytes
    prepare_ms: int
    submitted_ms: int
    enqueue_order: int
    status: str = RT_STATUS_QUEUED
    request_frame_id: Optional[int] = None
    reply_frame_id: Optional[int] = None
    request_started_ms: Optional[int] = None  # request 上线 (line acquire)
    request_first_byte_arrival_ms: Optional[int] = None
    request_last_byte_arrival_ms: Optional[int] = None
    prepare_started_ms: Optional[int] = None  # == request last-byte arrival
    prepare_ends_ms: Optional[int] = None
    reply_started_ms: Optional[int] = None  # reply 上线, == prepare end
    reply_first_byte_arrival_ms: Optional[int] = None
    reply_last_byte_arrival_ms: Optional[int] = None
    reply_completed_ms: Optional[int] = None
    rtt_ms: Optional[int] = None  # request started -> reply fully received
    gap_idle_ms: int = 0
    gap_frame_ids: list[int] = field(default_factory=list)


class LinkEngine:
    """Single simulated line plus a receiver that reassembles images."""

    def __init__(self, segment_limit: Optional[int] = None) -> None:
        self._lock = threading.RLock()
        self._default_segment_limit = (
            segment_limit if segment_limit is not None else _default_segment_limit()
        )
        if not (
            MIN_SEGMENT_LIMIT <= self._default_segment_limit <= MAX_SEGMENT_LIMIT
        ):
            self._default_segment_limit = _DEFAULT_LIMIT_FALLBACK
        self._reset_unlocked()

    # ------------------------------------------------------------------ reset
    def _reset_unlocked(self) -> None:
        self.clock_ms = 0
        self.segment_limit = self._default_segment_limit
        self.image_queue: deque[ImageJob] = deque()
        self.sync_queue: deque[SyncJob] = deque()
        self.images: dict[int, ImageJob] = {}
        self.sync_jobs: dict[int, SyncJob] = {}
        self.roundtrips: dict[int, RoundTripSession] = {}
        self.active_rt_id: Optional[int] = None
        self.frames: list[FrameRecord] = []
        self.active: Optional[FrameRecord] = None
        self.total_bytes_received = 0
        self.next_image_id = 1
        self.next_sync_id = 1
        self.next_rt_id = 1
        self.next_frame_id = 1
        self.next_enqueue_order = 1

    def reset(self) -> None:
        with self._lock:
            self._reset_unlocked()

    # --------------------------------------------------------------- submits
    def submit_image(self, name: Optional[str], content: bytes) -> dict[str, Any]:
        if not content:
            raise ValueError("image content must not be empty")
        if len(content) > MAX_IMAGE_BYTES:
            raise ValueError(f"image content exceeds {MAX_IMAGE_BYTES} bytes")
        with self._lock:
            image_id = self.next_image_id
            self.next_image_id += 1
            job = ImageJob(
                image_id=image_id,
                name=name or f"image-{image_id}",
                content=content,
                sha256=hashlib.sha256(content).hexdigest(),
                submitted_ms=self.clock_ms,
                enqueue_order=self.next_enqueue_order,
            )
            self.next_enqueue_order += 1
            self.image_queue.append(job)
            self.images[image_id] = job
            return {
                "image_id": image_id,
                "enqueue_order": job.enqueue_order,
                "queued_position": len(self.image_queue),
                "name": job.name,
                "original_bytes": job.original_bytes,
                "sha256": job.sha256,
                "submitted_ms": job.submitted_ms,
                "segment_limit_at_submit": self.segment_limit,
                "clock_ms": self.clock_ms,
            }

    def submit_sync(
        self,
        content: bytes,
        note: Optional[str] = None,
        reply_content: Optional[bytes] = None,
        prepare_ms: int = 0,
    ) -> dict[str, Any]:
        """Enqueue a sync frame.

        Without ``reply_content`` this is the legacy one-way sync frame.
        With ``reply_content`` it opens a round-trip session: the request is
        sent like any sync frame, the receiver prepares for ``prepare_ms``
        and then sends ``reply_content`` back on the reverse direction.
        """
        if not content:
            raise ValueError("sync frame content must not be empty")
        if len(content) > MAX_SYNC_BYTES:
            raise ValueError(f"sync frame content exceeds {MAX_SYNC_BYTES} bytes")
        is_roundtrip = reply_content is not None
        if is_roundtrip:
            if not reply_content:
                raise ValueError("round-trip reply content must not be empty")
            if len(reply_content) > MAX_SYNC_BYTES:
                raise ValueError(
                    f"sync reply content exceeds {MAX_SYNC_BYTES} bytes"
                )
            if not isinstance(prepare_ms, int) or prepare_ms < 0:
                raise ValueError("prepare_ms must be a non-negative integer")
            if prepare_ms > MAX_PREPARE_MS:
                raise ValueError(f"prepare_ms exceeds {MAX_PREPARE_MS}")

        with self._lock:
            rt_id: Optional[int] = None
            session: Optional[RoundTripSession] = None
            if is_roundtrip:
                active = self._active_roundtrip()
                if active is not None:
                    # Reject before allocating any id / queue slot / clock
                    # change: the caller gets the active session report.
                    raise RoundtripInProgressError(self._roundtrip_view(active))
                rt_id = self.next_rt_id
                self.next_rt_id += 1

            sync_id = self.next_sync_id
            self.next_sync_id += 1
            job = SyncJob(
                sync_id=sync_id,
                content=content,
                note=note,
                submitted_ms=self.clock_ms,
                enqueue_order=self.next_enqueue_order,
                rt_id=rt_id,
            )
            self.next_enqueue_order += 1
            self.sync_queue.append(job)
            self.sync_jobs[sync_id] = job

            if is_roundtrip and rt_id is not None and reply_content is not None:
                session = RoundTripSession(
                    rt_id=rt_id,
                    sync_id=sync_id,
                    request_content=content,
                    reply_content=reply_content,
                    prepare_ms=prepare_ms,
                    submitted_ms=self.clock_ms,
                    enqueue_order=job.enqueue_order,
                )
                self.roundtrips[rt_id] = session
                self.active_rt_id = rt_id

            sync_ahead = len(self.sync_queue) + (
                1 if self.active is not None and self.active.kind == "sync" else 0
            )
            return {
                "sync_id": sync_id,
                "enqueue_order": job.enqueue_order,
                "queued_position": sync_ahead,
                "wire_bytes": job.wire_bytes,
                "submitted_ms": job.submitted_ms,
                "clock_ms": self.clock_ms,
                "mode": "roundtrip" if is_roundtrip else "oneway",
                "roundtrip_id": rt_id,
                "rt_id": rt_id,
                "prepare_ms": prepare_ms if is_roundtrip else 0,
                "reply_wire_bytes": (
                    len(reply_content) if is_roundtrip and reply_content else None
                ),
                "roundtrip_status": session.status if session is not None else None,
            }

    # ----------------------------------------------------------- limit logic
    def change_segment_limit(self, requested: int) -> dict[str, Any]:
        with self._lock:
            previous = self.segment_limit
            in_flight = None
            if self.active is not None:
                in_flight = self._frame_view(self.active)

            if requested < MIN_SEGMENT_LIMIT:
                return {
                    "applied": False,
                    "reason": "limit_below_minimum",
                    "message": (
                        "上限不足以容纳 2 字节段头和至少 1 字节数据，"
                        "改动已退回。"
                    ),
                    "requested_limit": requested,
                    "previous_limit": previous,
                    "current_limit": self.segment_limit,
                    "minimum_limit": MIN_SEGMENT_LIMIT,
                    "in_flight_frame": in_flight,
                }
            if requested > MAX_SEGMENT_LIMIT:
                return {
                    "applied": False,
                    "reason": "limit_above_maximum",
                    "message": "上限超过联调允许的最大值，改动已退回。",
                    "requested_limit": requested,
                    "previous_limit": previous,
                    "current_limit": self.segment_limit,
                    "maximum_limit": MAX_SEGMENT_LIMIT,
                    "in_flight_frame": in_flight,
                }

            self.segment_limit = requested
            return {
                "applied": True,
                "reason": None,
                "message": (
                    "改动已生效；正在发送的段按原长度发完，"
                    "其后先发送排队的对时帧，再按新上限切分图像。"
                ),
                "requested_limit": requested,
                "previous_limit": previous,
                "current_limit": self.segment_limit,
                "segment_data_capacity": requested - SEGMENT_HEADER_BYTES,
                "effective_from": "next_segment_start",
                "in_flight_frame": in_flight,
            }

    # ---------------------------------------------------------------- advance
    def advance(self, ms: int) -> dict[str, Any]:
        with self._lock:
            clock_before = self.clock_ms
            completed: list[FrameRecord] = []
            delivered: list[ImageJob] = []
            idle_ms = 0
            remaining = ms

            while remaining > 0:
                if self.active is None:
                    # At a frame boundary: dispatch the next frame or burn
                    # an idle interval (fully idle, or a gap kept empty so
                    # the reverse reply can take the line exactly on time).
                    kind, idle_burn, gap_rt = self._boundary_dispatch(remaining)
                    if kind == "idle":
                        step_idle = min(idle_burn, remaining)
                        self.clock_ms += step_idle
                        idle_ms += step_idle
                        if gap_rt is not None:
                            gap_rt.gap_idle_ms += step_idle
                        remaining -= step_idle
                        continue

                frame = self.active
                assert frame is not None
                need = frame.wire_bytes - frame.bytes_received
                step = min(need, remaining)
                if frame.first_byte_arrival_ms is None:
                    frame.first_byte_arrival_ms = self.clock_ms + 1
                frame.bytes_received += step
                frame.last_byte_arrival_ms = self.clock_ms + step
                self.total_bytes_received += step
                self.clock_ms += step
                remaining -= step

                if frame.bytes_received == frame.wire_bytes:
                    frame.completed_ms = self.clock_ms
                    job = self._complete_frame(frame)
                    completed.append(frame)
                    self.active = None
                    if job is not None:
                        delivered.append(job)

            roundtrips_completed = [
                self._roundtrip_view(rt)
                for rt in self.roundtrips.values()
                if rt.status == RT_STATUS_DONE
                and rt.reply_completed_ms is not None
                and rt.reply_completed_ms > clock_before
            ]

            return {
                "requested_ms": ms,
                "clock_before_ms": clock_before,
                "clock_after_ms": self.clock_ms,
                "advanced_ms": self.clock_ms - clock_before,
                "idle_ms": idle_ms,
                "frames_completed": [self._frame_view(f) for f in completed],
                "images_delivered": [self._image_summary(j) for j in delivered],
                "roundtrips_completed": roundtrips_completed,
                "state": self._state_view(),
            }

    def _boundary_dispatch(
        self, remaining: int
    ) -> tuple[str, int, Optional[RoundTripSession]]:
        """Decide the next action at a frame boundary.

        Returns ``("frame", 0, None)`` when a frame was started (``self.active``
        is set), or ``("idle", ms, session)`` asking the caller to advance the
        clock by up to ``ms`` with the line empty.  ``session`` is the RT
        session whose gap this idle time belongs to (``None`` for fully idle).
        """
        rt = self._active_roundtrip()
        if rt is not None and rt.status == RT_STATUS_PREPARING:
            return self._gap_dispatch(rt)
        if self._start_next_frame():
            return ("frame", 0, None)
        # Nothing queued anywhere: burn the whole remaining budget as idle.
        return ("idle", remaining, None)

    def _gap_dispatch(
        self, rt: RoundTripSession
    ) -> tuple[str, int, Optional[RoundTripSession]]:
        """Pack the preparation gap before the punctual reverse reply."""
        deadline = rt.prepare_ends_ms
        assert deadline is not None
        gap = deadline - self.clock_ms

        if gap <= 0:
            # Preparation finished (or the gap was exactly consumed): the
            # reply takes the reverse line immediately.
            self._dispatch_reply(rt)
            return ("frame", 0, None)

        # Priority 1: queued one-way sync frames in FIFO order.  The head
        # must fit wholly; if it does not, FIFO blocks the whole sync queue
        # and it is deferred until after the reply.
        if self.sync_queue:
            head = self.sync_queue[0]
            if head.wire_bytes <= gap:
                self.sync_queue.popleft()
                self._start_sync_job_frame(head, gap_rt=rt, deadline=deadline)
                return ("frame", 0, None)

        # Priority 2: image segments fill the rest of the gap.
        if self.image_queue:
            job = self.image_queue[0]
            capacity = self.segment_limit - SEGMENT_HEADER_BYTES
            want = min(capacity, job.original_bytes - job.offset)
            if want <= 0:
                # Defensive: an exhausted head should have been removed.
                job.status = "error"
                job.error = "image_exhausted_without_last_segment"
                self.image_queue.popleft()
                return self._gap_dispatch(rt)

            normal_wire = SEGMENT_HEADER_BYTES + want
            if normal_wire <= gap:
                # Normal cut fits the gap exactly as the current limit says.
                self._start_image_segment(
                    job, want, gap_rt=rt, deadline=deadline, shortened=False
                )
                return ("frame", 0, None)

            # The normal segment does not fit: temporarily cut it shorter so
            # a legal segment (2-byte header + >= 1 data byte) fits.
            short_data = gap - SEGMENT_HEADER_BYTES
            if short_data >= 1:
                take = min(want, short_data)
                self._start_image_segment(
                    job, take, gap_rt=rt, deadline=deadline, shortened=True
                )
                return ("frame", 0, None)

            # The gap is smaller than a minimum segment (3 bytes): leave it
            # empty and wait until the reply deadline.
        return ("idle", gap, rt)

    def _dispatch_reply(self, rt: RoundTripSession) -> None:
        frame_id = self._new_frame_id()
        frame = FrameRecord(
            frame_id=frame_id,
            kind="sync",
            direction=DIRECTION_DOWN,
            frame_role=ROLE_RT_REPLY,
            wire_bytes=len(rt.reply_content),
            content_bytes=len(rt.reply_content),
            started_ms=self.clock_ms,
            content=rt.reply_content,
            note=f"roundtrip-reply-{rt.rt_id}",
            rt_id=rt.rt_id,
        )
        self.frames.append(frame)
        self.active = frame
        rt.reply_frame_id = frame_id
        rt.reply_started_ms = self.clock_ms
        rt.status = RT_STATUS_REPLY_SENDING

    def _start_next_frame(self) -> bool:
        """Dispatch the next frame at the current clock.  No ms elapses here."""
        if self.sync_queue:
            job = self.sync_queue.popleft()
            self._start_sync_job_frame(job)
            return True

        if self.image_queue:
            job = self.image_queue[0]
            capacity = self.segment_limit - SEGMENT_HEADER_BYTES
            take = min(capacity, job.original_bytes - job.offset)
            if take <= 0:
                # Defensive: an exhausted head should have been removed.
                job.status = "error"
                job.error = "image_exhausted_without_last_segment"
                self.image_queue.popleft()
                return self._start_next_frame()
            self._start_image_segment(job, take)
            return True

        return False

    def _start_sync_job_frame(
        self,
        job: SyncJob,
        *,
        gap_rt: Optional[RoundTripSession] = None,
        deadline: Optional[int] = None,
    ) -> FrameRecord:
        frame_id = self._new_frame_id()
        is_request = job.rt_id is not None
        frame = FrameRecord(
            frame_id=frame_id,
            kind="sync",
            direction=DIRECTION_UP,
            frame_role=ROLE_RT_REQUEST if is_request else ROLE_ONEWAY_SYNC,
            wire_bytes=job.wire_bytes,
            content_bytes=job.wire_bytes,
            started_ms=self.clock_ms,
            content=job.content,
            note=job.note,
            sync_id=job.sync_id,
            rt_id=job.rt_id,
        )
        if gap_rt is not None:
            frame.gap_rt_id = gap_rt.rt_id
            frame.gap_deadline_ms = deadline
            gap_rt.gap_frame_ids.append(frame_id)
        job.frame_id = frame_id
        job.started_ms = self.clock_ms
        if is_request and job.rt_id is not None:
            rt = self.roundtrips.get(job.rt_id)
            if rt is not None and rt.status == RT_STATUS_QUEUED:
                rt.request_frame_id = frame_id
                rt.request_started_ms = self.clock_ms
                rt.status = RT_STATUS_REQUEST_SENDING
        self.frames.append(frame)
        self.active = frame
        return frame

    def _start_image_segment(
        self,
        job: ImageJob,
        take: int,
        *,
        gap_rt: Optional[RoundTripSession] = None,
        deadline: Optional[int] = None,
        shortened: bool = False,
    ) -> FrameRecord:
        seq = job.seq_to_send
        last = job.offset + take == job.original_bytes
        raw_header = (seq & _HEADER_SEQ_MASK) | (
            _HEADER_LAST_MASK if last else 0
        )
        header = struct.pack(">H", raw_header)
        payload = job.content[job.offset : job.offset + take]
        frame_id = self._new_frame_id()
        frame = FrameRecord(
            frame_id=frame_id,
            kind="image",
            direction=DIRECTION_UP,
            frame_role=ROLE_IMAGE_SEGMENT,
            wire_bytes=SEGMENT_HEADER_BYTES + take,
            content_bytes=take,
            started_ms=self.clock_ms,
            header=header,
            content=payload,
            image_id=job.image_id,
            segment_seq=seq,
            last_segment=last,
            shortened_for_gap=shortened,
            gap_rt_id=gap_rt.rt_id if gap_rt is not None else None,
            gap_deadline_ms=deadline if gap_rt is not None else None,
        )
        if gap_rt is not None:
            gap_rt.gap_frame_ids.append(frame_id)
        job.offset += take
        job.seq_to_send += 1
        job.segments.append(frame)
        if job.status == "queued":
            job.status = "transmitting"
        self.frames.append(frame)
        self.active = frame
        return frame

    def _complete_frame(self, frame: FrameRecord) -> Optional[ImageJob]:
        if frame.kind == "sync":
            if frame.sync_id is not None:
                job = self.sync_jobs.get(frame.sync_id)
                if job is not None:
                    job.completed_ms = self.clock_ms

            if frame.frame_role == ROLE_RT_REQUEST and frame.rt_id is not None:
                rt = self.roundtrips.get(frame.rt_id)
                if rt is not None and rt.status == RT_STATUS_REQUEST_SENDING:
                    # Receiver has collected the whole request; preparation
                    # starts now and ends at an absolute deadline.
                    rt.status = RT_STATUS_PREPARING
                    rt.request_first_byte_arrival_ms = frame.first_byte_arrival_ms
                    rt.request_last_byte_arrival_ms = frame.last_byte_arrival_ms
                    rt.prepare_started_ms = self.clock_ms
                    rt.prepare_ends_ms = self.clock_ms + rt.prepare_ms
            elif frame.frame_role == ROLE_RT_REPLY and frame.rt_id is not None:
                rt = self.roundtrips.get(frame.rt_id)
                if rt is not None and rt.status == RT_STATUS_REPLY_SENDING:
                    rt.status = RT_STATUS_DONE
                    rt.reply_first_byte_arrival_ms = frame.first_byte_arrival_ms
                    rt.reply_last_byte_arrival_ms = frame.last_byte_arrival_ms
                    rt.reply_completed_ms = self.clock_ms
                    anchor = rt.request_started_ms if rt.request_started_ms is not None else self.clock_ms
                    rt.rtt_ms = self.clock_ms - anchor
                    if self.active_rt_id == rt.rt_id:
                        self.active_rt_id = None
            return None

        assert frame.image_id is not None
        job = self.images[frame.image_id]
        # The receiver parses the actual on-wire header, not sender state.
        raw_header = struct.unpack(">H", frame.header)[0]
        seq = raw_header & _HEADER_SEQ_MASK
        last = bool(raw_header & _HEADER_LAST_MASK)

        if seq != job.expected_seq:
            job.status = "error"
            job.error = (
                f"segment_sequence_gap: expected {job.expected_seq}, got {seq}"
            )
        else:
            job.reassembled += frame.content
            job.expected_seq += 1

        if not last:
            return None

        # Last segment arrived: the receiver may now deliver the image.
        if job.status != "error":
            received_sha = hashlib.sha256(job.reassembled).hexdigest()
            if (
                len(job.reassembled) == job.original_bytes
                and received_sha == job.sha256
            ):
                job.status = "delivered"
                job.verified = True
                job.delivered_ms = self.clock_ms
            else:
                job.status = "error"
                job.error = (
                    "image_verification_failed: assembled bytes differ from original"
                )

        if self.image_queue and self.image_queue[0] is job:
            self.image_queue.popleft()
        return job if job.status == "delivered" else None

    def _active_roundtrip(self) -> Optional[RoundTripSession]:
        if self.active_rt_id is None:
            return None
        rt = self.roundtrips.get(self.active_rt_id)
        if rt is None or rt.status == RT_STATUS_DONE:
            self.active_rt_id = None
            return None
        return rt

    def _new_frame_id(self) -> int:
        frame_id = self.next_frame_id
        self.next_frame_id += 1
        return frame_id

    def _frame_by_id(self, frame_id: Optional[int]) -> Optional[FrameRecord]:
        if frame_id is None:
            return None
        for frame in self.frames:
            if frame.frame_id == frame_id:
                return frame
        return None

    def estimate_ms_to_deliver(self, image_id: Optional[int] = None) -> int:
        """Exact wire time remaining until the target image is delivered.

        Only valid while nothing new is submitted and no limit/frame changes
        happen in between.  Sync frames queue ahead of all image segments, so
        their bytes are added first; each queued image is then measured with
        the current segment capacity.
        """
        with self._lock:
            if image_id is not None:
                job = self.images.get(image_id)
                if job is None:
                    raise KeyError(image_id)
                if job.status in ("delivered", "error"):
                    return 0

            total = 0
            if self.active is not None:
                total += self.active.wire_bytes - self.active.bytes_received
            total += sum(job.wire_bytes for job in self.sync_queue)

            capacity = self.segment_limit - SEGMENT_HEADER_BYTES
            for job in self.image_queue:
                data_left = job.original_bytes - job.offset
                segments = (data_left + capacity - 1) // capacity
                total += data_left + SEGMENT_HEADER_BYTES * segments
                if image_id is not None and job.image_id == image_id:
                    return total
            return total

    # ---------------------------------------------------------------- queries
    def get_state(self) -> dict[str, Any]:
        with self._lock:
            return self._state_view()

    def get_received(
        self,
        kind: Optional[str] = None,
        include_sending: bool = True,
        direction: Optional[str] = None,
    ) -> dict[str, Any]:
        with self._lock:
            frames = [
                f
                for f in self.frames
                if (kind is None or f.kind == kind)
                and (direction is None or f.direction == direction)
                and (include_sending or f.completed)
            ]
            return {
                "clock_ms": self.clock_ms,
                "total_bytes_received": self.total_bytes_received,
                "bytes_per_ms": BYTES_PER_MS,
                "frame_count": len(frames),
                "frames": [self._frame_view(f) for f in frames],
            }

    def get_images(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._image_summary(j) for j in self.images.values()]

    def get_image(self, image_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            job = self.images.get(image_id)
            return None if job is None else self._image_detail(job)

    def get_frame(self, frame_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            for frame in self.frames:
                if frame.frame_id == frame_id:
                    return self._frame_view(frame)
            return None

    def get_roundtrips(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._roundtrip_view(rt) for rt in self.roundtrips.values()]

    def get_roundtrip(self, rt_id: int) -> Optional[dict[str, Any]]:
        with self._lock:
            rt = self.roundtrips.get(rt_id)
            return None if rt is None else self._roundtrip_view(rt)

    # ------------------------------------------------------------------ views
    def _state_view(self) -> dict[str, Any]:
        completed_frames = sum(1 for f in self.frames if f.completed)
        active_rt = self._active_roundtrip()
        return {
            "clock_ms": self.clock_ms,
            "bandwidth_bytes_per_ms": BYTES_PER_MS,
            "segment_limit": self.segment_limit,
            "segment_header_bytes": SEGMENT_HEADER_BYTES,
            "segment_data_capacity": self.segment_limit - SEGMENT_HEADER_BYTES,
            "minimum_segment_limit": MIN_SEGMENT_LIMIT,
            "maximum_segment_limit": MAX_SEGMENT_LIMIT,
            "total_bytes_received": self.total_bytes_received,
            "queued_images": len(self.image_queue),
            "queued_sync_frames": len(self.sync_queue),
            "in_flight_frame": (
                self._frame_view(self.active) if self.active is not None else None
            ),
            "active_roundtrip": (
                self._roundtrip_view(active_rt) if active_rt is not None else None
            ),
            "counts": {
                "images_submitted": len(self.images),
                "images_delivered": sum(
                    1 for j in self.images.values() if j.status == "delivered"
                ),
                "images_in_error": sum(
                    1 for j in self.images.values() if j.status == "error"
                ),
                "sync_frames_submitted": len(self.sync_jobs),
                "sync_frames_completed": sum(
                    1 for j in self.sync_jobs.values() if j.completed_ms is not None
                ),
                "roundtrips_submitted": len(self.roundtrips),
                "roundtrips_completed": sum(
                    1
                    for rt in self.roundtrips.values()
                    if rt.status == RT_STATUS_DONE
                ),
                "frames_started": len(self.frames),
                "frames_completed": completed_frames,
            },
        }

    def _frame_view(self, frame: FrameRecord) -> dict[str, Any]:
        payload_base64 = None
        if frame.kind == "sync" and frame.completed:
            payload_base64 = base64.b64encode(frame.content).decode("ascii")
        return {
            "frame_id": frame.frame_id,
            "kind": frame.kind,
            "direction": frame.direction,
            "frame_role": frame.frame_role,
            "started_ms": frame.started_ms,
            "header_bytes": frame.header_bytes,
            "content_bytes": frame.content_bytes,
            "wire_bytes": frame.wire_bytes,
            "bytes_received": frame.bytes_received,
            "first_byte_arrival_ms": frame.first_byte_arrival_ms,
            "last_byte_arrival_ms": frame.last_byte_arrival_ms,
            "completed_ms": frame.completed_ms,
            "status": "received" if frame.completed else "sending",
            "image_id": frame.image_id,
            "segment_seq": frame.segment_seq,
            "last_segment": frame.last_segment,
            "header_hex": frame.header.hex() if frame.header else None,
            "note": frame.note,
            "payload_base64": payload_base64,
            "rt_id": frame.rt_id,
            "gap_rt_id": frame.gap_rt_id,
            "shortened_for_gap": frame.shortened_for_gap,
            "gap_deadline_ms": frame.gap_deadline_ms,
        }

    def _roundtrip_view(self, rt: RoundTripSession) -> dict[str, Any]:
        request_frame = self._frame_by_id(rt.request_frame_id)
        reply_frame = self._frame_by_id(rt.reply_frame_id)
        gap_frames = [
            self._frame_view(frame)
            for fid in rt.gap_frame_ids
            if (frame := self._frame_by_id(fid)) is not None
        ]
        gap_image_segments = [f for f in gap_frames if f["kind"] == "image"]
        gap_sync_frames = [f for f in gap_frames if f["kind"] == "sync"]
        return {
            "roundtrip_id": rt.rt_id,
            "rt_id": rt.rt_id,
            "sync_id": rt.sync_id,
            "mode": "roundtrip",
            "status": rt.status,
            "prepare_ms": rt.prepare_ms,
            "submitted_ms": rt.submitted_ms,
            "enqueue_order": rt.enqueue_order,
            "request_frame_id": rt.request_frame_id,
            "reply_frame_id": rt.reply_frame_id,
            "request": self._frame_view(request_frame) if request_frame else None,
            "reply": self._frame_view(reply_frame) if reply_frame else None,
            "request_wire_bytes": len(rt.request_content),
            "reply_wire_bytes": len(rt.reply_content),
            "request_started_ms": rt.request_started_ms,
            "request_first_byte_arrival_ms": rt.request_first_byte_arrival_ms,
            "request_last_byte_arrival_ms": rt.request_last_byte_arrival_ms,
            "prepare_started_ms": rt.prepare_started_ms,
            "prepare_ends_ms": rt.prepare_ends_ms,
            "reply_started_ms": rt.reply_started_ms,
            "reply_first_byte_arrival_ms": rt.reply_first_byte_arrival_ms,
            "reply_last_byte_arrival_ms": rt.reply_last_byte_arrival_ms,
            "reply_completed_ms": rt.reply_completed_ms,
            "rtt_ms": rt.rtt_ms,
            "rtt_breakdown_ms": {
                "request_wire_ms": len(rt.request_content),
                "prepare_ms": rt.prepare_ms,
                "reply_wire_ms": len(rt.reply_content),
            },
            "gap_idle_ms": rt.gap_idle_ms,
            "gap_frames": gap_frames,
            "gap_image_segments": gap_image_segments,
            "gap_sync_frames": gap_sync_frames,
            "clock_ms": self.clock_ms,
        }

    def _queue_position(self, job: ImageJob) -> Optional[int]:
        for index, queued in enumerate(self.image_queue, start=1):
            if queued is job:  # identity, not dataclass equality
                return index
        return None

    def _image_summary(self, job: ImageJob) -> dict[str, Any]:
        return {
            "image_id": job.image_id,
            "name": job.name,
            "enqueue_order": job.enqueue_order,
            "status": job.status,
            "submitted_ms": job.submitted_ms,
            "original_bytes": job.original_bytes,
            "original_sha256": job.sha256,
            "segments_started": len(job.segments),
            "segments_completed": sum(1 for s in job.segments if s.completed),
            "wire_bytes_received": sum(s.bytes_received for s in job.segments),
            "data_bytes_assembled": len(job.reassembled),
            "delivered_ms": job.delivered_ms,
            "verified": job.verified,
            "error": job.error,
            "queued_position": self._queue_position(job),
        }

    def _image_detail(self, job: ImageJob) -> dict[str, Any]:
        detail = self._image_summary(job)
        detail["segments"] = [self._frame_view(s) for s in job.segments]
        detail["received_sha256"] = (
            hashlib.sha256(job.reassembled).hexdigest()
            if job.reassembled
            else None
        )
        detail["content_base64"] = (
            base64.b64encode(job.reassembled).decode("ascii")
            if job.status == "delivered"
            else None
        )
        return detail


engine = LinkEngine()
