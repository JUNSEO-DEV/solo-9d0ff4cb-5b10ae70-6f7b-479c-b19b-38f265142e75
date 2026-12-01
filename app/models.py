"""Pydantic request/response models used by the public API and /docs."""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator

from .simulation import MAX_PREPARE_MS


# ----------------------------------------------------------------- requests
class ImageSubmitRequest(BaseModel):
    content_base64: str = Field(
        ...,
        description="整幅原图的 base64 编码内容（1..32768 字节）。",
        examples=[
            "UEFUUk9MLUNBTS1GUkFNRS0wMDAxLTAwMDItMDAwMy0wMDA0"
        ],
    )
    name: Optional[str] = Field(
        default=None,
        max_length=64,
        description="可读的图像名，缺省自动生成。",
        examples=["patrol-frame-0001"],
    )


class SyncSubmitRequest(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    content_base64: str = Field(
        ...,
        description=(
            "对时请求帧的 base64 编码内容（1..256 字节），对时帧没有段头。"
            "不带应答字段时这是普通单向对时帧（行为与旧版一致）。"
        ),
        examples=["VENYLVNZTkMtMjAyNi0xMi0wMVQwMDowMDowMFp8dGljaz0xNTAw"],
    )
    note: Optional[str] = Field(
        default=None,
        max_length=128,
        description="附注，仅用于演示与检索。",
        examples=["network management time sync"],
    )
    reply_content_base64: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(
            "reply_content_base64",
            "reply_base64",
            "response_content_base64",
            "answer_content_base64",
            "reply",
        ),
        description=(
            "可选：往返对时的应答内容（base64，1..256 字节）。"
            "提供该字段即把本次 /sync 作为往返请求：接收机收齐请求后"
            "准备 prepare_ms 毫秒，随即沿同一线路反向发回该应答。"
        ),
        examples=["VENYLVJURVJPLUFLS0YtMjAyNi0xMi0wMVQwMDowMDowMFo="],
    )
    prepare_ms: int = Field(
        default=0,
        ge=0,
        le=MAX_PREPARE_MS,
        validation_alias=AliasChoices(
            "prepare_ms",
            "prepare_time_ms",
            "preparation_ms",
            "prepare_delay_ms",
        ),
        description=(
            "可选：接收机收齐往返请求后的准备时长（模拟毫秒），可为 0。"
            "默认 0，表示收齐后立即应答。仅在往返请求上有意义。"
        ),
        examples=[0, 5, 40],
    )
    roundtrip: Optional[bool] = Field(
        default=None,
        description=(
            "可选：显式声明这是往返请求。为 true 且未提供应答内容时，"
            "服务端使用默认应答 TC-RT-ACK。已有往返未完成时，新的往返请求"
            "返回 409；普通单向对时帧不受影响，仍可入队。"
        ),
        examples=[True],
    )

    @model_validator(mode="after")
    def _check_roundtrip_fields(self) -> "SyncSubmitRequest":
        if (
            self.prepare_ms > 0
            and self.reply_content_base64 is None
            and not self.roundtrip
        ):
            raise ValueError(
                "prepare_ms 仅用于往返对时：请同时提供 reply_content_base64 "
                "或显式设置 roundtrip=true。"
            )
        return self


class SegmentLimitRequest(BaseModel):
    limit: int = Field(
        ...,
        description=(
            "新的图像分段上限（字节，含 2 字节段头）。最小值 3，"
            "最大值 4096；小于 3 时改动被退回。"
        ),
        examples=[40, 2],
    )


class AdvanceRequest(BaseModel):
    ms: int = Field(
        ...,
        ge=1,
        le=1_000_000,
        description="推进的模拟毫秒数，链路每毫秒传输 1 字节。",
        examples=[37],
    )


class DemoRunRequest(BaseModel):
    image_base64: Optional[str] = Field(
        default=None,
        description=(
            "演示用原图内容；缺省时服务端生成一段多行巡检文本。"
            "注意：演示接口会先重置链路状态。"
        ),
    )
    image_name: str = Field(default="patrol-frame-demo", max_length=64)
    initial_limit: int = Field(default=22, ge=3, le=4096)
    changed_limit: int = Field(default=40, ge=3, le=4096)
    advance_before_change_ms: int = Field(default=33, ge=0, le=100_000)
    max_total_ms: int = Field(default=2000, ge=1, le=10_000_000)


class RoundtripDemoRequest(BaseModel):
    image_base64: Optional[str] = Field(
        default=None,
        description="演示用巡检图；缺省使用内置 490 字节巡检文本。会先重置链路。",
    )
    image_name: str = Field(default="patrol-roundtrip", max_length=64)
    segment_limit: int = Field(default=22, ge=3, le=4096)
    advance_before_request_ms: int = Field(default=33, ge=0, le=100_000)
    request_content_base64: Optional[str] = Field(
        default=None,
        description="往返请求内容；缺省使用内置 TC-RT-REQ 文本。",
    )
    reply_content_base64: Optional[str] = Field(
        default=None,
        description="应答内容；缺省使用内置 TC-RT-ACK 文本。",
    )
    prepare_ms: int = Field(
        default=6,
        ge=0,
        le=1_000_000,
        description="主场景准备时长；默认 6ms，小于 22 字节正常图段，触发临时切短。",
    )
    drain_ms: int = Field(default=4000, ge=1, le=10_000_000)


# ---------------------------------------------------------------- responses
class FrameView(BaseModel):
    frame_id: int
    kind: Literal["image", "sync"]
    direction: Literal["up", "down"] = "up"
    frame_role: Optional[str] = None
    started_ms: int
    header_bytes: int
    content_bytes: int
    wire_bytes: int
    bytes_received: int
    first_byte_arrival_ms: Optional[int]
    last_byte_arrival_ms: Optional[int]
    completed_ms: Optional[int]
    status: Literal["sending", "received"]
    image_id: Optional[int]
    segment_seq: Optional[int]
    last_segment: Optional[bool]
    header_hex: Optional[str]
    note: Optional[str]
    payload_base64: Optional[str]
    rt_id: Optional[int] = None
    gap_rt_id: Optional[int] = None
    shortened_for_gap: bool = False
    gap_deadline_ms: Optional[int] = None


class RoundtripView(BaseModel):
    roundtrip_id: int
    rt_id: int
    sync_id: int
    mode: str
    status: Literal[
        "queued",
        "request_sending",
        "preparing",
        "reply_sending",
        "done",
    ]
    prepare_ms: int
    submitted_ms: int
    enqueue_order: int
    request_frame_id: Optional[int]
    reply_frame_id: Optional[int]
    request: Optional[FrameView]
    reply: Optional[FrameView]
    request_wire_bytes: int
    reply_wire_bytes: int
    request_started_ms: Optional[int]
    request_first_byte_arrival_ms: Optional[int]
    request_last_byte_arrival_ms: Optional[int]
    prepare_started_ms: Optional[int]
    prepare_ends_ms: Optional[int]
    reply_started_ms: Optional[int]
    reply_first_byte_arrival_ms: Optional[int]
    reply_last_byte_arrival_ms: Optional[int]
    reply_completed_ms: Optional[int]
    rtt_ms: Optional[int]
    rtt_breakdown_ms: dict[str, int]
    gap_idle_ms: int
    gap_frames: list[FrameView]
    gap_image_segments: list[FrameView]
    gap_sync_frames: list[FrameView]
    clock_ms: int


class RoundtripListResponse(BaseModel):
    clock_ms: int
    roundtrips: list[RoundtripView]


class StateCounts(BaseModel):
    images_submitted: int
    images_delivered: int
    images_in_error: int
    sync_frames_submitted: int
    sync_frames_completed: int
    roundtrips_submitted: int = 0
    roundtrips_completed: int = 0
    frames_started: int
    frames_completed: int


class StateView(BaseModel):
    clock_ms: int
    bandwidth_bytes_per_ms: int
    segment_limit: int
    segment_header_bytes: int
    segment_data_capacity: int
    minimum_segment_limit: int
    maximum_segment_limit: int
    total_bytes_received: int
    queued_images: int
    queued_sync_frames: int
    in_flight_frame: Optional[FrameView]
    active_roundtrip: Optional[RoundtripView] = None
    counts: StateCounts


class ImageSummary(BaseModel):
    image_id: int
    name: str
    enqueue_order: int
    status: Literal["queued", "transmitting", "delivered", "error"]
    submitted_ms: int
    original_bytes: int
    original_sha256: str
    segments_started: int
    segments_completed: int
    wire_bytes_received: int
    data_bytes_assembled: int
    delivered_ms: Optional[int]
    verified: bool
    error: Optional[str]
    queued_position: Optional[int]


class ImageDetail(ImageSummary):
    segments: list[FrameView]
    received_sha256: Optional[str]
    content_base64: Optional[str]


class ImageSubmitResponse(BaseModel):
    image_id: int
    enqueue_order: int
    queued_position: int
    name: str
    original_bytes: int
    sha256: str
    submitted_ms: int
    segment_limit_at_submit: int
    clock_ms: int


class SyncSubmitResponse(BaseModel):
    sync_id: int
    enqueue_order: int
    queued_position: int
    wire_bytes: int
    submitted_ms: int
    clock_ms: int
    mode: Literal["oneway", "roundtrip"] = "oneway"
    roundtrip_id: Optional[int] = None
    rt_id: Optional[int] = None
    prepare_ms: int = 0
    reply_wire_bytes: Optional[int] = None
    roundtrip_status: Optional[str] = None


class LimitChangeResponse(BaseModel):
    applied: bool
    reason: Optional[str]
    message: str
    requested_limit: int
    previous_limit: int
    current_limit: int
    minimum_limit: Optional[int] = None
    maximum_limit: Optional[int] = None
    segment_data_capacity: Optional[int] = None
    effective_from: Optional[str] = None
    in_flight_frame: Optional[FrameView]


class AdvanceResponse(BaseModel):
    requested_ms: int
    clock_before_ms: int
    clock_after_ms: int
    advanced_ms: int
    idle_ms: int
    frames_completed: list[FrameView]
    images_delivered: list[ImageSummary]
    roundtrips_completed: list[RoundtripView] = []
    state: StateView


class ReceivedResponse(BaseModel):
    clock_ms: int
    total_bytes_received: int
    bytes_per_ms: int
    frame_count: int
    frames: list[FrameView]


class DemoStep(BaseModel):
    step: int
    action: str
    clock_ms: int
    detail: dict[str, Any]


class DemoResult(BaseModel):
    ok: bool
    message: str
    steps: list[DemoStep]
    image: Optional[ImageDetail]
    sync_frames: list[FrameView]
    received_summary: dict[str, Any]
    state: StateView


class RoundtripDemoRun(BaseModel):
    roundtrip: RoundtripView
    checks: dict[str, Any]


class RoundtripDemoProbe(BaseModel):
    name: str
    prepare_ms: int
    ok: bool
    checks: dict[str, Any]
    roundtrip: RoundtripView


class RoundtripDemoResult(BaseModel):
    ok: bool
    message: str
    primary: RoundtripDemoRun
    probes: list[RoundtripDemoProbe]
    invariance: dict[str, Any]
    state: StateView
