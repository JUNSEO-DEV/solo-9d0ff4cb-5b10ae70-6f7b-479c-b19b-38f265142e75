"""FastAPI surface for the patrol-camera low-speed link integration API."""

from __future__ import annotations

import base64
import binascii
from typing import Annotated, Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse

from .models import (
    AdvanceRequest,
    AdvanceResponse,
    DemoResult,
    DemoRunRequest,
    DemoStep,
    ImageDetail,
    ImageSubmitRequest,
    ImageSubmitResponse,
    ImageSummary,
    LimitChangeResponse,
    ReceivedResponse,
    RoundtripDemoRequest,
    RoundtripDemoResult,
    RoundtripDemoProbe,
    RoundtripDemoRun,
    RoundtripListResponse,
    RoundtripView,
    SegmentLimitRequest,
    StateView,
    SyncSubmitRequest,
    SyncSubmitResponse,
)
from .simulation import (
    MAX_IMAGE_BYTES,
    MAX_SEGMENT_LIMIT,
    MAX_SYNC_BYTES,
    MIN_SEGMENT_LIMIT,
    SEGMENT_HEADER_BYTES,
    LinkEngine,
    RoundtripInProgressError,
)

DEFAULT_RT_REPLY = b"TC-RT-ACK"


def _demo_roundtrip_request_bytes() -> bytes:
    return b"TC-RT-REQ patrol-cam clock=0ms"


def _demo_roundtrip_reply_bytes() -> bytes:
    return b"TC-RT-ACK patrol-cam"


def _demo_roundtrip_image() -> bytes:
    lines = []
    for i in range(1, 9):
        lines.append(
            f"PATROL-CAM-RT frame=0001 line={i:03d} "
            f"payload={'ABCDEFGHIJ' * (i % 3 + 1)}"
        )
    return ("\n".join(lines) + "\n").encode("utf-8")

DESCRIPTION = """
巡检相机低速链路联调 API。

**链路模型**

- 链路带宽固定：每模拟毫秒传输 1 字节。
- 对时帧（time-sync）与图像分段共用这条链路。
- 图像每段前有 2 字节段头（bit15 = 末段标志，bit14..0 = 段序号），
  段头计入占线上限 `wire_bytes = 2 + 数据字节`。
- 分段上限 `segment_limit` 计的是整段占线字节，即段头 + 数据，
  因此可用数据容量为 `segment_limit - 2`。
- 上限小于 3（装不下 2 字节段头和 1 字节数据）时，改动被退回。

**调度规则**

1. 正在发送的段不会被截断，按原长度照常发完。
2. 每个帧边界先送排队的对时帧（同类 FIFO），再续发图像。
3. 新上限在下一次切分新段时生效；剩余图像字节按新上限续切。
4. 接收机按实际收到的段头解析段序号与末段标志，拼齐且校验 SHA-256
   一致后才交付整幅图像。
5. 所有时刻都是模拟时钟毫秒，`advance` 一次可推进任意毫秒；
   同一操作序列无论把推进切成多大步长，收帧时刻完全一致。

**往返对时（/sync 的可选应答）**

- `POST /sync` 增加可选 `reply_content_base64`（应答内容）与
  `prepare_ms`（接收机准备时长，可为 0）。提供应答内容即为往返请求：
  请求走上行对时队列；接收机**收齐整个请求**后开始准备，准备结束时
  应答立即沿同一线路反向（`direction=down`）发回，所有帧一旦上线即发完。
- 已有往返未完成时，新的往返请求返回 **409**；普通单向对时帧不带应答
  字段，仍可随时入队。
- 等待应答的准备空档里，单向对时帧按队列顺序优先发送；队首放不进空档
  就留到应答之后。其余时间照常发图：正常图段放不下时可留空
  （`gap_idle_ms`），也可在段开始时临时切短（帧上
  `shortened_for_gap=true`）。空档长度恰好等于 `prepare_ms`，
  调度按应答截止时刻做尺寸检查，因此应答永远准点上线。
- `GET /roundtrips` 可查每次往返的两向帧上线/首末字节到达时刻、
  `rtt_ms`（请求上线 → 应答收齐）、空档图段长度与空等时间。
- `POST /demo/roundtrip` 一键复现“空档不足仍准点应答”并自带步长
  不变性核对。用 `/demo/run` 可复现原有“中途插单向对时帧 + 改上限”场景。
"""

app = FastAPI(
    title="Patrol Camera Low-Speed Link Integration API",
    description=DESCRIPTION,
    version="1.1.0",
    openapi_tags=[
        {"name": "link", "description": "链路状态与时钟推进"},
        {"name": "images", "description": "图像入队、交付查询"},
        {"name": "sync", "description": "单向对时帧与往返对时"},
        {"name": "config", "description": "图像分段上限"},
        {"name": "receive", "description": "接收机实际收到的字节与时刻"},
        {"name": "roundtrip", "description": "往返对时会话与空档调度"},
        {"name": "demo", "description": "一键端到端联调演示"},
    ],
)

engine = LinkEngine()


@app.exception_handler(RoundtripInProgressError)
async def roundtrip_busy_handler(
    _request: Request, exc: RoundtripInProgressError
) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={
            "detail": (
                "已有往返对时未完成，拒绝新的往返请求；"
                "不带应答内容的单向对时帧仍可入队。"
            ),
            "reason": "roundtrip_in_progress",
            "active_roundtrip": exc.active_roundtrip,
        },
    )


def _decode_base64(value: str, field_name: str) -> bytes:
    try:
        data = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(
            status_code=422,
            detail=f"{field_name} 不是合法的 base64 编码。",
        ) from None
    return data


def _state() -> StateView:
    return StateView(**engine.get_state())


def _image_detail(image_id: int) -> ImageDetail:
    detail = engine.get_image(image_id)
    if detail is None:
        raise HTTPException(status_code=404, detail="图像不存在。")
    return ImageDetail(**detail)


def _sync_frame_views() -> list[dict[str, Any]]:
    received = engine.get_received(kind="sync")
    return received["frames"]


@app.get("/", include_in_schema=False, response_class=HTMLResponse)
def index() -> str:
    return (
        "<html><head><meta charset='utf-8'><title>低速链路联调 API</title></head>"
        "<body style='font-family:system-ui;margin:3rem;line-height:1.7'>"
        "<h1>巡检相机低速链路联调 API</h1>"
        "<p>交互式调试与请求模型见 <a href='/docs'>/docs</a>。</p>"
        "<p>一键复现联调场景：在 /docs 中执行 <code>POST /demo/run</code>。</p>"
        "</body></html>"
    )


@app.get("/health", tags=["link"], summary="存活检查")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/state", response_model=StateView, tags=["link"], summary="当前链路状态")
def get_state() -> StateView:
    return _state()


@app.get(
    "/received",
    response_model=ReceivedResponse,
    tags=["receive"],
    summary="实收字节与到达时刻（含两向帧）",
)
def get_received(
    kind: Annotated[
        Optional[str],
        Query(description="按帧类型过滤：image 或 sync；缺省为两类全部。"),
    ] = None,
    include_sending: Annotated[
        bool,
        Query(description="是否包含正在发送、尚未收完的帧。"),
    ] = True,
    direction: Annotated[
        Optional[str],
        Query(
            description=(
                "按线路方向过滤：up=相机→接收机（图像段/单向对时/往返请求），"
                "down=接收机→相机（往返应答）；缺省为两向全部。"
            )
        ),
    ] = None,
) -> ReceivedResponse:
    if kind is not None and kind not in ("image", "sync"):
        raise HTTPException(status_code=422, detail="kind 只能是 image 或 sync。")
    if direction is not None and direction not in ("up", "down"):
        raise HTTPException(status_code=422, detail="direction 只能是 up 或 down。")
    result = engine.get_received(
        kind=kind, include_sending=include_sending, direction=direction
    )
    return ReceivedResponse(**result)


@app.get(
    "/frames/{frame_id}",
    tags=["receive"],
    summary="单个帧的实收明细",
)
def get_frame(frame_id: int) -> dict[str, Any]:
    frame = engine.get_frame(frame_id)
    if frame is None:
        raise HTTPException(status_code=404, detail="帧不存在。")
    return frame


@app.post(
    "/images",
    response_model=ImageSubmitResponse,
    status_code=201,
    tags=["images"],
    summary="提交一幅原图（入队）",
)
def submit_image(request: ImageSubmitRequest) -> ImageSubmitResponse:
    content = _decode_base64(request.content_base64, "content_base64")
    if not content:
        raise HTTPException(status_code=422, detail="图像内容不能为空。")
    if len(content) > MAX_IMAGE_BYTES:
        raise HTTPException(
            status_code=422,
            detail=f"图像最大 {MAX_IMAGE_BYTES} 字节。",
        )
    result = engine.submit_image(name=request.name, content=content)
    return ImageSubmitResponse(**result)


@app.get(
    "/images",
    response_model=list[ImageSummary],
    tags=["images"],
    summary="列出所有图像的传输与交付状态",
)
def list_images() -> list[ImageSummary]:
    return [ImageSummary(**item) for item in engine.get_images()]


@app.get(
    "/images/{image_id}",
    response_model=ImageDetail,
    tags=["images"],
    summary="单幅图像的段明细与交付内容",
)
def get_image(image_id: int) -> ImageDetail:
    return _image_detail(image_id)


def _submit_sync_impl(request: SyncSubmitRequest) -> SyncSubmitResponse:
    content = _decode_base64(request.content_base64, "content_base64")
    if not content:
        raise HTTPException(status_code=422, detail="对时帧内容不能为空。")
    if len(content) > MAX_SYNC_BYTES:
        raise HTTPException(
            status_code=422,
            detail=f"对时请求帧最大 {MAX_SYNC_BYTES} 字节。",
        )

    reply_content: Optional[bytes] = None
    if request.reply_content_base64 is not None:
        reply_content = _decode_base64(
            request.reply_content_base64, "reply_content_base64"
        )
        if not reply_content:
            raise HTTPException(status_code=422, detail="应答内容不能为空。")
        if len(reply_content) > MAX_SYNC_BYTES:
            raise HTTPException(
                status_code=422,
                detail=f"应答内容最大 {MAX_SYNC_BYTES} 字节。",
            )
    elif request.roundtrip is True:
        # Explicit roundtrip flag without reply payload: use a fixed ACK so
        # the /docs form can try a round trip with minimal input.
        reply_content = DEFAULT_RT_REPLY

    result = engine.submit_sync(
        content=content,
        note=request.note,
        reply_content=reply_content,
        prepare_ms=request.prepare_ms,
    )
    return SyncSubmitResponse(**result)


@app.post(
    "/sync",
    response_model=SyncSubmitResponse,
    status_code=201,
    tags=["sync"],
    summary="插入对时帧；带应答内容时发起往返对时",
)
def submit_sync(request: SyncSubmitRequest) -> SyncSubmitResponse:
    return _submit_sync_impl(request)


@app.post(
    "/roundtrips",
    response_model=SyncSubmitResponse,
    status_code=201,
    tags=["roundtrip"],
    summary="发起往返对时（/sync 的往返别名，请求体相同）",
)
def create_roundtrip(request: SyncSubmitRequest) -> SyncSubmitResponse:
    return _submit_sync_impl(request)


@app.post(
    "/sync/roundtrip",
    response_model=SyncSubmitResponse,
    status_code=201,
    tags=["roundtrip"],
    summary="发起往返对时（/sync 的兼容别名，请求体相同）",
)
def submit_sync_roundtrip(request: SyncSubmitRequest) -> SyncSubmitResponse:
    return _submit_sync_impl(request)


@app.get(
    "/roundtrips",
    response_model=RoundtripListResponse,
    tags=["roundtrip"],
    summary="列出全部往返对时会话及两向时刻/空档指标",
)
def list_roundtrips() -> RoundtripListResponse:
    return RoundtripListResponse(
        clock_ms=engine.get_state()["clock_ms"],
        roundtrips=[RoundtripView(**rt) for rt in engine.get_roundtrips()],
    )


@app.get(
    "/roundtrips/{rt_id}",
    response_model=RoundtripView,
    tags=["roundtrip"],
    summary="单个往返会话明细（RTT、两向帧时刻、空档图段与空等）",
)
def get_roundtrip(rt_id: int) -> RoundtripView:
    rt = engine.get_roundtrip(rt_id)
    if rt is None:
        raise HTTPException(status_code=404, detail="往返对时会话不存在。")
    return RoundtripView(**rt)


@app.post(
    "/segment-limit",
    response_model=LimitChangeResponse,
    tags=["config"],
    summary="修改图像分段上限（装不下段头+1 字节时退回）",
)
@app.patch(
    "/segment-limit",
    response_model=LimitChangeResponse,
    include_in_schema=False,
)
def change_segment_limit(request: SegmentLimitRequest) -> LimitChangeResponse:
    return LimitChangeResponse(**engine.change_segment_limit(request.limit))


@app.post(
    "/advance",
    response_model=AdvanceResponse,
    tags=["link"],
    summary="推进模拟时钟（每毫秒 1 字节）",
)
def advance(request: AdvanceRequest) -> AdvanceResponse:
    return AdvanceResponse(**engine.advance(request.ms))


@app.post(
    "/reset",
    response_model=StateView,
    tags=["link"],
    summary="重置链路与接收机",
)
def reset() -> StateView:
    engine.reset()
    return _state()


# ------------------------------------------------------------------- demo
def _demo_image_bytes() -> bytes:
    lines = []
    for i in range(1, 9):
        lines.append(
            f"PATROL-CAM frame=0001 line={i:03d} "
            f"payload={'ABCDEFGHIJ' * (i % 3 + 1)}"
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


@app.post(
    "/demo/run",
    response_model=DemoResult,
    tags=["demo"],
    summary="一键演示：中途插入对时帧 + 改分段上限，接收机仍收齐原图",
)
def run_demo(request: DemoRunRequest) -> DemoResult:
    engine.reset()
    content = (
        _decode_base64(request.image_base64, "image_base64")
        if request.image_base64
        else _demo_image_bytes()
    )
    if not content:
        raise HTTPException(status_code=422, detail="图像内容不能为空。")
    if len(content) > MAX_IMAGE_BYTES:
        raise HTTPException(status_code=422, detail=f"图像最大 {MAX_IMAGE_BYTES} 字节。")
    if not (MIN_SEGMENT_LIMIT <= request.initial_limit <= MAX_SEGMENT_LIMIT):
        raise HTTPException(
            status_code=422,
            detail=f"initial_limit 需在 {MIN_SEGMENT_LIMIT}..{MAX_SEGMENT_LIMIT}。",
        )
    if not (MIN_SEGMENT_LIMIT <= request.changed_limit <= MAX_SEGMENT_LIMIT):
        raise HTTPException(
            status_code=422,
            detail=f"changed_limit 需在 {MIN_SEGMENT_LIMIT}..{MAX_SEGMENT_LIMIT}。",
        )

    steps: list[DemoStep] = []
    submitted = engine.submit_image(name=request.image_name, content=content)
    steps.append(
        DemoStep(
            step=1,
            action="submit_image",
            clock_ms=engine.clock_ms,
            detail=submitted,
        )
    )

    limit_result = engine.change_segment_limit(request.initial_limit)
    if not limit_result["applied"]:
        raise HTTPException(status_code=422, detail=limit_result["message"])
    steps.append(
        DemoStep(
            step=2,
            action="set_initial_segment_limit",
            clock_ms=engine.clock_ms,
            detail=limit_result,
        )
    )

    if request.advance_before_change_ms:
        advanced = engine.advance(request.advance_before_change_ms)
        steps.append(
            DemoStep(
                step=3,
                action="advance_into_mid_transmission",
                clock_ms=engine.clock_ms,
                detail={
                    "advanced_ms": advanced["advanced_ms"],
                    "frames_completed": advanced["frames_completed"],
                    "in_flight_frame": advanced["state"]["in_flight_frame"],
                    "segment_limit": advanced["state"]["segment_limit"],
                },
            )
        )

    sync_note = "mid-image time sync"
    sync_payload = (
        f"TCX-SYNC {request.image_name} clock={engine.clock_ms}ms".encode("utf-8")
    )
    sync_result = engine.submit_sync(content=sync_payload, note=sync_note)
    steps.append(
        DemoStep(
            step=4,
            action="insert_sync_frame",
            clock_ms=engine.clock_ms,
            detail=sync_result,
        )
    )

    limit_after = engine.change_segment_limit(request.changed_limit)
    steps.append(
        DemoStep(
            step=5,
            action="change_segment_limit",
            clock_ms=engine.clock_ms,
            detail=limit_after,
        )
    )

    rejected = engine.change_segment_limit(SEGMENT_HEADER_BYTES)
    steps.append(
        DemoStep(
            step=6,
            action="try_invalid_limit_and_expect_rollback",
            clock_ms=engine.clock_ms,
            detail=rejected,
        )
    )

    predicted_ms = engine.estimate_ms_to_deliver(submitted["image_id"])
    clock_at_prediction = engine.clock_ms
    if predicted_ms > request.max_total_ms:
        raise HTTPException(
            status_code=422,
            detail=f"预计还需 {predicted_ms} ms 才能交付，超过 max_total_ms。",
        )
    advanced = engine.advance(predicted_ms)
    steps.append(
        DemoStep(
            step=7,
            action="advance_until_delivery",
            clock_ms=engine.clock_ms,
            detail={
                "predicted_ms_to_deliver": predicted_ms,
                "advanced_ms": advanced["advanced_ms"],
                "idle_ms": advanced["idle_ms"],
                "delivered_images": [
                    d["image_id"] for d in advanced["images_delivered"]
                ],
            },
        )
    )

    detail = engine.get_image(submitted["image_id"])
    assert detail is not None
    sync_frames = _sync_frame_views()
    received_frames = engine.get_received()["frames"]
    image_frames = [f for f in received_frames if f["kind"] == "image"]
    expected_wire = sum(f["wire_bytes"] for f in received_frames)

    checks = {
        "image_delivered": detail["status"] == "delivered",
        "image_verified_sha256": detail["verified"],
        "original_bytes": detail["original_bytes"],
        "assembled_data_bytes": detail["data_bytes_assembled"],
        "delivered_ms": detail["delivered_ms"],
        "predicted_additional_ms": predicted_ms,
        "predicted_delivery_ms": clock_at_prediction + predicted_ms,
        "delivery_matched_prediction": (
            detail["delivered_ms"] == clock_at_prediction + predicted_ms
        ),
        "sync_frames_sent_during_image_transfer": len(sync_frames),
        "sync_frame_completed_ms": [f["completed_ms"] for f in sync_frames],
        "segment_limit_after_change": engine.segment_limit,
        "segment_limits_seen_by_segments": sorted(
            {
                f["header_bytes"] + f["content_bytes"] for f in image_frames
            }
        ),
        "frames_received": len(received_frames),
        "wire_bytes_received": sum(f["wire_bytes"] for f in received_frames),
        "wire_bytes_expected": expected_wire,
        "invalid_limit_rejected": not rejected["applied"],
        "segment_header_bytes": SEGMENT_HEADER_BYTES,
        "image_data_capacity_after_change": engine.segment_limit - SEGMENT_HEADER_BYTES,
    }

    ok = bool(
        checks["image_delivered"]
        and checks["image_verified_sha256"]
        and checks["assembled_data_bytes"] == checks["original_bytes"]
        and checks["invalid_limit_rejected"]
        and checks["wire_bytes_received"] == checks["wire_bytes_expected"]
        and checks["delivery_matched_prediction"]
        and len(sync_frames) == 1
        and all(f["completed_ms"] is not None for f in sync_frames)
    )
    message = (
        "对时帧已在原图传输中途插入并送达；分段上限改动生效，"
        "装不下段头的改动被退回；接收机按段头拼齐原图并校验通过。"
        if ok
        else "演示未通过，请检查步骤明细。"
    )

    return DemoResult(
        ok=ok,
        message=message,
        steps=steps,
        image=ImageDetail(**detail),
        sync_frames=sync_frames,
        received_summary=checks,
        state=_state(),
    )


# ------------------------------------------------------------- roundtrip demo
def _canonical_timeline(eng: LinkEngine) -> list[tuple[Any, ...]]:
    """Chunk-independent fingerprint of every frame's scheduling facts."""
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
        )
        for f in eng.frames
    ]


def _run_rt_script(
    eng: LinkEngine,
    *,
    image: bytes,
    limit: int,
    advance_before_ms: int,
    request_payload: bytes,
    reply_payload: bytes,
    prepare_ms: int,
    drain_ms: int,
    chunk_ms: Optional[int] = None,
) -> tuple[dict[str, Any], list[tuple[Any, ...]], dict[str, Any]]:
    """Run the fixed round-trip scenario on ``eng``.

    With ``chunk_ms`` set, every ``advance(n)`` is split into chunk-sized
    steps so callers can prove slice-invariance of the event timeline.
    """
    eng.reset()
    eng.change_segment_limit(limit)
    image_sub = eng.submit_image(name="patrol-roundtrip", content=image)

    def advance(n: int) -> None:
        if chunk_ms and chunk_ms > 0:
            done = 0
            while done < n:
                step = min(chunk_ms, n - done)
                eng.advance(step)
                done += step
        else:
            eng.advance(n)

    if advance_before_ms:
        advance(advance_before_ms)

    sub = eng.submit_sync(
        content=request_payload,
        note="roundtrip request",
        reply_content=reply_payload,
        prepare_ms=prepare_ms,
    )
    advance(drain_ms)

    rt = eng.get_roundtrip(sub["roundtrip_id"])
    assert rt is not None
    image_detail = eng.get_image(image_sub["image_id"])
    return rt, _canonical_timeline(eng), {"image": image_detail}


def _rt_checks(
    rt: dict[str, Any],
    *,
    request_payload: bytes,
    reply_payload: bytes,
    prepare_ms: int,
    image_detail: Optional[dict[str, Any]],
    expect_gap: Optional[str] = None,
) -> dict[str, Any]:
    req = rt.get("request") or {}
    rep = rt.get("reply") or {}
    w_req = len(request_payload)
    w_rep = len(reply_payload)
    reply_deadline = (
        rt["request_last_byte_arrival_ms"] + prepare_ms
        if rt["request_last_byte_arrival_ms"] is not None
        else None
    )
    punctual = rt["reply_started_ms"] == reply_deadline
    rtt_expected = w_req + prepare_ms + w_rep
    rtt_ok = rt["rtt_ms"] == rtt_expected
    gap_frames = rt["gap_frames"]
    gap_finish_before_reply = all(
        f["completed_ms"] is not None
        and rt["reply_started_ms"] is not None
        and f["completed_ms"] <= rt["reply_started_ms"]
        for f in gap_frames
    )
    request_payload_ok = (
        req.get("payload_base64") == base64.b64encode(request_payload).decode()
    )
    reply_payload_ok = (
        rep.get("payload_base64") == base64.b64encode(reply_payload).decode()
    )
    directions_ok = (
        req.get("direction") == "up"
        and req.get("frame_role") == "rt_request"
        and rep.get("direction") == "down"
        and rep.get("frame_role") == "rt_reply"
    )
    image_ok = bool(
        image_detail is not None
        and image_detail["status"] == "delivered"
        and image_detail["verified"] is True
        and image_detail["data_bytes_assembled"] == image_detail["original_bytes"]
        and image_detail["received_sha256"] == image_detail["original_sha256"]
    )
    shortened = [f for f in rt["gap_image_segments"] if f["shortened_for_gap"]]
    checks: dict[str, Any] = {
        "session_done": rt["status"] == "done",
        "reply_punctual": punctual,
        "reply_started_ms": rt["reply_started_ms"],
        "reply_deadline_ms": reply_deadline,
        "rtt_ms": rt["rtt_ms"],
        "rtt_expected_ms": rtt_expected,
        "rtt_matches_breakdown": rtt_ok,
        "request_direction_role_ok": directions_ok,
        "request_payload_intact": request_payload_ok,
        "reply_payload_intact": reply_payload_ok,
        "gap_frames_finish_before_reply": gap_finish_before_reply,
        "gap_frame_count": len(gap_frames),
        "gap_image_segment_lengths": [
            f["wire_bytes"] for f in rt["gap_image_segments"]
        ],
        "gap_shortened_segment_lengths": [f["wire_bytes"] for f in shortened],
        "gap_idle_ms": rt["gap_idle_ms"],
        "image_delivered_verified": image_ok,
    }
    if expect_gap == "shorten":
        checks["expected_shortened_segment"] = bool(
            shortened and shortened[0]["wire_bytes"] == prepare_ms
        )
        checks["expected_zero_gap_idle"] = rt["gap_idle_ms"] == 0
        scenario_ok = bool(
            checks["expected_shortened_segment"] and checks["expected_zero_gap_idle"]
        )
    elif expect_gap == "idle":
        checks["expected_gap_idle_full_window"] = rt["gap_idle_ms"] == prepare_ms
        checks["expected_no_gap_frames"] = len(gap_frames) == 0
        scenario_ok = bool(
            checks["expected_gap_idle_full_window"] and checks["expected_no_gap_frames"]
        )
    elif expect_gap == "zero":
        checks["expected_zero_prepare_no_gap"] = (
            prepare_ms == 0 and rt["gap_idle_ms"] == 0 and len(gap_frames) == 0
        )
        scenario_ok = bool(checks["expected_zero_prepare_no_gap"])
    else:
        scenario_ok = True
    checks["scenario_expectations_met"] = scenario_ok
    checks["all_passed"] = bool(
        checks["session_done"]
        and punctual
        and rtt_ok
        and directions_ok
        and request_payload_ok
        and reply_payload_ok
        and gap_finish_before_reply
        and image_ok
        and scenario_ok
    )
    return checks


@app.post(
    "/demo/roundtrip",
    response_model=RoundtripDemoResult,
    tags=["demo"],
    summary="一键演示：发图中往返对时，空档不足仍准点应答（含步长不变性核对）",
)
def run_roundtrip_demo(request: RoundtripDemoRequest) -> RoundtripDemoResult:
    if request.image_base64:
        image = _decode_base64(request.image_base64, "image_base64")
    else:
        image = _demo_roundtrip_image()
    if not image:
        raise HTTPException(status_code=422, detail="图像内容不能为空。")
    if len(image) > MAX_IMAGE_BYTES:
        raise HTTPException(status_code=422, detail=f"图像最大 {MAX_IMAGE_BYTES} 字节。")

    request_payload = (
        _decode_base64(request.request_content_base64, "request_content_base64")
        if request.request_content_base64 is not None
        else _demo_roundtrip_request_bytes()
    )
    reply_payload = (
        _decode_base64(request.reply_content_base64, "reply_content_base64")
        if request.reply_content_base64 is not None
        else _demo_roundtrip_reply_bytes()
    )
    if not request_payload or len(request_payload) > MAX_SYNC_BYTES:
        raise HTTPException(status_code=422, detail="往返请求内容需为 1..256 字节。")
    if not reply_payload or len(reply_payload) > MAX_SYNC_BYTES:
        raise HTTPException(status_code=422, detail="应答内容需为 1..256 字节。")

    # Primary scenario on the process-wide engine (the same instance /state
    # and /roundtrips afterwards), using coarse advance calls.
    primary_rt, primary_timeline, primary_extra = _run_rt_script(
        engine,
        image=image,
        limit=request.segment_limit,
        advance_before_ms=request.advance_before_request_ms,
        request_payload=request_payload,
        reply_payload=reply_payload,
        prepare_ms=request.prepare_ms,
        drain_ms=request.drain_ms,
    )
    primary_checks = _rt_checks(
        primary_rt,
        request_payload=request_payload,
        reply_payload=reply_payload,
        prepare_ms=request.prepare_ms,
        image_detail=primary_extra["image"],
    )
    primary_run = RoundtripDemoRun(
        roundtrip=RoundtripView(**primary_rt), checks=primary_checks
    )

    # Built-in probes on throwaway engines: the three decisive gap cases.
    probe_specs: list[tuple[str, int, Optional[str]]] = [
        ("gap_too_small_for_normal_segment_shortens", 5, "shorten"),
        ("gap_smaller_than_minimum_segment_idles", 1, "idle"),
        ("zero_prepare_replies_immediately", 0, "zero"),
    ]
    probes: list[RoundtripDemoProbe] = []
    for name, prepare_ms, expect in probe_specs:
        probe_engine = LinkEngine()
        rt, _timeline, extra = _run_rt_script(
            probe_engine,
            image=image,
            limit=request.segment_limit,
            advance_before_ms=request.advance_before_request_ms,
            request_payload=request_payload,
            reply_payload=reply_payload,
            prepare_ms=prepare_ms,
            drain_ms=request.drain_ms,
        )
        checks = _rt_checks(
            rt,
            request_payload=request_payload,
            reply_payload=reply_payload,
            prepare_ms=prepare_ms,
            image_detail=extra["image"],
            expect_gap=expect,
        )
        probes.append(
            RoundtripDemoProbe(
                name=name,
                prepare_ms=prepare_ms,
                ok=bool(checks["all_passed"]),
                checks=checks,
                roundtrip=RoundtripView(**rt),
            )
        )

    # Slice-invariance: replay the exact primary script with 1 ms and 7 ms
    # advance steps and compare the full frame timeline fingerprint.
    invariance: dict[str, Any] = {
        "chunk_steps_ms": [1, 7],
        "compared_frames": len(primary_timeline),
        "mismatched_chunk_steps_ms": [],
        "identical": True,
    }
    for chunk in (1, 7):
        chunk_engine = LinkEngine()
        _rt, timeline_chunk, _extra = _run_rt_script(
            chunk_engine,
            image=image,
            limit=request.segment_limit,
            advance_before_ms=request.advance_before_request_ms,
            request_payload=request_payload,
            reply_payload=reply_payload,
            prepare_ms=request.prepare_ms,
            drain_ms=request.drain_ms,
            chunk_ms=chunk,
        )
        if timeline_chunk != primary_timeline:
            invariance["identical"] = False
            invariance["mismatched_chunk_steps_ms"].append(chunk)

    ok = bool(
        primary_checks["all_passed"]
        and all(probe.ok for probe in probes)
        and invariance["identical"]
    )
    message = (
        "往返对时在发图过程中完成：请求/应答两向时刻与 RTT 账目一致；"
        "空档不足时图段临时切短或留空，应答均在准备结束的同一时刻准点上线；"
        "1ms/7ms 碎步推进与大步推进的收帧时刻完全一致。"
        if ok
        else "往返演示未全部通过，请查看 primary/probes/invariance 明细。"
    )
    return RoundtripDemoResult(
        ok=ok,
        message=message,
        primary=primary_run,
        probes=probes,
        invariance=invariance,
        state=_state(),
    )
