# 巡检相机低速链路联调 API

巡检相机图像经低速链路回传时的联调服务：可在一幅图像传输到一半时插入对时帧、修改图像分段上限，接收机仍能按段头拼齐并交付原图；**v1.1 起还支持在发图过程中发起带应答的往返对时**——可选应答内容与准备时长（可为 0），接收机收齐请求后准点沿同一线路反向应答，空档不足时图段自动临时切短或留空，并给出两向帧时刻、RTT 与空档指标。所有时刻与字节都是**确定性模拟**，便于联调复现。

交互式文档：`http://localhost:8000/docs`（POST `/sync` 表单已带 `reply_content_base64`、`prepare_ms` 字段；也可直接执行 `POST /demo/roundtrip` 一键复现）。

## 启动

```bash
docker compose up --build -d
# 打开 http://localhost:8000/docs，执行 POST /demo/run 复现单向对时+改上限场景
# 或执行 POST /demo/roundtrip 复现“发图中往返对时、空档不足仍准点应答”
docker compose down
```

本地（无 Docker）：

```bash
python3 -m pip install -r requirements.txt
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

测试与自测脚本：

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m pytest                                  # 51 项测试全部通过
python3 scripts/self_check.py http://127.0.0.1:8000  # 对运行中的实例做实盘自检（27 项）
```

## 链路模型

| 规则 | 实现 |
| --- | --- |
| 带宽 | 每模拟毫秒传 1 字节（`BYTES_PER_MS = 1`） |
| 方向 | 同一条共享线路上有两向帧：`direction=up`（相机→接收机：图像段、单向对时、往返请求）与 `direction=down`（接收机→相机：往返应答）；帧一旦上线即独占线路并发完，不互相截断 |
| 段头 | 每段 2 字节，大端：bit15 = 末段标志，bit14..0 = 零起段序号 |
| 占线上限 | `segment_limit` 计的是**整段**占线字节 = 2 字节段头 + 数据；数据容量 `limit - 2` |
| 下限退回 | `limit < 3`（装不下段头和 1 字节数据）时**不生效**，返回 `applied=false` + `reason`，原值保持不变；`limit > 4096` 同样退回 |
| 正在发的段 | 按开始时的长度照常发完，改上限不截断它 |
| 对时帧 | 无段头；在每个帧边界**优先**发送；同类 FIFO |
| 图像排队 | 图像按入队顺序逐幅发送，同一幅内段号连续；同类 FIFO |
| 改上限生效点 | 下一次**切新段**时；剩余图像字节按新上限续切 |
| 收端交付 | 按实收段头解析段号/末段标志，序号连续且拼齐后校验 SHA-256，一致才 `delivered` |
| 时钟 | 只在 `POST /advance` 推进；未推进时链路停在当前帧边界，入队/改上限/插入对时帧都不消耗时间 |
| 步长不变性 | 同一操作序列只改变 `advance` 的切分步长（1ms / 7ms / 大步），所有帧的上线与首末字节到达时刻、RTT、交付时刻逐帧一致（有参数化与 60 组随机脚本测试） |

## 往返对时与空档调度（v1.1 新增）

`POST /sync` 在原有 `content_base64` / `note` 之外增加两个**可选**字段：

- `reply_content_base64`：往返应答内容（base64，1..256 字节）。**提供它即把本次 /sync 作为往返请求**；也可用别名 `reply_base64` / `response_content_base64` / `answer_content_base64`，或显式 `"roundtrip": true`（此时用默认应答 `TC-RT-ACK`）。
- `prepare_ms`：接收机**收齐整个请求后**的准备时长（模拟毫秒，`0..10_000_000`，默认 0）；别名 `prepare_time_ms` / `preparation_ms` / `prepare_delay_ms`。

会话状态机：`queued`（请求在对时队列）→ `request_sending`（请求占上行线）→ `preparing`（请求末字节到达，准备计时，截止时刻 = 请求末字节时刻 + `prepare_ms`）→ `reply_sending`（应答在下行线）→ `done`（应答收齐）。

调度规则（与题面逐条对应）：

1. **并发限制**：任一往返会话未完成时，新的往返请求返回 `409 Conflict`，body 含 `reason="roundtrip_in_progress"` 与当前会话明细；拒绝不分配 id、不入队、不动时钟。不带应答字段的普通单向对时帧始终接受并入队。
2. **收齐才准备、结束即应答**：准备从请求最后一个字节到达的同一时钟刻开始；`prepare_ms=0` 时截止时刻就是收齐时刻。截止时刻一到，应答帧立即以 `direction=down` 上线，按 1 字节/ms 发完。
3. **空档 packing**：准备窗口长度恰好等于 `prepare_ms`，即空档 `[request_last_arrival, reply_start)`。每个帧边界按绝对截止时刻做尺寸检查：
   - 单向对时队列**队首**帧 `wire_bytes <= 剩余空档` 时，按 FIFO 优先发送（可连续放多个，直到队首放不下）；队首放不下则 FIFO 阻塞整个对时队列，这些帧**留到应答之后**按原顺序优先发送。
   - 其余时间发图：正常切段（按当前 `segment_limit`）的整段能放进空档就照发；正常段放不下时，若空档 ≥ 3ms，就在**段开始那一刻临时切短**（`shortened_for_gap=true`，段长 = 2 + min(正常数据量, 空档-2)），段号/偏移/末段标志照常推进，拼齐与 SHA-256 不受影响；空档 < 3ms（连 2 字节头 + 1 字节数据的最小段都放不下）则**留空**，累计 `gap_idle_ms`。
   - 因为每个进空档的帧都在开始前通过 `wire_bytes <= 剩余空档` 检查、且帧一旦上线必发完，时钟绝不会越过应答截止点——**应答永远准点上线**，与 `advance` 步长无关。
4. **RTT 定义**：`rtt_ms = 应答收齐时刻(reply.completed_ms) − 请求上线时刻(request.started_ms)`，恒等于 `请求线长 + prepare_ms + 应答线长`（`rtt_breakdown_ms` 给出三项）。

可查询的指标：

- `GET /received?direction=up|down&kind=image|sync`：两向每帧的 `started_ms`（上线）、`first_byte_arrival_ms`、`last_byte_arrival_ms` / `completed_ms`，以及 `direction`、`frame_role`（`image_segment` / `oneway_sync` / `rt_request` / `rt_reply`）、`rt_id`、`shortened_for_gap`、`gap_deadline_ms`。
- `GET /roundtrips` / `GET /roundtrips/{id}`：每次会话的完整两向帧视图、全部关键时间戳、`rtt_ms` 与分解、`gap_idle_ms`（空等时间）、`gap_image_segments`（空档中的图段，含 `wire_bytes`/`content_bytes`/`shortened_for_gap`/起止时刻）、`gap_sync_frames`（空档中插入的单向对时）。
- `GET /state` 的 `active_roundtrip` 与 `counts.roundtrips_submitted/completed`。
- `POST /demo/roundtrip`：一键跑主场景（默认 `prepare_ms=6`，触发切短）并在三个一次性引擎上复测 `prepare=5`（切短到 5B）、`prepare=1`（留空 1ms）、`prepare=0`（立即应答），再用 1ms/7ms 碎步重放主脚本比对整帧时间线指纹，返回 `ok`、逐项 `checks` 与 `invariance`。

## 端点

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/images` | 送入一幅原图（base64 内容，1..32768 字节），入队 |
| POST | `/sync` | 插入对时帧（base64，1..256 字节）；带 `reply_content_base64`+`prepare_ms` 即发起往返对时，忙碌时往返返回 409 |
| POST | `/roundtrips`、`POST /sync/roundtrip` | `/sync` 往返模式的等价别名（请求体相同） |
| POST | `/segment-limit`（及 PATCH 同名） | 修改分段上限（含段头，最小 3）；不合法则退回 |
| POST | `/advance` | 推进模拟时钟 `ms` 毫秒；响应含本次完成的 `roundtrips_completed` |
| GET | `/state` | 时钟、上限、队列深度、在发帧、`active_roundtrip`、计数 |
| GET | `/received` | 每个帧的实收字节数、首/末字节到达时刻、完成时刻；`kind=image|sync`、`direction=up|down` 过滤 |
| GET | `/frames/{id}` | 单帧明细（含段头 hex、对时/应答内容、方向与空档标记） |
| GET | `/roundtrips`、`/roundtrips/{id}` | 往返会话：两向时刻、RTT、空档图段长度与空等时间 |
| GET | `/images`、`/images/{id}` | 图像状态；单幅含每段明细与已交付内容 |
| POST | `/reset` | 重置链路与接收机（含全部往返会话） |
| POST | `/demo/run` | 一键演示：中途插**单向**对时帧 + 改上限 + 非法上限退回 + 收齐原图（行为与旧版一致） |
| POST | `/demo/roundtrip` | 一键演示：发图中往返对时 + 空档不足切短/留空准点应答 + 三边界探针 + 步长不变性核对 |

统一约定：`wire_bytes = 2 + content_bytes`（对时帧/请求/应答 `wire_bytes = 内容长度`）；`first_byte_arrival_ms`/`last_byte_arrival_ms`/`completed_ms` 都是模拟毫秒；帧 `started_ms` 是它取得线路的时刻（首字节到达为 `started_ms + 1`，与既有约定一致）。

## 实现要点

- `app/simulation.py` — `LinkEngine` 单线路状态机：
  - `FrameRecord` 增加 `direction`/`frame_role`/`rt_id`/`gap_rt_id`/`shortened_for_gap`/`gap_deadline_ms`，旧帧默认 `up`/无角色，旧时间线不变。
  - `RoundTripSession` 保存会话状态与全部时间戳、`gap_idle_ms`、`gap_frame_ids`；`submit_sync(..., reply_content=..., prepare_ms=...)` 负责 409 互斥与建链。
  - `advance` 的帧边界决策拆为 `_boundary_dispatch` → 正常 `_start_next_frame`（对时优先 FIFO、图像惰性切段）或 `_gap_dispatch`（空档尺寸检查 + 同步优先 + 切短/留空 + 到期 `_dispatch_reply`）；字节推进仍按 `min(剩余字节, 剩余预算)` 批量记账，因此任意切分等价。
  - `_complete_frame` 在请求收齐时建立准备截止时刻、在应答收齐时结算 `rtt_ms` 并释放互斥；图像重组仍只按实际段头解析。
- `app/models.py` — `/sync` 新字段（含多别名 `AliasChoices` 与 `prepare_ms>0 必须有应答` 的校验）、`FrameView` 新字段、`RoundtripView`/`RoundtripListResponse`/`RoundtripDemoResult` 等，直接生成 `/docs` 表单与 schema。
- `app/main.py` — 路由、base64/长度校验、`RoundtripInProgressError → 409` 处理器、`/roundtrips` 查询、`/demo/roundtrip` 场景与一次性引擎上的不变性/边界探针。
- `tests/test_simulation.py`、`tests/test_api.py` — 原有 33 项，全部未改语义并继续通过。
- `tests/test_roundtrip.py` — 新增 18 项（含 6 个步长参数化与 60 组随机交错脚本不变性模糊测试、HTTP 契约/409/别名/演示端点）。
- `scripts/self_check.py` — 纯标准库实盘自检，从 10 项扩到 27 项，新增往返全链路与 HTTP 粗步 vs 1ms 步进时间线比对。

## 实测结果

**`pytest`（Python 3.11，按 requirements 安装 fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4 / pytest 9.2.0 / httpx 0.29.0）：`51 passed`**（原 33 + 新增 18）。新增覆盖：1B/ms 两向计时与 RTT 公式、prepare=0、空档 1ms 留空、空档 5ms 切短到 5B 准点应答、空档内放得下的单向对时优先、队首过大留到应答后、第二个往返 409 且单向仍入队、完成后允许新往返、非法应答长度、`advance` 步长 1/2/3/7/22/37 等价、60 组随机操作脚本（任意交错提交/改限/推进/往返）两引擎逐帧时间线相同且所有图像 SHA-256 交付。

**`scripts/self_check.py http://127.0.0.1:8000`（本机起 uvicorn，命令与 Dockerfile CMD 相同）：`27/27 checks passed`，退出码 0。** 往返段实测输出：

```
request #3 up  44..63 (19B)
prepare 63..68 (5ms)  gap image segment wire lengths=[5] idle=0ms
reply #5 down 68..87 (19B)  RTT(request online -> reply complete)=43ms = 19+5+19
duplicate round trip -> HTTP 409 reason=roundtrip_in_progress
coarse vs 1ms-stepped timeline identical: True (21 frames)
image delivered at 419ms, verified=True
  probe gap_too_small_for_normal_segment_shortens: ok=True prepare=5 gap_lens=[5] idle=0 punctual=True
  probe gap_smaller_than_minimum_segment_idles:   ok=True prepare=1 gap_lens=[] idle=1 punctual=True
  probe zero_prepare_replies_immediately:        ok=True prepare=0 gap_lens=[] idle=0 punctual=True
  invariance: {'chunk_steps_ms': [1, 7], 'compared_frames': 29, mismatched_chunk_steps_ms': [], 'identical': True}
```

同一次自检中原有单向场景输出与改动前一致（limit 22 下 #2 段 22..44；19B 单向对时 44..63；改 limit 40 后段长 40/34；图像 377ms 交付，338B 图像 + 39B 头/对时账目守恒），证明旧行为无回归。

**在 `/docs` 等价链路上手工试发往返请求**（`GET /docs` 200、`/openapi.json` 中 `SyncSubmitRequest` 含 `reply_content_base64`/`prepare_ms`/`roundtrip`，`FrameView` 含 6 个新字段）的实测转录：

- 场景 A（空档不足→切短）：300B 巡检图、`limit=22`、先 `advance 33`（#2 段在发 11/22）；POST `/sync` 带请求 `DOCS-RT-REQ`(11B)、应答 `DOCS-RT-ACK!`(12B)、`prepare_ms=5`；一次 `advance 2000` 后：请求上行 44..55；准备 55..60；空档图段 frame#4 `wire=5 data=3 shortened` 正好 55..60；应答下行 60..72；**RTT=28ms = 11+5+12**；300B 图像 355ms 交付且 SHA-256 校验通过。
- 场景 B（空档小于最小段→留空）：`prepare_ms=2`、请求/应答各 8B：请求末字节 52，应答上线 54（=52+2 截止点），`gap_idle_ms=2`、空档 0 帧，RTT=18 = 8+2+8，准点。
- 场景 C：`POST /demo/roundtrip` 默认参数 `ok=true`，主场景 `prepare=6` → 空档段长 `[6]`、RTT 56 = 30+6+20（内置默认载荷）；三个探针与不变性核对全部通过（见上）。

**Docker Compose 核对**：`docker-compose.yml` 与 `Dockerfile` 保持原样（服务 `link-api`、端口 8000、`DEFAULT_SEGMENT_LIMIT=22`、healthcheck、非 root 用户、`uvicorn app.main:app --host 0.0.0.0 --port 8000`）；YAML 可解析、关键指令齐全；依赖按 `requirements.txt` 钉版在 Python 3.11 虚拟环境安装成功，并用与镜像相同的 uvicorn 命令实跑了全部上述 HTTP 验证。

## 余项与未完成项

- **本沙箱无 Docker 守护进程/CLI**（`docker` 命令不存在），因此 `docker compose up --build` 未在本环境实际执行；已用同版本 Python 3.11 + 钉版依赖 + 相同启动命令完成等价实跑，并校验了 compose YAML/Dockerfile。需在具备 Docker 的机器上执行一次 `docker compose up --build -d` 复核（基线 README 已记录同一限制）。
- **未用真实浏览器点击 `/docs`**：改为抓取 `/docs` HTML（200，含 Swagger UI）与 `/openapi.json`（新字段/新路径齐全），并用与表单完全相同的 JSON 请求序列完成了往返试发与 27 项实盘自检；Swagger UI 的静态资源走 CDN，离线浏览器环境可能需要联网才能渲染界面。
- **线路抽象为单条共享串行线路**：两向帧在同一条时间线上不重叠（应答 slot 由空档 packing 保证准点），这是题面“同一线路反向”“空档放不进”语义的直接建模；未实现全双工下两向字节并发传输、串口/波特率、时钟漂移、误码与重传。
- **单进程内存态**：`LinkEngine` 是进程内单例（路由层 `app.main.engine`），`/reset`、`/demo/*` 会清空全部状态；多副本/多 worker 不共享，需外置状态与加锁（引擎内已有 `RLock`）。
- 范围约束未变：分段上限 3..4096、图像 ≤ 32768 字节、对时请求/应答 ≤ 256 字节、`prepare_ms ≤ 10_000_000`；越界由 Pydantic/路由返回 422。未做鉴权、限流与跨进程通知。
- 兼容性别名（`reply_base64` 等、`POST /roundtrips`、`POST /sync/roundtrip`、`roundtrip=true` 默认应答）是为 /docs 与不同调用习惯提供的便利面；核心契约仍是题面的 `/sync` 两个可选字段与 `GET /roundtrips` 指标。
