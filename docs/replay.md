# 录制与课后讲评回放接口

讲师把一次已经结束的真实 PTY 练习切成若干段，分别发给不同学员课后查看。
录制是与在线旁观（环形缓冲）**相互独立**的数据路径：在线窗口的环形淘汰不影响
落盘录制；磁盘跟不上或写入失败时，受影响的字节会被显式记为“缺段（gap）”，
绝不伪装成已保存数据，也不会阻塞练习本身或在线旁观。

## 1. 启用与配置

录制与回放按**服务目录**（`--home`）通过配置开启，配置项可用 CLI 参数、
JSON 配置或 `PTYSVC_*` 环境变量给出。控制进程可随时重启；守护进程（daemon）
重启不打断录制落盘，因为真正写盘的是每个会话守护进程内的独立工作线程，
状态写在会话目录的 `recording/` 下。

| 键 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `recording_enabled` | `PTYSVC_RECORDING_ENABLED` | `false` | 为新练习开启原始字节录制 |
| `recording_budget_bytes` | `PTYSVC_RECORDING_BUDGET` | `64 MiB` | 每场保留字节预算，超出后最旧字节淘汰并记为 `budget_eviction` 缺段 |
| `recording_queue_bytes` | `PTYSVC_RECORDING_QUEUE_BYTES` | `8 MiB` | 事件循环到写盘线程的有界交接队列（字节）。满了之后的字节记为 `recording_queue_full` 缺段，不会无限堆积 |
| `recording_fsync_interval` | `PTYSVC_RECORDING_FSYNC_INTERVAL` | `1.0` | 段文件 fsync 节流间隔（秒），`0` 表示每次写都 fsync |
| `recording_fail_after_bytes` | `PTYSVC_RECORDING_FAIL_AFTER` | `0` | 演练/测试开关：落盘达到该字节数后模拟存储故障，后续字节记为 `storage_io_error` 缺段 |
| `playback_enabled` | `PTYSVC_PLAYBACK_ENABLED` | `false` | 是否挂载回放 HTTP 面 |
| `instructor_user` | `PTYSVC_INSTRUCTOR_USER` | `instructor` | 讲师 HTTP Basic 用户名 |
| `instructor_password` | `PTYSVC_INSTRUCTOR_PASSWORD` | 未设置 | 讲师口令；启用回放但未设置口令时服务拒绝启动 |
| `playback_page_max` | `PTYSVC_PLAYBACK_PAGE_MAX` | `64 KiB` | 单页字节上限（服务端硬上限） |

```bash
python3 -m ptysvc.control --home /var/tmp/ptysvc-train --port 8700 \
    --recording-enabled --recording-budget $((64*1024*1024)) \
    --playback-enabled --instructor-password 'coach-secret'
```

未开启 `playback_enabled` 时，所有 `/recordings`、`/replay` 路由都不存在
（返回 404），原有 `POST /sessions` 与 WebSocket 协议完全不变。

## 2. 录制生命周期与可发布性

清单文件 `sessions/<id>/recording/recording.json` 是录制状态的唯一权威：

| `status` | 含义 | 能否签发链接 |
| --- | --- | --- |
| `recording` | 练习进行中或仍在收尾 | 否 |
| `complete` | 已确认读尽 PTY 尾部（拿到 `final_offset`），且清单用“已保存段 + 显式缺段”交代了整个 `[0, final_offset)` | 是 |
| `interrupted` | 守护进程在尾部确认之前消失，输出真实终点未知 | 否 |
| `failed` | 录制目录根本无法初始化 | 否 |

即使存储中途失败，只要最终整个输出范围都能被“数据 + 缺段”交代清楚，录制仍是
`complete`（可发布）：缺段在分页时显式呈现，而不是被跳过或当成数据。
若守护进程在确认之前被杀死，恢复出的录制被标为 `interrupted`，不会被当成
完整回放发布。实时记录或旧的 `state.json` 都不会让未真正落盘的范围算作已保存。

## 3. 讲师接口（HTTP Basic）

所有 `/recordings/...` 与 `DELETE /replay/{token}` 都需要讲师凭据；
错误或缺失凭据返回 `401`（带 `WWW-Authenticate: Basic`）。

### 3.1 查看录制状态

```bash
# 列出所有会话的录制状态
curl -s -u trainer:coach-secret http://127.0.0.1:8700/recordings

# 单场录制详情（含链接与屏蔽）
curl -s -u trainer:coach-secret http://127.0.0.1:8700/recordings/<sid>
```

返回中的 `recording` 字段含 `status`、`publishable`、`final_offset`、
`bytes_saved`、`bytes_dropped`、`gaps`（含 `why`：`budget_eviction` /
`recording_queue_full` / `storage_io_error` / `not_flushed_before_finalize`）、
`segments` 等。

### 3.2 签发只读链接

对**可发布**录制，在原始录制坐标内签一个非空字节区间的独立只读链接。

```bash
curl -s -u trainer:coach-secret -XPOST \
    http://127.0.0.1:8700/recordings/<sid>/links \
    -H 'Content-Type: application/json' \
    -d '{"start": 0, "end": 4096, "note": "第3讲-开场"}'
```

约束：`0 <= start < end <= final_offset`，否则 `400 bad_range`；
录制不可发布时 `409 not_publishable`。返回体含不可猜测的 `token` 与
`read_url`（形如 `/replay/<token>/pages`）。链接与区间都必须落在该场录制范围内。

### 3.3 永久屏蔽（redaction）

在原始录制坐标上追加一个永久屏蔽区间，**允许重叠**。变更落库后对该场的
**所有现有链接和未来链接**立即生效，且屏蔽优先于缺段。

```bash
curl -s -u trainer:coach-secret -XPOST \
    http://127.0.0.1:8700/recordings/<sid>/redactions \
    -H 'Content-Type: application/json' \
    -d '{"start": 1200, "end": 1400, "note": "敏感输出"}'
```

同样要求区间位于 `[0, final_offset)`。可 `GET
/recordings/<sid>/redactions` 查看全部屏蔽。

### 3.4 撤回链接

撤回**仅影响这一条链接**；其它链接不受影响。重复撤回幂等。

```bash
curl -s -u trainer:coach-secret -XDELETE http://127.0.0.1:8700/replay/<token>
```

撤回后该 token 读页返回 `410 link_revoked`。

## 4. 学员读页（仅凭链接 token，无需讲师凭据）

持有不可猜测的 token 即拥有对该区间的只读授权；读取始终被限制在链接区间内，
并使用练习的**原始绝对偏移**逐页推进。

```bash
# 第一页（从链接起点开始）
curl -s http://127.0.0.1:8700/replay/<token>/pages

# 从指定绝对偏移继续，并请求更小的页
curl -s "http://127.0.0.1:8700/replay/<token>/pages?offset=4096&max_bytes=2048"
```

每页返回：

```jsonc
{
  "token": "...",
  "session_id": "...",
  "link_range": [0, 4096],
  "final_offset": 12345,
  "offset": 0,                 // 本页起始绝对偏移
  "page_start": 0,
  "page_end": 2048,
  "next_offset": 2048,         // 下一页位置；gap/redaction 同样推进游标
  "done": false,
  "page_max": 65536,
  "data_bytes": 1800,
  "segments": [
    {"type": "data",      "start": 0,    "end": 1800, "data": "<base64 原始字节>"},
    {"type": "gap",       "start": 1800, "end": 1900, "reason": "storage_io_error"},
    {"type": "redaction", "start": 1900, "end": 2048, "reason": "redacted"}
  ]
}
```

规则：

* 每页跨度不超过服务端 `playback_page_max`，`max_bytes` 只能更小不能更大；
* 三类 `segments` 覆盖本页全部字节，相邻不重叠：`data`（原始字节，base64）、
  `gap`（未录到，带原因）、`redaction`（被屏蔽）；
* `gap` 与 `redaction` 与数据一样推进 `next_offset`，因此缺段不会被跳过、
  也不会被计为数据；
* 只能在链接区间内翻页：越过 `link_end` 或早于 `link_start` 返回
  `400 bad_offset`；读到链接末端是合法的终止空页（`done=true`）；
* 屏蔽在每次请求时从 SQLite 重新评估，因此换一个控制进程、或沿用旧的分页
  位置，下一页都会看到最新屏蔽；撤回同理立即生效。

## 5. 跨进程与持久性

链接、屏蔽、撤回全部存放在服务目录共享的 SQLite（WAL，`BEGIN IMMEDIATE`
串行事务）。任意控制进程重启后：

* 已签发链接仍可在新进程上读页，偏移仍是原练习的绝对坐标；
* 屏蔽与撤回状态完整保留，旧分页位置继续受其约束；
* 在途的某一页是一次一致性快照；变更成功之后发起的请求必然看到新状态。

## 6. 错误码

| HTTP | `error` | 含义 |
| --- | --- | --- |
| 400 | `bad_range` | 链接/屏蔽区间非法或越过 `final_offset` |
| 400 | `bad_offset` | 翻页偏移不在链接区间内 |
| 400 | `bad_max_bytes` | `max_bytes` 非正 |
| 401 | `unauthorized` | 讲师凭据缺失或错误 |
| 404 | `not_found` | 会话/链接不存在 |
| 404 | `recording_unavailable` | 录制清单缺失或损坏 |
| 409 | `not_publishable` | 录制非 `complete`，不能签发链接 |
| 410 | `link_revoked` | 链接已被撤回 |
| 404 | `playback_disabled` | 回放功能未启用（路由未挂载） |
