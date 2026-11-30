# ptysvc — 真实 PTY 终端会话服务（内部训练工具）

用 Python 3.11 + FastAPI + SQLite 实现：预置的交互式练习程序跑在真实 PTY 上，
若干 WebSocket 客户端旁观输出，其中**至多一个**持有输入权。另有独立的会话守护
进程（session daemon）持有 PTY 与练习进程，因此 HTTP/WebSocket 控制服务可以随意
重启、强杀、甚至同机多开，练习程序与输出采集都不受影响。

```
                    ┌──────────────────────────┐
  浏览器/客户端 ──WS──│ control 服务 (FastAPI)    │
                    │  · WebSocket 网关          │
                    │  · HTTP API                │
                    │  · SQLite 目录库(共享)     │
                    └───────────┬──────────────┘
                                │ AF_UNIX 帧协议（每会话一条或多条）
                    ┌───────────▼──────────────┐
                    │ session daemon（独立进程） │
                    │  · 唯一 PTY master 读写者  │
                    │  · 输出环形缓冲（字节偏移）│
                    │  · 输入权代次(generation)  │
                    │  · 输入日志 inputs.jsonl   │
                    └───────────┬──────────────┘
                                │ fork+exec, 独立 session
                    ┌───────────▼──────────────┐
                    │ 预置练习程序 (exercise.py) │
                    │  回显 / 等待输入 / 大输出  │
                    └──────────────────────────┘
```

## 快速开始

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt       # fastapi uvicorn websockets httpx pytest ...

# 启动控制服务（可多开，--home 相同即共享同一批会话）
.venv/bin/python -m ptysvc.control --home /var/tmp/ptysvc --port 8700

# 新建会话
curl -s -XPOST localhost:8700/sessions | python3 -m json.tool
# => {"session_id": "...", "ws_url": "/ws/<id>", "daemon_pid": 1234, "status": {...}}
```

WebSocket 最小交互：

```jsonc
// 客户端 → 服务（第一帧）
{"type":"hello","offset":null,"client_id":null}
// 服务 → 客户端
{"type":"welcome","client_id":"...","offset":0,"start":0,"end":102,"status":{...}}
<binary frame: 8-byte big-endian absolute offset | raw pty bytes>
// 取得输入权
{"type":"claim"}
{"type":"claim_result","ok":true,"owner":"<client_id>","generation":1}
// 输入（seq 由客户端自增且唯一；data 为 base64 字节）
{"type":"input","seq":0,"gen":1,"data":"Zmxvb2QK"}
{"type":"input_result","seq":0,"result":"written"}
```

完整协议见 [`docs/protocol.md`](docs/protocol.md)，验收项与实现的对应关系见
[`docs/design.md`](docs/design.md)。

## 可复跑验证

```bash
.venv/bin/python -m pytest tests/ -v          # 25 个用例：单元 + 端到端，约 80 秒
.venv/bin/python scripts/demo.py               # 人工演示：中文半个字符 / 快速交权 / 慢订阅者
```

测试全部通过真实 HTTP + WebSocket 驱动真实 PTY，覆盖：

| 验收项 | 用例 |
| --- | --- |
| 半个中文字符（UTF-8 跨读块）、偏移按字节 | `test_utf8_split_and_byte_offsets`、`test_line_parser_split_multibyte_offsets` |
| 各客户端看到同一条输出流，与窗口大小无关 | `test_spectators_share_one_byte_stream` |
| 重连从最后确认偏移续读 | `test_reconnect_resumes_at_confirmed_offset` |
| 只保留最近 N 字节；落后返回缺失区间后从最早可用位置继续 | `test_ring_retention_and_gap`、`test_ring_memory_bounded`、`test_ring_exact_capacity_with_oversized_frame` |
| 快速交权：未交给 PTY 的排队输入被拒绝，已写的不假装撤回 | `test_fast_handoff_refuses_queued_input` |
| 输入帧之间不穿插 | `test_input_frames_are_contiguous`、`test_multi_gateway_concurrent_input_is_framed` |
| 已接受的序号重送不二次写入（含重连、daemon 崩溃） | `test_duplicate_sequence_not_written_twice`、`test_daemon_crash_does_not_replay_accepted_input` |
| 旧令牌不能改新持有者的窗口 / 结束会话 | `test_owner_only_resize_and_end` |
| 结束接口重送不误杀复用的 PID | `test_end_is_idempotent_and_pid_safe`、`test_exit_info_survives_daemon_restart` |
| 进程退出后读尽 PTY 余下字节再报告最终偏移与退出码 | `test_exit_drains_tail_and_reports` |
| 控制进程强杀后会话继续存活并可恢复 | `test_control_kill_keeps_session_alive`、`test_control_recovers_dead_daemon_without_spawn` |
| 慢旁观者不阻塞练习程序和其他客户端 | `test_slow_subscriber_is_isolated` |
| 同机多个控制进程共享会话 | `test_two_control_processes_share_session` |
| 结果未知不重放、日志重放 | `test_journal_replay_marks_dangling_intent_unknown` |

## 关键设计取舍

**字节偏移，不做文本切分。** 环形缓冲只保存 PTY `read()` 拿到的原始字节，
偏移是累计字节数；UTF-8 序列可以跨读块、跨 WebSocket 二进制帧、跨重连截断，
客户端按字节拼接即可，服务端从不尝试“按字符”对齐。

**单写者。** PTY master 的写入只发生在 daemon 的 `_input_writer()` 一个协程里，
一次只写一个输入帧（必要时用 `add_writer` 让出事件循环）。因此任何两个客户端的
字节都不可能出现在同一帧中间；交权只改变后续帧的准入判断。

**准入即裁决。** 每个输入帧在到达时于同一事件循环步内：查去重表 → 查代次 →
入队。交权会使代次 +1；队列中的帧到达队头时会再次校验，所以“已排队但未交给
PTY”的帧在交权后必然被拒（`stale_owner`）。已经写入的帧不撤回，也不会被报告为
已撤销。

**结果未知，而非重放。** 第一字节写出前先 fsync 一条 `intent` 记录，写完/失败后
写 `final`。daemon 或进程中途死亡时，只剩 `intent` 的帧在重启后报告为 `unknown`，
永不自动重放；`written` 的序号永远视为已写入。

**控制面可丢弃。** 控制服务不持有任何会话状态：`--home` 下的 SQLite 目录库、
`state.json`、`inputs.jsonl` 足以在新进程中恢复。daemon 用 `fork+setsid+fork+exec`
启动成独立会话的干净解释器（不共享控制服务的 asyncio 循环），所以控制进程被
`SIGKILL` 也不会波及它。

**不误杀 PID。** 结束/信号使用 `pidfd`（不可用时回退到 `kill`），并额外核对
`/proc/<pid>/stat` 的 start-time；进程已退出后 daemon 直接丢弃 pid，重送 `end`
只会得到 `not_running`。

**有界内存。** 输出缓冲固定为 `ring_capacity`（默认 1 MiB）。慢客户端在 daemon
侧只是偏移落后，不会让 daemon 缓存额外数据；它读到被淘汰的位置时收到
`{"type":"gap"}`，随后从最早可用字节继续。WebSocket 侧每个客户端有独立的读取
协程与有界发送队列，慢连接只拖慢自己。

## 配置

`ptysvc/config.py` 中可通过 JSON 文件或 `PTYSVC_*` 环境变量覆盖，常用项：

| 键 | 默认 | 说明 |
| --- | --- | --- |
| `ring_capacity` | 1 MiB | 输出保留字节数 N |
| `pty_read_chunk` | 1 MiB | 单次 PTY read 上限 |
| `out_batch_bytes` | 64 KiB | 单条 WebSocket 二进制消息上限 |
| `max_pending_input_ops` / `max_pending_input_bytes` | 256 / 4 MiB | 输入排队上限，超出返回 `busy` |
| `write_timeout` | 2 s | 单帧写入停滞判定 |
| `max_tracked_clients` / `max_seqs_per_client` | 1024 / 100000 | 去重表内存上界（持久真值在 journal） |
| `owner_presence_grace` | 1.5 s | 持有者离线后回收输入权的宽限 |
| `sigkill_grace` | 3 s | SIGTERM 后升级 SIGKILL 的等待 |
| `drain_timeout` | 5 s | 进程退出后读尽 PTY 的上限 |
| `flood_lines` / `flood_bytes` | 4000 / 8000 | 练习程序 `flood` 命令的输出量 |

## 目录

```
ptysvc/
  control.py      HTTP API + WebSocket 网关（可多开、可强杀）
  daemon.py       会话守护进程入口（exec 独立解释器）
  supervisor.py   启动/信号/一次性后端连接；pid 复用防护
  session.py      PTY、环形缓冲、输出扇出、输入权、输入日志
  proc.py         PTY 创建、fork+exec、pidfd、subreaper
  ring.py         有界字节环形缓冲
  frames.py       增量行解析（供 history 接口）
  journal.py      输入日志的写入与重放
  config.py       配置与路径
  util.py         小工具
tests/            pytest 端到端验收
scripts/demo.py   人工可观察的演示脚本
docs/             协议与设计说明
```
