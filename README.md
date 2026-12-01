# ptysvc — 真实 PTY 终端会话服务（内部训练工具）

用 Python 3.11 + FastAPI + SQLite 实现：预置的交互式练习程序跑在真实 PTY 上，
若干 WebSocket 客户端旁观输出，其中**至多一个**持有输入权。另有独立的会话守护
进程（session daemon）持有 PTY 与练习进程，因此 HTTP/WebSocket 控制服务可以随意
重启、强杀、甚至同机多开，练习程序与输出采集都不受影响。

另有**练习席位预约**模式（按服务目录启用）：学员用请求号报名排队，排到席位后在
领取时限内确认，确认后才启动一个预置 PTY 练习；席位总数与领取时限由同一服务目录
的配置钉住，同机多个控制进程共享，超时/退出自动把席位交给队首。接口说明见
[`docs/reservation.md`](docs/reservation.md)。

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

另有**录制与课后讲评回放**（可选，默认关闭，见 [`docs/replay.md`](docs/replay.md)）：
守护进程把 PTY 原始字节按绝对偏移独立落盘（与在线环形缓冲互不影响），讲师用
部署配置的凭据查看录制状态、按非空字节区间签发独立只读链接、追加永久屏蔽；
学员仅凭链接 token 分页读取，页面逐段区分原始字节、未录到的缺段与屏蔽段。
未开启回放时，所有原有接口与协议保持不变。

另有**限时终端实操考试**（在正在运行的练习上开考，见 [`docs/exam.md`](docs/exam.md)）：
讲师用部署配置的凭据通过 HTTP 为一场运行的练习开考（题项编号、各题正确短答案、
绝对截止时间），同一场只开一轮、相同请求重送返回原考试、参数冲突拒绝；学员就在
原来的练习终端里用新增的 `answer`/`clear`/`draft`/`save`/`items` 命令编辑草稿并
提交整份答卷。只有练习进程真处理了完整 `save` 命令且服务端接受才算提交成功
（PTY 回执与回显不算），成功保存可按提交号重取回执、同号重送只回原回执。讲师可
提前收卷、到点自动收卷；收卷取最后一次成功保存的整份答卷，逐题精确比较、每题
一分、空缺不得分，并能区分从未提交与交过空卷。考试状态在共享目录库，控制进程
重启/切换、练习或 daemon 退出都不会丢失已保存答卷，也不以草稿补卷。未配置讲师
口令时考试 HTTP 面整体关闭。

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

## 练习席位预约（席位模式）

在新的服务目录上启用；同机所有控制进程必须使用相同席位配置（配置钉在目录库中，
不一致的进程拒绝启动）：

```bash
.venv/bin/python -m ptysvc.control --home /var/tmp/ptysvc-train --port 8700 \
    --seat-mode --seat-count 8 --seat-claim-timeout 60

# 1) 学员用请求号报名（同号重送返回原票；按服务端接受顺序排队）
curl -s -XPOST localhost:8700/tickets -d '{"request_no":"stu-42"}'
# 2) 查票：waiting 等待 / ready 待领取(带 deadline) / starting / running / 终态
curl -s localhost:8700/tickets/stu-42
# 3) 时限内领取：启动唯一一个预置练习，返回 session_id 与 ws_url；重送幂等
curl -s -XPOST localhost:8700/tickets/stu-42/claim
# 排队或待领取阶段可取消；待领取超时席位自动交给下一位
curl -s -XPOST localhost:8700/tickets/stu-42/cancel
```

票状态 `waiting → ready → starting → running → finished`，终态还有 `expired`、
`cancelled`、`failed`；只有 `ready`/`starting`/`running` 占席。练习退出并读尽尾部
输出、或走主动结束入口后席位自动释放并推进队列；暂时连不上 daemon、结束请求已发
或 HTTP 响应丢失都不会提前放出席位。控制进程在领取到就绪之间被强杀，恢复后会继续
处理同一张票，不会启动第二个练习，也不会永久卡住席位。完整接口与错误码见
[`docs/reservation.md`](docs/reservation.md)。

## 可复跑验证

```bash
.venv/bin/python -m pytest tests/ -v          # 99 个用例：单元 + 端到端，约 4 分钟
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

席位预约（`tests/test_reservation.py` 端到端 + `tests/test_reservation_units.py` 单元）：

| 验收项 | 用例 |
| --- | --- |
| 同号报名返回原票、按服务端顺序发席、等待票无时限 | `test_enroll_idempotent_and_queue_order`、`test_seats_assigned_in_enrolment_order` |
| 等待/待领取可取消，取消待领取即把席位转交队首 | `test_cancel_rules_and_promotion` |
| 待领取到期失效且自动转交（无人轮询也持续分配） | `test_expired_ticket_releases_to_next_in_queue`、`test_claim_expiry_promotes_next_in_order` |
| 领取只启动一个练习，重送返回同一会话/明确失败 | `test_claim_starts_one_session_and_exit_releases_seat`、`test_claim_is_idempotent_and_running_ticket_holds_seat` |
| 两个控制进程同时处理最后一个空席不超额 | `test_two_control_processes_race_last_seat`、`test_concurrent_claims_on_last_seat_single_winner`、`test_concurrent_enrolment_never_overallocates` |
| 启动期间控制进程被强杀，恢复后续处理且不启第二个、不卡席位 | `test_recovery_after_control_kill_during_start`、`test_recovery_starts_once_when_session_never_attached`、`test_sweep_reports_stuck_starting_only_after_grace` |
| 启动明确失败释放席位；daemon 暂时不可达不提前放席 | `test_start_failure_releases_seat`、`test_unreachable_daemon_keeps_seat` |
| 直接创建接口受同一席位限制，已分配会话沿用原 WS 协议 | `test_direct_create_requires_seat`、`test_claim_starts_one_session_and_exit_releases_seat` |
| 报名顺序/领取结果/占席跨重启保留，配置不一致拒绝启动 | `test_config_pinned_and_state_survives_restart`、`test_config_mismatch_is_rejected` |

录制与回放（`tests/test_replay.py` 端到端 + `tests/test_recording_units.py` 单元）：

| 验收项 | 用例 |
| --- | --- |
| 配置开启录制；在线环形缓冲淘汰后录制仍完整保留整条输出（两条数据路径独立） | `test_recording_survives_ring_eviction` |
| 链接需讲师凭据且仅可对可发布录制签发非空区间；token 即授权 | `test_links_require_credentials_and_publishable` |
| 分页用原始绝对偏移、受服务端页上限约束、不能越出链接区间、连续推进 | `test_paging_absolute_offsets_and_server_page_cap` |
| 永久屏蔽对现有/未来链接生效、可重叠、优先于缺段、跨控制进程与旧分页位置仍可见 | `test_redaction_is_permanent_and_visible_after_restart` |
| 撤回只影响对应链接，其它链接照常 | `test_revoke_only_affects_its_link` |
| 一个进程签发的链接可由另一个控制进程读页，偏移不变 | `test_cross_process_link_and_paging` |
| 超出保留预算的字节成为显式缺段，不跳过、不计为数据，屏蔽可覆盖缺段 | `test_budget_eviction_becomes_explicit_gap` |
| 存储跟不上/故障只产生缺段，不阻塞练习且不无限堆积 | `test_storage_backlog_gaps_never_block` |
| 守护进程在尾部确认前消失 → 录制 `interrupted`，不可发布 | `test_daemon_death_before_final_marks_interrupted` |
| 关闭回放时原接口与 WS 协议不变、无录制目录、无回放路由 | `test_disabled_playback_keeps_original_protocol` |

限时终端考试（`tests/test_exam.py` 端到端 + `tests/test_exam_units.py` 单元）：

| 验收项 | 用例 |
| --- | --- |
| 开考幂等、同场只一轮、参数冲突拒绝、凭据必需 | `test_open_exam_is_idempotent_and_conflicts_rejected`、`test_instructor_credentials_required` |
| 真实终端保存成功、可按提交号重取回执、同号重送只回原回执 | `test_terminal_save_is_authoritative_and_duplicate_stable` |
| PTY 回执/回显不算提交、残缺命令不产生保存 | `test_pty_receipt_and_echo_are_not_a_submission`、`test_exam_does_not_change_ordinary_practice` |
| 提前收卷取最后成功保存、成绩冻结、迟到命令/重试不改结果 | `test_early_collection_adopts_last_save_and_freezes` |
| 到点自动收卷（无人轮询）、截止后拒绝新提交 | `test_deadline_collects_automatically_without_polling`、`test_late_save_after_deadline_before_sweep_is_refused` |
| 空卷与从未提交可区分 | `test_blank_sheet_is_distinct_from_never_submitted` |
| 草稿编辑不替换已保存答卷 | `test_draft_edits_do_not_replace_saved_sheet` |
| 练习退出 / daemon 重启后成绩可查，不以草稿补卷 | `test_result_survives_exercise_exit_and_daemon_restart` |
| 控制进程被强杀后另一进程继续查询与收卷；无控制进程时保存仍被裁定 | `test_control_kill_between_save_and_collect_keeps_result`、`test_save_survives_control_process_being_dead` |
| 多控制进程共享同一考试与回执 | `test_two_control_processes_share_exam` |
| 学员无法直连考试通道伪造保存；标准答案不出现在任何学员可见面 | `test_student_cannot_forge_a_save_on_the_channel`、`test_expected_answers_never_reach_the_student` |
| 非运行会话拒绝开考；真实 PTY 下保存与收卷并发结果确定 | `test_exam_cannot_start_on_a_finished_session`、`test_collect_during_terminal_saves_is_deterministic` |
| 截止边界与保存/收卷并发按服务端顺序裁定、逐题精确判分 | 单元：`test_deadline_boundary_is_decided_by_server_clock`、`test_save_and_collect_serialise_without_double_effect`、`test_exact_matching_and_last_submission_wins` |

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

**录制独立于在线窗口，且永不反压。** 录制是守护进程内的第二条数据路径：PTY
`read()` 到的每个字节按绝对偏移交给一个有界队列，由专门的工作线程写入长度前缀
段文件；在线环形缓冲是否淘汰与录制完全无关。事件循环只做入队，磁盘慢或故障都
不会阻塞 PTY 读取、练习进程或旁观。队列满或存储故障时，受影响字节被显式记为
缺段而不是无限堆积；每场还有 `recording_budget_bytes` 保留预算，超预算的最旧
段被删除并记为 `budget_eviction` 缺段。只有在真正读尽 PTY 尾部、清单能用
“已保存段 + 显式缺段”交代整个 `[0, final_offset)` 时录制才是 `complete` 可发布；
守护进程在确认之前消失则标 `interrupted`，绝不把终点未知的录制当成完整回放。

**回放的屏蔽是落库后每次现算的。** 链接、撤回、屏蔽都在共享 SQLite 中，分页请求
不缓存任何有效状态：读页时重新读取当前屏蔽集合，按“屏蔽 > 缺段 > 数据”分类，
因此追加屏蔽或撤回链接后，换控制进程、沿用旧分页位置的下一次请求立即看到新状态；
在途的一页仍是一次一致快照。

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
| `seat_mode` | 关 | 启用练习席位预约（按服务目录钉住） |
| `seat_count` | 1 | 练习席位总数 |
| `seat_claim_timeout` | 30 s | 待领取票的领取时限 |
| `seat_sweep_interval` | 0.25 s | 后台分配/巡检节拍 |
| `seat_starting_grace` | 15 s | “启动中”票判定前序控制进程失联的宽限 |
| `recording_enabled` | 关 | 为新练习开启独立的原始字节落盘录制（与在线环形缓冲互不影响） |
| `recording_budget_bytes` | 64 MiB | 每场录制保留字节预算，超出按最旧字节淘汰并记为缺段 |
| `recording_queue_bytes` | 8 MiB | 录制交接队列字节上限，满则记缺段，不阻塞练习/旁观 |
| `recording_fsync_interval` | 1.0 s | 录制段文件 fsync 节流间隔 |
| `playback_enabled` | 关 | 挂载回放 HTTP 面（状态/链接/屏蔽/读页） |
| `instructor_user` / `instructor_password` | `instructor` / 未设置 | 回放与考试面讲师 Basic 凭据（启用回放必须设置口令；设置后考试面可用） |
| `playback_page_max` | 64 KiB | 回放单页服务端字节上限 |
| `exam_sweep_interval` | 0.2 s | 控制进程后台考试收卷/巡检节拍 |

## 目录

```
ptysvc/
  control.py        HTTP API + WebSocket 网关（可多开、可强杀），含回放与考试路由
  reservation.py    席位/票的持久状态机（SQLite 串行事务，跨进程共享）
  exam.py           限时考试的持久状态机（开考/保存/收卷/判分，跨进程共享）
  playback.py       回放链接与永久屏蔽的持久存储（SQLite）
  recorder.py       守护进程内的原始字节落盘录制（工作线程 + 有界队列 + 预算）
  replay_reader.py  录制清单/段文件的只读回放读取与缺段判定
  page.py           单页字节分类（data / gap / redaction）与分页裁切
  daemon.py         会话守护进程入口（exec 独立解释器）
  supervisor.py     启动/信号/一次性后端连接；pid 复用防护
  session.py        PTY、环形缓冲、输出扇出、输入权、输入日志、录制接线
  proc.py           PTY 创建、fork+exec、pidfd、subreaper
  ring.py           有界字节环形缓冲（在线旁观，独立于录制）
  frames.py         增量行解析（供 history 接口）
  journal.py        输入日志的写入与重放
  config.py         配置与路径
  util.py           小工具
tests/              pytest 端到端验收 + 纯逻辑单元测试
scripts/demo.py     人工可观察的演示脚本
docs/               协议、席位预约、回放接口与设计说明
```

每场会话的录制文件位于 `sessions/<id>/recording/`：`recording.json`
为清单（状态、已保存段、缺段、最终偏移、退出信息），`seg-*.log` 为
长度前缀的原始字节段文件。
