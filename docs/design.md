# 设计与验收对应

本文说明每个验收条目如何被满足，以及为什么这样设计。

## 进程模型

```
control 进程（可 0..N 个）       daemon 进程（每会话 1 个）        练习进程
─────────────────────────       ─────────────────────────         ────────
FastAPI + uvicorn                asyncio 单循环                     exercise.py
WebSocket 客户端管理              唯一 PTY master 读者/写者          真实 tty
读 daemon 输出、扇出给 WS        环形缓冲 + 输入日志
SQLite 目录库（只读/写入登记）     uid 保护的 AF_UNIX socket
```

* daemon 用 `fork → setsid → fork → execve` 启动为**新解释器**。这样它不会
  继承控制服务的 asyncio 循环、线程或锁；控制进程被 `SIGKILL` 时它继续运行。
* daemon 是 subreaper，练习进程的孤儿后代仍能被它回收，退出状态可靠。
* 控制服务不缓存会话状态；`/sessions/{id}` 优先实时问 daemon，daemon 不可达时
  读取 `state.json`，必要时以 `start_new=False` 重启 daemon（绝不重复启动练习程序）。

## 输出：字节流

* `pty.read()` 的返回值原样进入 `Ring`，`Ring.end` 就是绝对字节偏移。UTF-8
  字符跨读块是自然结果，没有任何文本重新编码。
* 二进制 WS 帧前缀 8 字节大端偏移，客户端按偏移拼接；`test_utf8_split_and_byte_offsets`
  用练习程序的 `utf8` 命令在字符中间分成两次 `write()` 验证。
* 各客户端都从同一个 `Ring` 按偏移读取，窗口大小/读取节奏不同只影响各自进度，
  不影响字节内容（`test_spectators_share_one_byte_stream`）。
* `Ring` 以“帧”为单位淘汰整段：`Ring.start` 始终是某个保留帧的起点，因此
  “最早可用偏移”稳定、无歧义。

## 保留与落后

* 保留量 = `ring_capacity`（默认 1 MiB）。daemon 不会为某个慢客户端额外缓存
  数据，内存上界与客户端数无关（`test_ring_memory_bounded`）。
* 客户端请求 `offset < Ring.start` 时，`read` 返回 `missing=[offset, Ring.start]`，
  控制服务转发 `{"type":"gap"}` 后从 `Ring.start` 继续；实时输出照常推送
  （`test_ring_retention_and_gap`）。
* WebSocket 侧每个客户端有独立读取协程，慢 socket 只阻塞自己的 `send_bytes`；
  daemon 的读循环与写循环从不等任何客户端（`test_slow_subscriber_is_isolated`）。

## 输入权与交权

* 输入权 = `(owner_client, generation)`。`claim` 取权、`grant` 交权、`release`
  放弃、持有者断线后由 `presence` 回收，每次变更都让 `generation += 1`。
* 输入帧到达时同步检查：`client == owner` 且 `gen == generation`，否则
  `stale_owner`，**不入队**。
* 已入队的帧在队头再次检查（`_input_writer`），因此交权前排队、交权后才轮到的
  帧会被拒（`test_fast_handoff_refuses_queued_input`）。已在写的帧不会被撤回，
  其真实结果照常报告。
* 写入是单协程串行：一次写一帧、帧内字节连续，其他客户端的字节不可能插入
  （`test_input_frames_are_contiguous`、`test_multi_gateway_concurrent_input_is_framed`）。
* `resize`/`end` 同样校验 `(client, gen)`，旧令牌即使旧连接仍在线也只能得到
  `stale_owner`（`test_owner_only_resize_and_end`）。

## 幂等与“结果未知”

* 客户端为每条输入分配唯一 `seq`。daemon 维护 `(client, seq) → result` 表，
  并由 `inputs.jsonl` 在启动时重建（跨 daemon 崩溃）。已有 `written/unknown`
  结果的 `seq` 重送时直接返回历史结果，绝不写 PTY
  （`test_duplicate_sequence_not_written_twice`、`test_daemon_crash_does_not_replay_accepted_input`）。
* 写第一字节前 fsync `{"phase":"intent"}`；写完 fsync `{"phase":"final","result":"written"}`。
  崩溃后只有 intent 的帧被重放为 `unknown`，不会自动重试。
* 写入过程中部分失败：只要有字节写出即报 `unknown`，一个字节都没写出则报
  `rejected`——两者的区别正是“能不能安全重试”。

## 结束进程与 PID 复用

* daemon 持有 `PidReuseGuard`：`pidfd_open`（内核保证指向同一进程对象）+
  `/proc/<pid>/stat` 的 start-time 双重校验；信号走 `pidfd_send_signal`。
* 进程退出后 `_finalize` 立即 `guard.close()` 并丢弃 pid；重送 `end` 只会得到
  `not_running`，不可能伤到复用该 pid 的其他进程
  （`test_end_is_idempotent_and_pid_safe`）。
* `DELETE /sessions/{id}` 通过 daemon 的 `admin_end` 走同一保护路径。

## 退出与尾部输出

* `_watch_child` 用 `waitpid(WNOHANG)` 轮询获取退出状态，随后 `_drain_and_finalize`
  继续非阻塞读 PTY 直到 `EIO`（或 `drain_timeout`），把剩余字节全部写入环形缓冲。
* 只有读尽后才发布 `{"type":"final","offset":final_offset,"exit":...}`；最终偏移
  不小于该客户端已收字节的末尾，所有客户端看到相同值
  （`test_exit_drains_tail_and_reports`）。

## 控制进程强杀 / 多控制进程

* daemon 独立于控制进程；控制进程重启后按 `--home` 重连同一 socket，并可从
  `inputs.jsonl` 与 `state.json` 恢复输入状态与退出信息
  （`test_control_kill_keeps_session_alive`）。
* 同一主机多个控制进程可同时连接一个 daemon；`presence` 消息让 daemon 知道
  哪些 client 在线，从而安全回收失联持有者（`test_two_control_processes_share_session`）。
* 控制进程不会因为持有权限的 WS 断开而误杀会话；输入权回收后会广播新的
  `generation`，旧令牌自然失效。

## 为什么没有“共享 tty”给客户端

需求只要求旁观输出 + 输入权，不要求各客户端共享终端仿真状态。因此输出是原始
字节流（含 ANSI 转义），窗口大小只影响 PTY 的 `TIOCSWINSZ`（即子进程看到的
尺寸），不影响输出的字节内容——这正好满足“不因窗口大小不同改字节”。

## 练习席位预约（席位模式）

席位与票的权威状态全部放在共享 SQLite（WAL），控制进程是无状态执行者；
`ptysvc/reservation.py` 把每一次状态变化放进一个 `BEGIN IMMEDIATE` 事务，
同机多进程靠数据库写锁天然串行，因此“两个控制进程同时抢最后一个空席”不可能
双发。

* **顺序即裁决。** 报名时取 `MAX(position)+1`；发席只数 `ready/starting/running`
  的占席数，在同一事务内把最早的 `waiting` 票改成 `ready` 并写 `deadline`。
  等待票没有时限；只有 `ready` 票带截止时间，领取时限从**发放席位**那一刻起算。
* **领取是一次幂等状态迁移。** `claim` 只把 `ready` 改成 `starting` 并落
  `recover_after`；会话号随后 `attach_session`，daemon 确认就绪才 `mark_running`。
  重落在 `starting/running/finished/failed` 的领取直接回原票（同会话号或明确
  失败），因此一次领取最多启动一个练习，丢失 HTTP 响应后重送也安全。
* **只有持久终态才放席。** 自然退出读尽尾部（daemon `final`）、主动结束
  （`DELETE`）走同一 `mark_finished`；明确启动失败走 `mark_failed`。临时连不上
  daemon、只发了结束请求、响应丢失都不改票态，席位保留。运行中票由巡检周期性
  对照 `state.json` 复核，覆盖无人挂 WebSocket 时的退出。
* **强杀可恢复且不重复启动。** 控制进程在领取到就绪之间死亡会留下 `starting`
  票；新进程的巡检超过 `seat_starting_grace` 后接管：已有会话号就只重连/以
  `start_new=False` 拉起 daemon（绝不二次 spawn 练习），没有会话号（落库前死亡）
  才补做这唯一一次启动；确认失败则 `failed` 放席，席位不会永久卡住。
* **配置属于服务目录。** 首个进程把 `seat_mode/seat_count/claim_timeout` 钉入
  `seat_config` 表；之后配置不同的进程直接拒绝启动，保证所有控制进程对同一席位
  池认知一致。未启用时原有接口与协议完全不变。
* **后台持续分配。** 每个在线控制进程都跑巡检循环（默认 0.25s）：过期 → 发席 →
  故障恢复 → 运行态复核，因此即使没有任何学员查票，超时席位也会自动转交。

## 限时终端考试

* **权威状态在共享库。** 考试、提交、收卷结果都写共享 SQLite（WAL，
  `BEGIN IMMEDIATE`），控制进程是执行者、daemon 直接裁定保存。任何进程被强杀
  或重启，状态都自洽；多进程靠数据库写锁天然串行。
* **提交必须有“真实处理”的证据。** 草稿只在练习进程内存；`save` 经独立的
  AF_UNIX `exam.sock` 通道直达 daemon，daemon 用 `SO_PEERCRED` 只放行本会话
  练习进程。PTY 写入回执和回显都与提交无关——它们只说明字节被写进终端。
* **幂等键先于一切检查。** 提交先按 `(exam, submission_no)` 查出历史回执，命中
  就直接返回（`duplicate`），不再看开考/截止状态；因此改草稿后重送、收卷后重送
  都只得到原回执，`saved_count` 不变。
* **时间只在写锁内采样。** 保存是否在截止前、收卷是否在截止前生效，都以串行事务
  提交时刻的服务端时钟为准，新提交与收卷在同一串行区间里排序：截止时刻起不再
  接受提交，先落库的一方先生效。
* **收卷一次性冻结。** 收卷（主动或到点自动）在同一事务里改写状态并采用
  `MAX(seq)` 的那次成功保存；其后草稿、迟到命令、重试都无法再改结果。`reason`
  只有真正在截止前生效的讲师收卷才是 `instructor`，否则是 `deadline`。
* **自动收卷不依赖任何人。** 每个在线控制进程的巡检每 `exam_sweep_interval` 做一次
  幂等的“过期即收卷”，无需学员在线、无人轮询、不依赖 WebSocket。
* **空卷 ≠ 未交卷。** 采用某次保存则 `submitted=true`（哪怕 `answers={}`），没有
  任何成功保存则 `submitted=false`；二者分数都可能是 0，但语义可区分。

## 已知边界

* 一个会话只有一个输入权持有者，旁观者永远不能写（即使持有者空闲）。
* `unknown` 是终态：系统不提供自动核对或重放，只有人/上层业务能决定下一步。
* 会话目录（`inputs.jsonl`、`state.json`）与会话同生命周期，`DELETE /sessions`
  会移除登记并结束进程。
* 传输为明文 HTTP/WS，默认只监听 `127.0.0.1`；跨主机部署需由外层 TLS/鉴权
  代理承担。
