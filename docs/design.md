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

## 已知边界

* 一个会话只有一个输入权持有者，旁观者永远不能写（即使持有者空闲）。
* `unknown` 是终态：系统不提供自动核对或重放，只有人/上层业务能决定下一步。
* 会话目录（`inputs.jsonl`、`state.json`）与会话同生命周期，`DELETE /sessions`
  会移除登记并结束进程。
* 传输为明文 HTTP/WS，默认只监听 `127.0.0.1`；跨主机部署需由外层 TLS/鉴权
  代理承担。
