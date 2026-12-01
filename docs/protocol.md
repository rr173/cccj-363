# 客户端 ↔ 服务协议

服务有两个边界：

1. **客户端 ↔ 控制服务**：HTTP + WebSocket，浏览器/内部工具使用。
2. **控制服务 ↔ 会话守护进程**：AF_UNIX 上的 `4 字节大端长度 + JSON` 帧，
   本地、同机、可信域内部使用（见 `ptysvc/proto.py`）。

---

## 1. HTTP

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/sessions` | 新建会话（守护进程 + 练习进程），返回 `session_id`、`ws_url`；席位模式下须带有效票的 `request_no`，受同一席位限制 |
| `GET` | `/sessions` | 列出会话（含状态文件中的 state/end/final_offset/exit） |
| `GET` | `/sessions/{id}` | 实时状态（优先向 daemon 查询，失败时回退到 state.json） |
| `GET` | `/sessions/{id}/inputs` | 输入日志汇总；`?client=<id>` 返回该客户端的逐序号结果 |
| `DELETE` | `/sessions/{id}` | 经 daemon 结束练习进程（受 PID 复用保护），然后移除目录；席位模式下同时释放票席位并推进队列 |
| `POST` | `/tickets` | 席位报名，body `{"request_no": ...}`；同号重送返回原票 |
| `GET` | `/tickets/{request_no}` | 查票（含全部状态；待领取带 `deadline`） |
| `GET` | `/tickets` | 列出票与当前席位占用 `occupancy` |
| `POST` | `/tickets/{request_no}/claim` | 领取席位并启动唯一一个练习；重送幂等 |
| `POST` | `/tickets/{request_no}/cancel` | 取消等待/待领取票（待领取取消即转交席位） |
| `GET` | `/healthz` | 进程存活；席位模式下附 `seats` 占用快照 |
| `GET` | `/recordings` | （讲师）列出所有会话的录制状态 |
| `GET` | `/recordings/{id}` | （讲师）单场录制状态 + 链接 + 屏蔽 |
| `POST` | `/recordings/{id}/links` | （讲师）对可发布录制签发非空区间只读链接 |
| `GET` | `/recordings/{id}/links` | （讲师）列出该场全部链接 |
| `POST` | `/recordings/{id}/redactions` | （讲师）追加永久屏蔽区间（可重叠） |
| `GET` | `/recordings/{id}/redactions` | （讲师）列出该场全部屏蔽 |
| `DELETE` | `/replay/{token}` | （讲师）撤回一条链接（仅影响该链接，幂等） |
| `GET` | `/replay/{token}` | 链接自持说明（无需讲师凭据） |
| `GET` | `/replay/{token}/pages` | 链接持有人分页读取，`?offset=&max_bytes=`，逐段区分 data/gap/redaction |
| `POST` | `/sessions/{id}/exam` | （讲师）在一场运行中的练习上开考；同号重送返回原考试，参数冲突/重开一轮拒绝 |
| `GET` | `/sessions/{id}/exam` | （讲师）考试状态（不含标准答案） |
| `POST` | `/sessions/{id}/exam/collect` | （讲师）截止前提前收卷；重送幂等 |
| `GET` | `/sessions/{id}/exam/result` | （讲师）收卷后成绩：原因、采用提交号、逐题得分与总分 |
| `GET` | `/sessions/{id}/exam/submissions` | （讲师）全部成功保存回执 |
| `GET` | `/sessions/{id}/exam/submissions/{no}` | （讲师）按提交号取回执 |
| `GET` | `/sessions/{id}/exam/items` | （讲师）仅题项编号 |

录制生命周期、链接/屏蔽/分页语义与错误码见 [`replay.md`](replay.md)。
考试接口、终端作答命令、判分与时间裁定见 [`exam.md`](exam.md)。

`GET /sessions/{id}/inputs?client=X` 的返回：

```jsonc
{
  "client": "X",
  "max_seq": 7,
  "results": {"0": "written", "1": "stale_owner", "2": "unknown"},
  "accepted": {"0": "written", "2": "unknown"},
  "unknown": {"2": "process died while writing"}
}
```

`unknown` 表示“可能已部分写入 PTY，但无法确定”，客户端**不得**自动重放。

---

## 2. WebSocket

端点：`/ws/{session_id}`。文本帧是 JSON 控制消息，二进制帧是输出字节。

### 2.1 输出字节帧

```
+----------------+--------------------------------------+
| 8 字节大端偏移  | PTY 原始字节（可为任意长度，含 0 字节）|
+----------------+--------------------------------------+
```

* 偏移是该段第一个字节在整条会话输出流中的绝对位置。
* 字节严格连续、单调；UTF-8 多字节字符可以跨两条二进制帧、跨重连边界。
* 客户端应把二进制帧按偏移拼接；不要先解码成文本再计长度。

### 2.2 建立连接

客户端第一帧：

```jsonc
{"type": "hello", "offset": 12345, "client_id": "可选，复用则延续输入去重状态"}
```

* `offset` 为“最后确认偏移”，即客户端已经完整保存/渲染到的位置；服务从该字节
  继续发送。可为 `null`（新旁观者：从最早可用字节开始）。
* `client_id` 复用同一逻辑客户端，用于跨重连的输入序号去重。

服务回复：

```jsonc
{
  "type": "welcome",
  "client_id": "...",
  "offset": 12345,          // 实际开始发送的位置（可能被夹到 [start,end]）
  "start": 0, "end": 20000, // 当前环形缓冲的范围
  "status": { ... },        // 见 2.6
  "chunk": 65536
}
```

### 2.3 客户端 → 服务

| `type` | 字段 | 说明 |
| --- | --- | --- |
| `ack` | `offset` | 已确认偏移，只增不减 |
| `input` | `seq`,`gen`,`data`(base64) | 发送输入帧 |
| `grant` | `client_id`,`gen` | 把输入权交给另一个已连接客户端 |
| `claim` | — | 在无人持有输入权时取得它 |
| `release` | — | 主动放弃输入权 |
| `resize` | `cols`,`rows`,`gen` | 调整 PTY 窗口（仅持有者） |
| `end` | `gen`,`sig` | 结束练习进程（仅持有者，默认 SIGTERM） |
| `resync` | `offset` | 重新建立偏移基准（重连兜底） |
| `status` / `input_state` / `history` | — | 查询 |
| `ping` | — | 心跳 |

### 2.4 服务 → 客户端

| `type` | 字段 | 说明 |
| --- | --- | --- |
| `welcome` | 见上 | 连接建立 |
| 二进制帧 | 8 字节偏移 + 字节 | 输出 |
| `gap` | `missing:[a,b]`,`available_from` | 落后超出保留范围：`[a,b)` 丢失，从 `b` 继续 |
| `authority` | `owner`,`generation`,`previous`,`reason` | 输入权变更 |
| `input_result` | `seq`,`result`,`reason`,`duplicate` | 每条输入恰好一个权威结果 |
| `claim_result`/`grant_result`/`release_result` | `ok`,`owner`,`generation`,`reason` | 输入权操作结果 |
| `resize_result` | `result`,`cols`,`rows`,`serial` | 窗口调整结果 |
| `end_result` | `result`,`reason` | 结束请求结果 |
| `exited` | `exit` | 练习进程退出 |
| `final` | `offset`,`exit` | PTY 已读尽，最终偏移 + 退出状态 |
| `input_state` | `client`,`state` | 该客户端的逐序号输入结果 |
| `history` | `lines` | 环形缓冲中保留的解析行 |
| `status` | `status` | 会话状态 |
| `error` | `error` | 协议错误 |

### 2.5 输入结果语义

| `result` | 含义 | 客户端应做 |
| --- | --- | --- |
| `written` | 整帧已交给 PTY | 视为成功；重送不会被再次写入 |
| `unknown` | 可能写入了一部分，无法确定 | **不要重放**；提示用户或人工核对 |
| `stale_owner` | 代次过期或不是持有者，未写入 | 重新取权后再用新 `seq` 提交 |
| `rejected` | 未写入（参数错误、会话已结束、`busy`、写入前即失败） | 可修正后重试 |

`duplicate: true` 表示该 `seq` 之前已有结果，本次没有触达 PTY；`result` 是历史
结果。

### 2.6 `status` 字段

```jsonc
{
  "session_id": "...",
  "state": "running | exited",
  "phase": "spawning | running | draining | finalized",
  "pid": 1234,                  // 练习进程；退出后为 null
  "daemon_pid": 1200,
  "start": 0, "end": 20000,     // 环形缓冲当前保留范围
  "final_offset": null,         // 读尽 PTY 后的最终偏移
  "exit": {"exited":true,"exit_code":0,"signal":null},
  "generation": 3,
  "owner": "client-id 或 null",
  "cols": 80, "rows": 24,
  "pending_inputs": 0,
  "in_flight": false
}
```

---

## 3. 控制服务 ↔ 会话守护进程

AF_UNIX 帧：`u32 大端长度 | JSON`。凭证在 `hello` 中给出
（`session`、`secret`、`token`），不被转发给浏览器。

| `t` | 方向 | 说明 |
| --- | --- | --- |
| `hello` | C→D / D→C | 鉴权 + 返回 `status`、`procs`、`capabilities` |
| `read` | C→D | `offset,max,wait` → `data{offset,data(base64),missing,start,end,final,...}` |
| `input` | C→D → `input_result` | 单写者、代次校验、日志 |
| `claim`/`grant`/`release` | C→D → `*_result` | 输入权 |
| `resize`/`end` | C→D → `*_result` | 受代次保护 |
| `admin_end` | C→D | HTTP DELETE 使用，同样受 PID 复用保护 |
| `presence` | C→D | 网关上报本进程当前在线 client_id，daemon 据此回收失联持有者 |
| `status`/`input_state`/`history_lines`/`clients`/`ping` | C→D → 回包 | 查询 |
| `ev` 事件 | D→C | `started/output/authority/exited/final/input_result/resized` |

daemon 对每个连接的命令**并发**处理，但 `input` 的准入判断（去重、代次、入队）
在读到帧时同步完成，因此同一连接上的浏览器消息顺序就是 daemon 的裁决顺序。
控制服务写帧也严格按浏览器到达顺序同步 `write`，等待回包则在独立任务里。

## 4. 考试保存通道（练习进程 → daemon）

限时考试里，学员的作答草稿只存在于练习进程内存。`save` 命令不经过 PTY 回传，
而是练习进程连到 daemon 在每个会话旁监听的 AF_UNIX `exam.sock`
（`<sessions>/<id>.x` 或短路径 socket 目录内），发送一行 JSON：

```jsonc
{"op":"save","submission_no":"S-7","answers":{"q1":"red","q2":"blue"}}
// 或 {"op":"items"}
```

daemon 用 `SO_PEERCRED` 核验对端 pid 必须是本会话的练习进程（学员的终端/其它
本地进程无法直连伪造），随后在共享 SQLite 里以串行事务裁定，回复一行 JSON：

```jsonc
{"ok":true,"seq":4,"duplicate":false,"item_count":2}
{"ok":false,"error":"deadline_passed","message":"..."}
```

练习进程据回复打印 `SAVED …` 或 `SAVE_FAILED …`。**PTY 写入回执与回显都不是
提交结果**；只有服务端在共享库里成功落了一条提交，才有回执与分数。该通道的
路径通过环境变量 `PTY_EXAM_SOCK` 交给练习进程，故开考可以发生在练习启动之后。
