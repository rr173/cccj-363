# 限时终端实操考试

在已有的 ptysvc 练习会话上开展限时实操：讲师通过 HTTP 为一场**正在运行**的
练习开考，学员就在原来的练习终端里作答、反复保存答卷；到点或讲师提前收卷后，
讲师得到一份确定的成绩。所有考试状态都落在共享 SQLite 目录库，因此控制进程
重启、切换、多开，练习进程或守护进程退出，都不影响已保存的答卷与已出的成绩。

考试没有单独的终端，也没有新的口令：学员仍用原来的 WebSocket 取得输入权，
在与普通练习完全相同的 PTY 里敲预设练习程序新增的作答命令。

```
讲师 ──HTTP(Basic 凭据)──▶ 控制服务 ──SQLite(共享)──▶ 考试/答卷/结果
学员 ──WebSocket 输入权──▶ daemon ──PTY──▶ exercise.py 草稿
                                              │ save 命令
                                              ▼
                                       exam.sock(仅练习进程)
                                              │
                                              ▼
                                    daemon 直接落 SQLite 裁定
```

## 1. 启用

考试接口只要配置了讲师口令即可用（与回放面共用同一对部署凭据）：

```bash
python3 -m ptysvc.control --home /var/tmp/ptysvc-train --port 8700 \
    --instructor-user trainer --instructor-password 'coach-secret-123'
```

| 键 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `instructor_user` | `PTYSVC_INSTRUCTOR_USER` | `instructor` | 讲师接口用户名 |
| `instructor_password` | `PTYSVC_INSTRUCTOR_PASSWORD` | 未设置 | 未设置时所有 `/exam` HTTP 接口返回 `403 exam_not_configured` |
| `exam_sweep_interval` | `PTYSVC_EXAM_SWEEP_INTERVAL` | `0.2` | 控制进程后台收卷/巡检节拍（秒） |

未配置口令时，考试 HTTP 面整体关闭：既不能开考，也拿不到标准答案或成绩。
学员终端里的作答命令仍然存在，但会得到 `SAVE_FAILED ... exam_not_found`
之类的明确拒绝，绝不被当成提交成功。

## 2. 讲师接口

所有接口都需要 HTTP Basic 讲师凭据；响应均为 JSON，错误体为
`{"detail": {"error": "<code>", "message": "..."}}`。**标准答案只出现在收卷
后的成绩里**，开考、状态、答卷回执都不含标准答案。

### 2.1 开考 `POST /sessions/{session_id}/exam`

在一场**正在运行**的练习上开考。请求体：

```jsonc
{
  "request_no": "class-3-midterm",     // 开考请求号；同号重送返回原考试
  "items": {"q1": "red", "q2": "green", "q3": "blue"},  // 题项编号 → 正确短答案
  "deadline": 1732900060.12            // 绝对截止时间（unix 时间戳）
}
```

规则：

* **同一场只开一轮**：对已有考试的会话再次开考（不同请求号）→ `409 exam_exists`。
* **相同请求重送返回原考试**（`200`，同一 `exam_id`），不重复开考。
* **参数冲突拒绝**：同 `request_no` 但题项或截止时间不同 → `409 params_conflict`；
  同 `request_no` 指向另一场会话 → `409 request_conflict`。
* 截止时间必须在未来，否则 `400 deadline_passed`。
* 会话不存在 → `404`；会话已退出 → `409 session_not_running`。

```bash
curl -s -u trainer:coach-secret-123 -XPOST \
  localhost:8700/sessions/$SID/exam -d '{
    "request_no":"midterm-1",
    "items":{"q1":"red","q2":"green","q3":"blue"},
    "deadline":'$(python3 -c 'import time;print(time.time()+600)')'}'
```

返回（开考/状态视图，绝不含标准答案）：

```jsonc
{
  "exam_id": "…", "session_id": "…", "status": "open",
  "deadline": 1732900060.12, "created_at": 1732900000.1,
  "items": ["q1","q2","q3"],           // 仅编号
  "item_count": 3,
  "saved_count": 0, "last_submission_no": null, "last_seq": null,
  "collected_at": null, "collect_reason": null,
  "server_time": 1732900001.0, "seconds_remaining": 599.0
}
```

### 2.2 查状态 `GET /sessions/{session_id}/exam`

同样的视图。到达截止时间的考试在这一步（或后台巡检）被自动收卷。

### 2.3 提前收卷 `POST /sessions/{session_id}/exam/collect`

在截止前调用即为**主动收卷**（`reason=instructor`）；返回成绩（结构见 2.5）。
重复收卷返回**同一结果**，不改变 `collected_at`。若调用实际落在截止时刻或之后，
按自动收卷处理（`reason=deadline`、`collected_by=null`），因为它没有在截止前
“生效”。

### 2.4 成绩 `GET /sessions/{session_id}/exam/result`

只有已收卷的考试可查；仍开考时返回 `409 not_collected`。成绩从不依赖草稿、
迟到命令、重试或某个具体控制进程，重复查询恒定不变。

```jsonc
{
  "exam_id":"…","session_id":"…","request_no":"midterm-1","status":"collected",
  "reason":"instructor",               // instructor | deadline
  "deadline":1732900060.12,"collected_at":1732900030.5,
  "collected_by":"trainer",            // deadline 自动收卷时为空
  "submission":{                        // 采用的答卷（最后一次成功保存的整份）
    "submitted":true, "submission_no":"S-7", "seq":4,
    "received_at":1732900020.0, "item_count":2
    // 从未成功提交：submitted=false, submission_no=null
    // 交过空卷：submitted=true, submission_no 非空, item_count=0
  },
  "items":[
    {"item":"q1","submitted":"red","expected":"red","correct":true,"points":1},
    {"item":"q2","submitted":null,"expected":"green","correct":false,"points":0},
    {"item":"q3","submitted":"blu","expected":"blue","correct":false,"points":0}
  ],
  "score":1, "max_score":3, "total":1, "saved_count":2
}
```

**判分**：逐题比较 `submitted == expected`（精确、区分大小写），相等得 1 分，
否则 0 分；空缺不得分。`max_score` 为题项数。

### 2.5 答卷回执

* `GET /sessions/{session_id}/exam/submissions` —— 所有成功保存，按服务端顺序。
* `GET /sessions/{session_id}/exam/submissions/{submission_no}` —— 单个提交号的
  成功回执；不存在返回 `404 submission_not_found`。

```jsonc
{"exam_id":"…","session_id":"…","submission_no":"S-7","seq":4,
 "received_at":1732900020.0,"accepted":true,"duplicate":false,
 "item_count":2,"answers":{"q1":"red","q2":"blue"}}
```

回执在收卷后仍可取，是“这次保存确实成功”的凭据。

## 3. 学员终端用法

作答在**原练习终端**里进行，仍是原来的 WebSocket 输入权协议；没有新命令会
改变普通练习（`flood`/`utf8`/`size`/`quit`）的行为。

| 命令 | 作用 |
| --- | --- |
| `items` | 列出题项编号（**不会显示标准答案**） |
| `answer <题号> <内容>` | 在本地草稿中设置/改写某题（内容可含空格） |
| `clear <题号>` | 清空某题；`clear` 不带题号清空整份草稿 |
| `draft` | 显示当前草稿（仅本地） |
| `save <提交号>` | 把**当前整份草稿**交给服务端保存 |
| `help` | 打印命令（含考试命令，如有考试） |

要点：

* **草稿编辑不会替换已保存的答卷。** `answer`/`clear` 只改练习进程内存里的
  草稿；只有 `save` 会把整份草稿送交服务端。
* **只有服务端接受才算提交成功。** `save` 的输出行是唯一权威结果：
  `SAVED <提交号> seq=<序号> accepted|duplicate items=<n>` 表示成功；
  `SAVE_FAILED <提交号> <错误码> <说明>` 表示失败（未保存）。
  PTY 写入回执（`input_result:"written"`）和终端回显（`ECHO save …`）都**不是**
  提交结果，不能据此认为提交成功。回执可由讲师接口按提交号重取。
* **同一提交号重送幂等。** 即使其后改过草稿或已收卷，重送只返回**先前的成功
  回执**，不新增保存、不改变当前答卷、不改变成绩。

```text
save S-7
[0.412] SAVED S-7 seq=4 accepted items=2
```

## 4. 时间与顺序

* 每次保存的裁定时间只在共享库写锁**已持有**时采样，因此“是否在截止前”
  与服务端事务真正提交的顺序一致，不受请求到达顺序或各进程时钟抖动影响。
* 截止时刻起不再接受新提交：`now >= deadline` 的 `save` 一律 `SAVE_FAILED …
  deadline_passed`，且若该考试的自动收卷尚未发生，它会在此刻被判定并落定。
* 新提交与收卷重叠时，二者在同一个 `BEGIN IMMEDIATE` 串行区间内排序：
  先提交的保存计入、后到的保存被拒；哪一方先落库就按哪一方的顺序生效。
* 一旦收卷，草稿、迟到的终端命令、新的 `save`、任何重试都不能改变结果与采用的
  答卷。

## 5. 收卷

* **后台自动收卷**：每个在线控制进程每 `exam_sweep_interval` 对共享库做一次
  “已过截止且仍开考 → 收卷”的幂等裁定，无需学员在线、无需有人轮询、也不依赖
  WebSocket。
* **讲师提前收卷**：见 2.3，只有实际在截止前生效才记为 `instructor`。
* 收卷会冻结考试并采用**服务端序号最大**的成功保存（即“最后一次成功保存”的
  整份答卷）；没有成功保存则 `submitted=false`。

## 6. 持久化与多进程

* 考试、答卷、收卷结果全部在共享 SQLite（WAL）里，控制进程与 daemon 共享同
  一目录库。同机的多个控制进程、以及被重启/切换后的控制进程，都读到同一份状态。
* 学员的 `save` 由 **session daemon 直接落库裁定**（daemon 是服务端组件，本就
  持有 PTY 与目录库）。因此即便当时没有任何控制进程在线，保存也能被正确接受/
  拒绝，并在控制进程回来后照常查询与收卷。
* 练习进程退出、daemon 退出或被强杀都不会丢失已成功保存的答卷；成绩直接从目录
  库重算，绝不以草稿或 PTY 输出来“补卷”。
* **防伪**：`save` 经 daemon 的 AF_UNIX `exam.sock` 通道提交，daemon 用
  `SO_PEERCRED` 只接受**本会话练习进程本身**的连接。持有输入权的学员只能在
  终端里打字，无法直接连该通道伪造保存，也无法从任何公开接口取得标准答案。

## 7. 错误码

| HTTP | `error` | 含义 |
| --- | --- | --- |
| 400 | `bad_request_no` / `bad_items` / `bad_deadline` | 开考参数非法 |
| 400 | `deadline_passed` | 截止时间不在未来 |
| 401 | `unauthorized` | 缺少/错误讲师凭据 |
| 403 | `exam_not_configured` | 未配置讲师口令，考试面关闭 |
| 404 | `not_found` / `exam_not_found` / `submission_not_found` | 会话/考试/提交号不存在 |
| 409 | `session_not_running` | 试图在非运行会话上开考 |
| 409 | `exam_exists` | 该会话已有考试（只开一轮） |
| 409 | `params_conflict` / `request_conflict` | 同请求号参数冲突 / 指向别场 |
| 409 | `not_collected` | 成绩在收卷前不可查 |

终端侧失败码出现在 `SAVE_FAILED` 行中：`exam_not_found`、`deadline_passed`、
`exam_collected`、`bad_submission_no`、`bad_answers`、`server_error` 等。

## 8. 可复跑验证

```bash
.venv/bin/python -m pytest tests/test_exam.py tests/test_exam_units.py -v
```

`test_exam.py` 全部通过真实 HTTP + WebSocket + 真实 PTY 驱动：在终端里真敲
`answer`/`save`，用程序打印的 `SAVED`/`SAVE_FAILED` 判定提交结果；覆盖开考幂等/
冲突、真实保存与回执重取、重复提交号幂等、草稿不改已保存答卷、提前/到点自动
收卷、截止后拒绝、空卷 vs 从未提交、练习退出与 daemon 重启后的成绩，以及
控制进程被强杀后另一个进程继续查询与收卷。`test_exam_units.py` 用纯 SQLite
钉住状态机的排序、幂等、精确判分与并发边界。

最小可手工复跑流程（一个控制进程 + 一个学员终端）：

```python
# 讲师开考
httpx.post(f"{base}/sessions/{sid}/exam", auth=("trainer", "..."),
           json={"request_no": "midterm-1",
                 "items": {"q1": "red", "q2": "green"},
                 "deadline": time.time() + 600})
# 学员在 WS 终端里（原输入权协议）敲：
#   items
#   answer q1 red
#   save S-1            -> 打印 SAVED S-1 seq=1 accepted items=1
# 讲师收卷并取成绩
httpx.post(f"{base}/sessions/{sid}/exam/collect", auth=("trainer", "..."))
httpx.get(f"{base}/sessions/{sid}/exam/result", auth=("trainer", "..."))
```

`tests/test_exam.py` 即按此流程驱动真实 `exercise.py` 与真实 PTY，可反复运行。

