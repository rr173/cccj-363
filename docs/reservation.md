# 练习席位预约接口

适用于培训场景：多个班级共用同一台练习主机，主机上的练习席位（可同时运行的
预置 PTY 练习数）有限。学员先用**请求号**报名排队，排到席位后有一小段确认
时间（领取时限），在时限内领取才会启动练习；超时未领取，席位自动交给队列里
的下一位。

## 1. 启用与配置

席位模式按**服务目录**（`--home`）启用，同机的所有控制进程必须使用相同配置。
配置在第一个控制进程启动时写入共享的 SQLite 目录库并被“钉住”，之后配置不一致
的进程会拒绝启动（退出码 `2`，日志含 `config_mismatch`）。

```bash
python3 -m ptysvc.control --home /var/tmp/ptysvc-train --port 8700 \
    --seat-mode --seat-count 8 --seat-claim-timeout 60
```

或用环境变量 / JSON 配置：

| 键 | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `seat_mode` | `PTYSVC_SEAT_MODE` | `false` | 是否启用席位预约 |
| `seat_count` | `PTYSVC_SEAT_COUNT` | `1` | 席位总数（正整数） |
| `seat_claim_timeout` | `PTYSVC_SEAT_CLAIM_TIMEOUT` | `30.0` | 待领取票的领取时限（秒） |
| `seat_sweep_interval` | `PTYSVC_SEAT_SWEEP_INTERVAL` | `0.25` | 后台分配/巡检节拍（秒） |
| `seat_starting_grace` | `PTYSVC_SEAT_STARTING_GRACE` | `15.0` | “启动中”票判定为前序进程失联的宽限（秒） |

未启用 `seat_mode` 时，原有 `POST /sessions` 直接创建接口与 WebSocket 协议保持
不变；已分配的会话继续使用现有 WebSocket 协议，不受影响。

## 2. 票的状态机

```
                 报名(enroll)
                     │
                     ▼
                 ┌────────┐  取消            ┌───────────┐
                 │waiting │────────────────▶│ cancelled │
                 └───┬────┘                  └───────────┘
            有空闲席 │ 按报名顺序分配
                     ▼
                 ┌────────┐  取消       ┌───────────┐
                 │ ready  │───────────▶│ cancelled │
                 └───┬────┘             └───────────┘
          时限内领取 │ 超时未领取
                     │                 ┌───────────┐
                     ├────────────────▶│ expired   │ 席位交给下一位
                     ▼                 └───────────┘
                 ┌──────────┐ 明确启动失败 ┌────────┐
                 │ starting │────────────▶│ failed │ 席位交给下一位
                 └───┬──────┘              └────────┘
            练习就绪 │
                     ▼
                 ┌─────────┐ 练习退出且尾部读尽 / 主动结束
                 │ running │──────────────────────────────▶┌──────────┐
                 └─────────┘                                │ finished │
                                                            └──────────┘
```

* 占席状态：`ready`、`starting`、`running`。等待中的 `waiting` 票没有时限，也不占席。
* 只有 `ready` 票带 `deadline`（绝对时间戳）与 `seconds_remaining`。
* 终态：`expired`、`cancelled`、`failed`、`finished`，不可再领取或取消。
* 席位严格按**服务端接受报名的顺序**（票的 `position`）发放。

## 3. HTTP 接口

所有接口仅监听 `127.0.0.1`，请求/响应均为 JSON。错误响应统一为
`409/404/403/400`，体形如 `{"detail": {"error": "<code>", "message": "..."}}`。

### 3.1 报名 `POST /tickets`

请求体：`{"request_no": "<学员请求号>"}`。请求号是非空字符串，同一请求号重送
返回**原票**（相同 `ticket_id`、`position`、`state`），不会重新排队。

```bash
curl -s -XPOST localhost:8700/tickets -d '{"request_no":"stu-42"}' | python3 -m json.tool
```

```jsonc
{
  "ticket_id": "9f0c…",
  "request_no": "stu-42",
  "state": "ready",            // waiting | ready | starting | running | 终态
  "position": 1,
  "session_id": null,
  "failure": null,
  "created_at": 1732900000.12,
  "ready_at": 1732900000.12,
  "claimed_at": null,
  "deadline": 1732900060.12,   // 仅 ready 票非空
  "seconds_remaining": 60.0    // 仅 ready 票非空
}
```

### 3.2 查票 `GET /tickets/{request_no}`

返回上述同结构票视图，可区分全部状态；待领取（`ready`）时返回 `deadline` 与
剩余秒数。不存在返回 `404 not_found`。`GET /tickets` 列出最近的票与当前
`occupancy`（席位总数、已用、空闲、等待人数）。

### 3.3 领取并启动练习 `POST /tickets/{request_no}/claim`

* 仅 `ready` 票可领取。领取成功后票进入 `starting` 并**立即启动现有的预置 PTY
  练习**，练习就绪后转为 `running`，响应里带 `session_id`、`ws_url`、
  `daemon_pid` 与实时 `status`。
* **一次领取只能启动一个练习**。在 `starting`/`running` 后重送：返回同一张票与
  同一个 `session_id`；若启动已明确失败，返回 `failed` 与 `failure` 原因，绝不
  启动第二个练习。
* 时限已过返回 `409 expired`（席位已转交）；`waiting` 返回 `409 not_ready`；
  已取消返回 `409 cancelled`。

```bash
curl -s -XPOST localhost:8700/tickets/stu-42/claim | python3 -m json.tool
# => {"state":"running","session_id":"…","ws_url":"/ws/…","daemon_pid":1234, ...}
```

拿到 `ws_url` 后，练习的交互与原有协议完全一致（见 `docs/protocol.md`）。

### 3.4 取消 `POST /tickets/{request_no}/cancel`

仅 `waiting` 与 `ready` 票可取消。取消 `ready` 票会在同一事务内释放席位并把它
交给队首，取消重送幂等。对 `starting`/`running` 或终态票返回 `409 not_cancellable`。

### 3.5 直接创建接口受同一限制

席位模式下，原有 `POST /sessions` 不再无条件建会话：

* 不带有效票：`403 seat_required`；
* 带 `{"request_no":"..."}`：等价于对该票执行领取，返回与 3.3 相同的会话信息，
  同样受“一票一练习、重送幂等”约束。

### 3.6 席位释放（无需客户端轮询）

* 练习**正常退出并读尽 PTY 尾部输出**（daemon 发出 `final`）后，票转 `finished`，
  席位自动发给队首；
* 现有的主动结束入口 `DELETE /sessions/{id}`（以及 WS 的 `end` 走完 final 流程）
  同样推动后续分配；
* 启动明确失败 → 票转 `failed` 并释放席位；
* 暂时连不上会话进程、只发出了结束请求、或 HTTP 响应丢失，**都不会**提前释放
  席位——只有持久化的终态信号才释放。

只要有任意一个控制进程在线，后台巡检（默认每 0.25s）就会持续完成超时、转交与
故障恢复，无需学员或上层业务轮询。

## 4. 控制进程故障恢复

报名顺序、领取结果与席位占用全部保存在共享 SQLite（WAL，`BEGIN IMMEDIATE`
串行化）中，跨控制进程重启保留。

控制进程在“领取已提交 → 练习就绪”之间被 `SIGKILL` 时：

* 票停留在 `starting`，仍占席位，不会永久卡住；
* 新（或任一在线）控制进程在 `seat_starting_grace` 后接管该票：
  * 已生成会话 → 重连既有 daemon（必要时以 `start_new=False` 重启 daemon，
    **不会**再启动第二个练习），票转 `running`；
  * 尚未生成会话（前序进程在落库会话号前死亡）→ 由接管进程把这唯一一次启动
    补完；
  * 明确无法启动 → 票转 `failed`，席位交给下一位。

## 5. 错误码

| HTTP | `error` | 含义 |
| --- | --- | --- |
| 400 | `bad_request` | 缺少/非法 `request_no` |
| 403 | `seat_required` | 席位模式下直接建会话但未提供有效票 |
| 404 | `not_found` | 请求号没有对应票 |
| 409 | `not_ready` | 票仍在排队，尚未分到席位 |
| 409 | `expired` | 待领取票超过领取时限 |
| 409 | `cancelled` | 票已取消 |
| 409 | `not_cancellable` | 启动中/运行中/终态票不可取消 |
| 500 | `config_mismatch` | 本进程席位配置与目录库钉住的不一致 |
| 500 | `start_failed` | 练习进程启动失败（票转 `failed`） |
