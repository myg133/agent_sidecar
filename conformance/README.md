# L1 契约一致性套件

**它验证的是「一个 sidecar 实现是否符合 L1 契约」，不是「某个 sidecar 的内部逻辑对不对」。**

被测实现可以是任何语言——套件只通过 HTTP 与它交互，不碰内部 API。
**这就是「可平替」的验收标准**（架构方案 §8.3）：同一套用例，对参考实现与各项目自己的
sidecar 都必须是绿的。

---

## 被测实现

**默认被测实现是 Rust 参考实现**（`crates/`，S2 交付）：

```bash
cargo build --release --manifest-path Cargo.toml   # 仓根
python conformance/run.py
```

| 环境变量 | 作用 |
|---|---|
| `FDE_SIDECAR=python` | 改测 **Python 参考实现**（`stub_sidecar.py`）——用于对比两个实现的行为差异 |
| `FDE_SIDECAR_BIN=<path>` | 指定别的可执行文件（接自己的 sidecar） |

两个实现的 CLI 与端点**完全对齐**（`--config` / `--port` / `--work-root`；`/v1/runs*`、`/v1/capabilities`、`/v1/admin/*`）。
**当前状态：Rust 89/89、Python 89/89——同一套用例，两种实现，互为可平替**（Linux 实测：Rust 实现约 12s、Python 参考实现约 25s；测试桩 `serve_forever` poll 间隔已调小，teardown 不再每条用例白等 0.5s）。

> `test_tls.py` 需要 `openssl` 且 Rust 二进制以 `--features tls` 构建（默认构建会自动 skip）。

> 换自己的实现只需改 `conftest.py` 里的 `_sidecar_cmd()`，套件本身不感知被测实现的语言与内部结构。

---

## 快速开始

```bash
python conformance/run.py                      # 跑全部用例
python conformance/run.py -k lifecycle         # 只跑匹配的
python conformance/run.py --tb=long            # 完整 traceback
```

依赖：`pytest`、`httpx`、`jsonschema`、`PyYAML`。

---

## 套件同时扮演两个角色

这是协议「**工具在平台侧执行**」的直接后果：

| 角色 | 代码 | 职责 |
|---|---|---|
| 平台侧**客户端** | `harness.ContractClient` | 调被测 sidecar 的控制面：受理、取消、能力发现 |
| 平台侧**服务端** | `harness.PlatformStub` | 接被测 sidecar 的回调：`tool_call` / `step_completed` / `heartbeat` / `settled`，并按契约回执 |

平台桩还实现了**幂等**（同 `callbackId` 重放原回执），用来验被测实现的「重送不产生重复副作用」。

---

## 五种假 agent 模式

`fake_agent.py` 只负责「像真 agent 一样吐 JSONL」，协议逻辑全在被测 sidecar 里。

| 模式 | 行为 | 期望终态 | 覆盖的路径 |
|---|---|---|---|
| `normal` | 正常输出完整事件序列并结束 | `settled{completed}` | happy path：受理 → 流式 → 结构化交付 → 终态 |
| `slow` | 每个事件间隔 `--delay` 秒 | 取消 → `settled{cancelled}` | 取消、进程回收 |
| `hang` | 吐一点增量后**永不退出** | 预算耗尽 → `settled{failed}` | 死锁、孤儿进程回收 |
| `crash` | 吐一半后**非零退出** | `settled{failed}` | 崩溃、部分输出 |
| `badjson` | 输出**非法 JSON 行** | `settled{failed}` | 解析错误（不得静默丢弃） |

两种输出形态严格对齐真实 agent（fb_agent m6 §16.1 实测样本）：

- `--format pi` → `pi --print --mode json`：会话 id 在 `session.id`；**token 级**增量
  （`message_update` + `assistantMessageEvent.type=="text_delta"`）
- `--format codex` → `codex exec --json`：会话 id 在 `thread.started.thread_id`；**无 token 增量**，只有整段
  `item.completed`（`item.type=="agent_message"`）；工具调用以 `item.type=="mcp_tool_call"` 出现在 JSONL 里

附加开关：`--tool-call NAME`（请求一次工具）、`--no-complete`（不交付结构化结果 → `missing_output`）、
`--deltas N`、`--text TEXT`。

---

## 用例覆盖的契约条款

| 文件 | 覆盖内容 |
|---|---|
| `test_acceptance.py` | 受理返回 202 + AcceptReceipt；**受理幂等**（同体同回执 / 异体 409 `IDEMPOTENCY_CONFLICT`）；**版本协商**（`protocolVersion` 不支持 → 422 `UNSUPPORTED_VERSION`）；非法载荷与非法 `deadlineAt` → 422 `INVALID_PAYLOAD`；**能力自描述**；**取消** → `settled{cancelled}` 且引擎进程被回收；取消已终态 run → 409 `STALE_ATTEMPT`；平台 `traceId` 贯穿全部事件；v1 平台兼容受理；配置 `callback_token` 后出站回调携带 Bearer 头；`GET /v1/runs/{id}?attemptId=` 匹配/404；`/metrics` 指标输出；**入站 Bearer 鉴权**（401 + `/healthz` 公开） |
| `test_concurrency.py` | **并发多 run** 互不串线；**并发同 attemptId** 只执行一次；限额满 → 429 `TOO_MANY_RUNS` + `Retry-After`，释放后可再派；**同 runId 新 attempt 取代旧 attempt**（旧进程被回收、旧 attempt 收敛 `cancelled`） |
| `test_contract_strictness.py` | **门禁自身的严格性**：负例必须被拒绝（类型错、枚举外、必填缺、未声明字段、`protocolVersion` 不匹配、嵌套取值非法）；`ToolSpec` / `HeartbeatReceipt` 的形状与必填 |
| `test_streaming.py` | 每条消息都符合 `events.schema.json`；**会话映射**（`agentSessionId` 上报给平台持久化）；**工具回路**（`tool_call` → 平台回执 → 引擎继续到 `step_completed`）；**结构化交付**（`submitted` + output 合 schema）；`missing_output` 不得被当作成功；**工具边界**（未声明的工具 / 入参携带执行标识 → 必须被拦下并给出错误码）；**心跳与租约**（sidecar 必须发心跳，平台回执的租约必须落在未来；回执 `command=stop` → 立即中止并 `settled{cancelled}`；已结束的 run 心跳端点 → 409 `STALE_ATTEMPT`）；**step_completed fail-closed**（回调 4xx/投递失败 → `failed{PLATFORM_UNREACHABLE}`，绝不 `completed`；2xx 无 `stepAction` 仍 `finish` 兼容）；**turn 文本合并**（`stream_coalesce_ms` 开启后内容不丢不重、合并条数下降）；**工具结果回注**（`tool_bridge: "stdin"` 下平台回执经 stdin 以 `tool_result` 行回到引擎，并体现在最终输出里）；**usage 透传**（引擎 JSONL 的 usage → step_completed / settled / RunView） |
| `test_lifecycle.py` | 五种模式各自收敛到正确终态；**孤儿进程必须被回收**（跨平台存活探测）；**SIGTERM 优雅退出**（杀光引擎并补发 `settled{cancelled}`）；**终态 RunView 状态**（succeeded/failed/cancelled/waiting）；**raw_text parser**（纯文本逐行、EOF 即结束、missing_output） |
| `test_resume.py` | **引擎会话恢复**：平台下发 `runtime.agentSessionId` → sidecar 按 `resume_args` 注入引擎 → 引擎沿用同一会话 id；空 `agentSessionId` → 422 `INVALID_PAYLOAD`；会话历史缺失/不匹配 → `settled{failed, SESSION_HISTORY_UNAVAILABLE}`；**`suspend` → 新 attempt 带 `agentSessionId` 恢复同一引擎会话**（锁已释放、历史保留） |
| `test_tls.py` | **HTTPS 回调（私有 CA）**：测试桩起 TLS 服务 + 一次性 CA/服务器证书，sidecar 配 `platform.callback_ca_cert` 后全部事件经 TLS 送达；无 `openssl` 或 sidecar 未启用 `tls` feature 时自动 skip |
| `test_session_lock.py` | **会话锁**：同实例 / 两个共享 work_root 的 sidecar 进程之间，同 session 第二活跃 attempt → 409 `STALE_SESSION`；取消/收敛后锁释放可再派 |
| `test_workdirs.py` | **目录三块分离**：引擎 cwd=code 目录；`AGENT_SIDECAR_CODE_DIR`/`ARTIFACT_DIR`/`SESSION_DIR` 三者互不相同且真实存在；同会话跨 run 复用 session 目录，code/artifacts 按 run 隔离 |
| `test_model_config.py` | **模型配置两模式兼容**：`platform` 模式按 `model_env` 注入 `runtime.modelId/baseUrl/modelToken`（令牌指纹验证且不泄漏进事件/RunView）；`engine` 模式忽略平台模型字段；`{{modelId}}`/`{{baseUrl}}` argv 占位符渲染；`Capabilities.engines[].modelSource` 自描述 |
| `test_mcp_bridge.py` | **MCP 工具桥（`tool_bridge=mcp`）**：生成 `mcp.json` 并暴露 `step.tools` + `complete_step`；引擎经 MCP 调平台工具 → 走 `tool_call` 回调契约、回执 result/error 以 `isError` 回到引擎；`complete_step` → `step_completed` 交平台裁决；平台策略拒绝错误回到模型后仍可完成步骤 |
| `test_sse_delivery.py` | **无回调交付（`platform.delivery=sse`）**：事件流 seq / `after`+`Last-Event-ID` 断线续传；`step-action`（CallbackReceipt 与直接 StepAction 两种形态）与 `tool-result` 按 callbackId 幂等（同体重放、异体 409）；心跳 `command=stop` 取消并收敛 `settled{cancelled}`；全程无平台回调 |
| `test_multistep.py` | **多步推进**：平台回 `next`（带新 StepSpec）→ 继续跑下一步 → `settled{completed}`；平台回 `next` 但**不带** step → **显式失败**（不谎报完成）；平台回 `retry` → 用同样的步骤重跑（新的 `stepRunId`）；下一步**必须换新 `stepRunId`**（复用旧 id → 显式失败）；换步骤后**工具边界跟着新步骤的声明走** |

### 覆盖边界（诚实说明）

| 条款 | 状态 |
|---|---|
| `StepAction` 的 `next` / `retry` | **已覆盖**——带下一步定义就继续跑下一步（同一 session/attempt，新的 `stepRunId`）；**不带定义必须显式失败**，不谎报完成（见 `test_multistep.py`） |
| 工具名是否在本步声明内、入参是否携带执行标识 | **运行时规则**，平台侧在派发/执行前比对 step 声明拦截；已用行为级用例覆盖（见 `test_streaming.py`） |
| revision 级续跑 | revision 是平台侧日志概念（sidecar 无 revision 状态）：平台按已接收 revision 组好步骤/输入后重派新 attempt；sidecar 侧的会话恢复、历史校验（`SESSION_HISTORY_UNAVAILABLE`）与跨副本会话锁已实现（见 `test_resume.py` / `test_session_lock.py`） |
| `format` 的语义校验 | 依赖工具链是否装 `rfc3339-validator`；契约已用 `pattern` 兜底，可强制 |
| 平台回调走 HTTPS | **后续里程碑**——Rust 侧手写 HTTP/1.1 客户端只做 `http://`；接 TLS 需换实现，接口不变 |

---

## 接自己的 sidecar

**首选：零改代码**——用环境变量指到自己的可执行文件：

```bash
FDE_SIDECAR_BIN=/path/to/my-sidecar python conformance/run.py
```

套件会按 `--config <cfg> --work-root <dir>` 启动它，并从 stdout 等 `listening on <url>`。

**否则只改一个地方**——`conftest.py` 里的 `_sidecar_cmd()`：

```python
def _sidecar_cmd() -> list[str]:
    return [sys.executable, "/path/to/my_sidecar.py"]
```

返回的是**启动命令前缀**——套件会自己追加 `--config` / `--work-root`。

被测实现需要满足：

1. 实现 L1 控制面端点（见 `contracts/spec/openapi.yaml`）
2. 能拉起外部 agent 进程（引擎），并把其 JSONL 翻译成契约事件
3. 从 `--config` 指定的 JSON 里读取引擎配置与平台回调地址

> 引擎配置由**平台下发或版本化共享配置**提供（架构方案 §3.17）——本套件用文件形式模拟「共享配置」那一支。

---

## 参考实现

`stub_sidecar.py` 是 **Python 参考实现**（仅标准库）；`crates/` 是 **Rust 参考实现**（S2 交付，默认被测）。

两者存在的目的相同：

1. 让套件**今天就能跑通**，而不是交付一堆没被执行过的测试代码；
2. 给「可平替」提供**两个独立实现**——同一套用例对两者都为绿，才说明契约本身是可实现的，而不是某一份实现的内部约定。

Python 侧刻意做得朴素：单文件、`http.server`、`subprocess`。Rust 侧见 `crates/README.md`。

---

## 本轮由套件抓出的契约缺陷（留档）

| 缺陷 | 表现 | 修正 |
|---|---|---|
| `TurnEvent` / `HeartbeatEvent` / `SettledEvent` 漏声明 `callbackId` | 三个分支 `additionalProperties:false` 把 sidecar 实际发出的 `callbackId` 判为非法 | 补声明；**sidecar → 平台的每条消息都是逻辑回调，都带幂等键** |
| `ToolResultEvent` 漏声明 `sessionId` | 同样被判非法 | 补声明；并注明它走 `tool_call` 的 HTTP 响应体（平台 → sidecar 方向） |
| `Runtime.deadlineAt` / `HeartbeatReceipt.leaseUntil` 只有 `format` 没有 `pattern` | `format: date-time` 在多数工具链里只是注解，`"not-a-time"` 能混过 | 补 `pattern`（UTC RFC3339 秒精度）——**关键约束不能只写在 `format` 里** |
| harness 手工内联 `$ref` 时用全局 `seen` 集合 | 同一 `$ref` 的第二、三次出现塌成空 schema（= 接受一切），校验强度被悄悄削弱 | 改用 `referencing.Registry` 按 `$id` 走标准解析；并补**负例**证明 `assert_event` 真会拒绝坏消息 |
| Rust 侧多发一条 `tool_result` 事件 | tool_result 是「平台 → sidecar、走 HTTP 响应体」方向；sidecar 再反向发一次会让同一份回执被记两遍 | 去掉该事件；并补断言「平台不得收到 tool_result 事件」，把两个实现锁死 |

三条契约缺陷都记在 `contracts/CHANGELOG.md` 的「修正记录」里。

> 第四条尤其值得记：**一个只会通过的校验器等于没有校验器**。负例（`test_contract_strictness.py`）是这批用例里最关键的一部分。
