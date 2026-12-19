# L1 运行时协议 · 事件表与错误码（人读版）

> **本文件只做注释，不是真值。** 机器可执行的真值在同目录的
> `envelope.schema.json` / `events.schema.json` / `tool.schema.json` /
> `step.schema.json` / `audit.schema.json` / `openapi.yaml`。
> 两者冲突时**以 schema 为准**，并修本文件。

---

## 1. 标识与幂等键

| 字段 | 粒度 | 谁生成 | 何时换新 | 幂等作用 |
|---|---|---|---|---|
| `runId` | 一次业务任务 | 平台 | 业务另起任务时 | 业务主键 |
| `attemptId` | 一次完整执行 | 平台 | 进程中断后续跑 | **受理幂等键** |
| `stepRunId` | 一次步骤执行 | 平台 | 下一步 / 业务重试 / 中断恢复 | 步骤幂等键 |
| `sessionId` | 一次对话会话 | 平台 | 业务另起对话时 | 上下文单位，跨 run 复用 |
| `callbackId` | 一次逻辑回调 | sidecar | 每次新逻辑调用 | **回调幂等键** |
| `traceId` | 一次链路 | sidecar | 每次新链路 | 追踪 |

**FDE 语义**：`sessionId` = **一次对话 = 一个 session，归属客户 + 商机**。多次对话 = 多个 session，互不共享上下文。

---

## 2. 消息类别（envelope.kind）

| kind | 方向 | 载体 | 幂等键 | 回执 |
|---|---|---|---|---|
| `run` | 平台 → sidecar | `POST /v1/runs` | `attemptId` | `AcceptReceipt` |
| `turn` | sidecar → 平台 | 回调 / SSE | `callbackId` | —（流式） |
| `step_completed` | sidecar → 平台 | 回调 / SSE | `callbackId` | `StepAction` |
| `tool_call` | sidecar → 平台 | 回调 / SSE | `callbackId` | `tool_result` |
| `tool_result` | 平台 → sidecar | `tool_call` 的 HTTP 响应体（回执，非独立回调事件） | — | — |
| `heartbeat` | sidecar → 平台 | 回调事件（POST 到平台 `callback_url`） | — | `HeartbeatReceipt` |
| `heartbeat` | 平台 → sidecar | `POST /v1/runs/{runId}/heartbeat`（sidecar 提供） | — | `HeartbeatReceipt` |
| `settled` | sidecar → 平台 | 回调 / SSE | — | `ack` |
| `audit` | sidecar → 平台 | 回调 | — | `ack` |

### 2.2 事件交付模式（部署配置，默认 callback）

| 模式 | 配置 | 事件投递 | 平台回执 |
|---|---|---|---|
| `callback`（默认） | `platform.callback_url` 必填 | sidecar POST 到平台回调地址，按 `callbackId` 重试/幂等 | 同一 HTTP 响应体返回 |
| `sse`（无回调地址） | `platform.delivery: "sse"`（`callback_url` 可省略） | 事件按单调 `seq` 存 run 事件流，平台经 `GET /v1/runs/{runId}/events?after=<seq>` 拉取（支持 `Last-Event-ID` / `wait` 长轮询；settle 后保留期与 run 历史上限一致） | `tool_call` → `POST /v1/runs/{runId}/tool-result`；`step_completed` → `POST /v1/runs/{runId}/step-action`（皆按 `callbackId` 幂等）；心跳 stop → `POST /v1/runs/{runId}/heartbeat` body `{"command":"stop"}` |

两种模式下信封、事件语义、幂等键与 `settled` 终态规则完全一致；`callback` 默认行为不变。

### 2.3 已声明但当前实现未消费/未填充的字段

| 位置 | 字段 | 现状 |
|---|---|---|
| `Runtime` | `engineVersion` | 保留：sidecar 不消费（仅平台记录；能力面 `version` 由部署配置决定） |
| `Runtime` | `maxTokens` / `maxCost` | 保留：sidecar 不消费，不改变执行上限 |
| `RunRequest.agent` | `id` / `version` | 保留：sidecar 不消费 |
| `RunView` | `leaseUntil` | 保留：当前实现不填（租约真相在平台侧） |
| `RunView` / `step_completed` / `settled` | `usage` | **已实现**：从引擎 JSONL 的 `usage` 字段抽取（`input_tokens`/`inputTokens` 等 snake/camel 兼容）；`step_completed.usage` 为本步、`settled.usage` 与 `RunView.usage` 为 attempt 级累计 |
| `EngineCapability` | `supportsResume` | **已实现**：由引擎配置是否含 `resume_args` 决定（`true` = 可接受 `runtime.agentSessionId` 恢复会话） |
| `RunView` | `startedAt` | **已实现**：attempt 开始时间（RFC3339） |

### 2.1 租户归属与回调路由（**不在 sidecar 职责内**）

- **sidecar 不感知租户**：控制面请求、事件信封、`Runtime` 里都没有租户字段；sidecar 无状态，
  不维护 run/attempt 与客户、商机、租户的映射（这些映射属于平台 DB）。
- **单回调地址**：sidecar → 平台的**全部**事件都投递到部署配置的单一 `platform.callback_url`
  （出站凭据 `platform.callback_token` 也是整个 sidecar 一份）。一个 sidecar 实例只服务一个平台。
- **信封只带执行标识**：`runId` / `attemptId` / `stepRunId` / `sessionId` / `traceId` / `callbackId`。
- **归属与分发在平台 / 调用方**：收到回调后，平台/调用方按 `runId`（或 `traceId`）反查这条执行
  属于哪个租户、哪个任务，再路由到对应处理链路或存储。多租户网关、按租户的鉴权与隔离都由平台侧
  负责，不需要 sidecar 参与。
- **不得由请求体下发回调地址**：sidecar 不从 `RunRequest` / `Runtime` 接受 `callbackUrl` 之类字段
  （否则是 SSRF 与凭据外传）；多平台共用一个 sidecar 池不在本契约支持范围内，应各部署实例或由平台
  网关统一收口。

---

## 3. 流式事件（`events.schema.json`）

| 事件 | 关键字段 | 语义 |
|---|---|---|
| `turn` | `text`、`stopReason`、`engine`、`agentSessionId`、`display` | 文本增量。**粒度由引擎 parser 决定，客户端不得假设逐字**（pi 逐字 / codex 整段）。`agentSessionId` 出现即要求平台持久化会话映射。 |
| `step_completed` | `status`（`submitted` / `missing_output`）、`output`、`usage` | 一步结束。`missing_output` = 引擎结束了但没交付合法输出，由平台裁决。 |
| `tool_call` | `toolName`、`args`、`callbackId` | 请求平台执行工具。**工具在平台侧执行**；`args` 不得携带或覆盖执行标识、不得指定回调地址。 |
| `tool_result` | `result` 或 `error{retryable}` | 平台回执。可修正错误用 **HTTP 200** 携带 `error`，引擎修正后发起**新逻辑调用**（换新 `callbackId`），不是整轮重跑。 |
| `heartbeat` | `runId`、`attemptId` | 保活。租期由平台持有，sidecar 只能申请续租。 |
| `settled` | `runtimeStatus`（`completed`/`failed`/`cancelled`/`suspended`）、`usage` | 执行单元收尾。**引擎进程与会话锁清理完成后才发**。 |

> 文本增量粒度：sidecar 可按部署配置在时间窗口内**合并**连续 `turn` 文本增量（默认关闭）；客户端本就不得假设逐字粒度，合并后内容与顺序不变。

### `display` 的两个值

| 值 | 行为 |
|---|---|
| `none`（默认） | 平台只转发工具事件与结构化结果 |
| `provisional` | 允许把本步引擎可见正文作为**临时文本**转发给用户看；**完整结果仍以平台接收到的步骤输出为准** |

---

## 4. 状态机

```
run:     pending → dispatching → running → settling → settled
attempt: pending → running → settled | failed | cancelled | suspended
step:    pending → running → submitted | missing_output | failed
tool:    requested → dispatched → succeeded | failed | corrected(retryable)
```

`suspended` 表示平台已登记等待条件：sidecar 已清理并释放会话锁，run 保持可恢复。

> 实现说明：`RunView.status` 使用契约枚举 `dispatching / running / settling / waiting /
> succeeded / failed / cancelled`；sidecar 当前可省略 `settling`（由 `running` 直接到终态），
> `waiting` 对应 settle 的 `suspended`（可恢复）。

---

## 5. 错误码

| 码 | HTTP | 语义 | 调用方动作 |
|---|---|---|---|
| `UNAUTHORIZED` | 401 | 服务身份校验失败 | 停止执行 |
| `FORBIDDEN` | 403 | 授权失败（含尝试执行被禁动作） | 停止执行 |
| `IDEMPOTENCY_CONFLICT` | 409 | 同一幂等键收到不同请求体 | 停止，按新键重派 |
| `NOT_FOUND` | 404 | run / attempt 不存在（或指定 `attemptId` 与当前不匹配） | 按新 attempt 重派 |
| `STALE_ATTEMPT` | 409 | 执行已失效 | 收尾并回报 `settled` |
| `STALE_SESSION` | 409 | 会话锁被他人持有 | 收尾 |
| `SESSION_HISTORY_UNAVAILABLE` | —（`settled.error.code`） | 续跑时平台下发了 `runtime.agentSessionId`，但会话目录缺匹配的历史记录（`sessions/<sessionId>/session.json`） | 平台据已保存的 step 输入与 revision 决定改用全新上下文重派 |
| `UNSUPPORTED_VERSION` | 422 | 协议版本不支持 | 换兼容实例重试 |
| `INVALID_PAYLOAD` | 422 | 信封或消息结构无效 | 停止，按协议错误处理 |
| `AGENT_OUTPUT_INVALID` | —（`settled.error.code`） | 引擎输出不合法（JSONL 解析失败 / 未给出结束标志 / 读输出失败） | 平台裁决重试或失败 |
| `STEP_NEXT_UNSUPPORTED` | 422 | 平台回 `next` 但没带下一步定义 | 停止（平台补定义后重派） |
| `STEP_RETRY_MISSING_STEP` | 422 | 平台回 `retry` 但没带步骤定义 | 停止（平台补定义后重派） |
| `STEP_RUN_ID_REUSED` | 422 | 下一步复用了旧 `stepRunId` | 停止（平台换新 id 后重派） |
| `STEP_SPEC_INVALID` | 422 | 下一步定义不符合 `StepSpec` | 停止（平台修定义后重派） |
| `TOOL_RETRYABLE` | 200 | 工具可修正错误 | 修正后新逻辑调用 |
| `TOO_MANY_RUNS` | 429 | 并发配额已满（`/v1/admin/limits`） | 带 `Retry-After` 重试 |
| 限流 / 上游 | 429 / 5xx | 暂时不可用 | **在截止时间内有界退避**，沿用同一 `callbackId` 与请求体；已发出但结果未知的写调用优先**重放取回回执** |
| `WORKDIR_FAILED` / `SESSION_DIR_FAILED` / `SESSION_LOCK_FAILED` | 500 | sidecar 准备目录或会话锁失败 | 按基础设施错误处理，可重派 |

### 5.1 `settled.error.code` 运行期错误码（sidecar 实现会发出的）

| 码 | 语义 | 平台动作 |
|---|---|---|
| `TIMEOUT` | 超出 `Runtime.deadlineAt` / `budgetSeconds` / 超时上限 | 平台裁决重试或失败 |
| `AGENT_EXIT_NONZERO` | 引擎非零退出（消息含退出码与 stderr 尾部） | 平台裁决重试或失败 |
| `AGENT_OUTPUT_INVALID` | 引擎输出不合法 / 未给出结束标志 | 平台裁决重试或失败 |
| `ENGINE_SPAWN_FAILED` / `ENGINE_EXIT_UNKNOWN` | 引擎拉起失败 / 无法确认退出状态 | 平台裁决 |
| `ENGINE_TOOL_BRIDGE_FAILED` | `tool_bridge=stdin` 回注 tool_result 失败 | 平台裁决 |
| `UNKNOWN_PARSER` | 引擎配置的 parser 不存在 | 修配置后重派 |
| `TOOL_NOT_DECLARED` / `TOOL_ARGS_FORBIDDEN` | 工具不在本步声明内 / 入参携带执行标识或回调地址 | 平台裁决 |
| `PLATFORM_UNREACHABLE` | 回调平台失败（重试耗尽或 4xx）；含 `step_completed` 未拿到回执时 **fail-closed**（不得按 `finish` 谎报完成） | 平台排查后重派 |
| `STEP_FAILED` | 平台裁决该步骤失败（`StepAction.action=fail`） | 平台裁决 |
| `SESSION_HISTORY_UNAVAILABLE` | 续跑下发 `agentSessionId` 但会话目录无匹配历史 | 平台决定是否用全新上下文重派 |
| `STEP_NEXT_UNSUPPORTED` / `STEP_RETRY_MISSING_STEP` / `STEP_SPEC_INVALID` / `STEP_RUN_ID_REUSED` | 平台回执里的下一步定义缺失或不合法 | 平台补正后重派 |

---

## 6. 恢复与重放

| 层级 | 场景 | 语义 |
|---|---|---|
| attempt 级 | 进程中断 | 平台持久化 attempt/租约/首步/派发意图；按平台记录恢复。下一步已提交 → 从该步开始；当前步只提交过若干批次 → 从该步**最新已接收 revision** 开始。创建**新 `attemptId`、新 `stepRunId`、新模型令牌**，已确认的步骤无需重跑。**revision 是平台侧日志概念**：sidecar 无 revision 状态，平台按最新已接收 revision 组好下一步/输入后重派新 attempt（`next` 步骤或新首步），sidecar 只执行平台给的 `step`。续跑时平台把持久化的引擎会话绑定作为可选字段 `runtime.agentSessionId` 下发，sidecar 按引擎配置的 `resume_args` / 环境变量 `AGENT_SIDECAR_AGENT_SESSION_ID` 注入引擎（首次执行不发）；若会话目录缺少匹配的历史记录（`session.json`），sidecar 以 `settled{failed, error.code=SESSION_HISTORY_UNAVAILABLE}` 上报，由平台决定是否改用全新上下文重派。 |
| callback 级 | 响应丢失 | 同一步完成回执丢失 → **重送原 `callbackId`**，平台重放已提交的决定。 |
| session 级 | 会话不可用 | `sessionId` 跨步共用 → 恢复时必须能访问原会话目录（共享 `work_root` 的 `sessions/<sessionId>/`）。分配新副本需共享会话存储 + 跨副本互斥，或先证明原执行已退出再转移归属。**跨副本互斥**：sidecar 在共享 `work_root` 的 `.session_locks/` 上以 OS 文件锁（flock/LockFileEx）保证同一 `sessionId` 同时只有一个活跃 attempt；抢锁失败返回 `409 STALE_SESSION`；终态/`suspend`/取消先释放锁再发 `settled`；进程崩溃时锁随文件描述符关闭自动释放。历史缺失时上报 `SESSION_HISTORY_UNAVAILABLE`，由平台据已保存的步骤输入与 revision 决定是否允许用全新上下文恢复。 |

---

## 7. 引擎与解析

| parser | 适用 | 增量粒度 | 会话 id 位置 |
|---|---|---|---|
| `pi` | `pi --print --mode json` | **token 级** | 首条 `session.id` |
| `codex` | `codex exec --json` | **整段** | 首条 `thread.started.thread_id` |
| `raw_text` | 纯文本输出（EOF 即结束，无结构化输出 → `missing_output`） | 每行一段 | 不适用 |
| `generic` / `jsonl` | 通用 stream-json 形态（claude/cursor/gemini 等，容忍未知事件） | 由事件决定 | 可选 `session_id`/`sessionId`/`thread_id` |

> **codex 必须加绕过审批参数**，否则任何 MCP 工具调用都会失败
> （`MCP tool call requires approval, but approval policy is never`）。
> 安全性由外层容器/沙箱保证——**sidecar 应运行在隔离环境中**。

### 模型配置来源（两模式兼容）

引擎配置 `model_source` 可选 `engine` / `platform`；缺省按是否存在注入通道
（`model_env` 或 `{{modelId}}`/`{{baseUrl}}` 占位符）自动推断：

| 模式 | 语义 | 注入 |
|---|---|---|
| `platform` | 企业集中管理：平台在 `runtime.modelId/baseUrl/modelToken` 实时下发 | `model_env` 映射环境变量；`{{modelId}}`/`{{baseUrl}}` 渲染进 argv；**令牌只进环境变量**（无 argv 占位符，不落盘/不写日志/不进回调负载） |
| `engine` | 引擎 CLI 自配（v1 行为） | 不注入任何平台模型字段；平台下发的模型字段被忽略 |

- `GET /v1/capabilities` 的 `engines[].modelSource` 如实自描述（`engine` / `platform`）。
- 配置矛盾启动期 fail-fast：`platform` 但无注入通道，或 `engine` 却配了 `model_env`/模型占位符。
- v1 平台不发模型字段：`platform` 模式下缺失的映射字段跳过不注入（行为同从前）。

### 引擎工具结果回注（可选，部署方配置）

引擎配置 `"tool_bridge": "stdin"` 时，sidecar 保持引擎子进程 stdin 管道；每次 `tool_call`
收到平台回执（`tool_result`）后，向引擎 stdin 写**一行 JSON**：

```json
{"type":"tool_result","toolName":"<工具名>","callbackId":"<本次 tool_call 的 callbackId>","result":{...}}
```

回执带 `error` 时该对象含 `"error"` 而非 `"result"`。引擎读到该行后按自己的工具循环继续
输出，最终以正常结束标志退出。不配置 `tool_bridge` 时 stdin 为 null（既有行为）。

### 引擎 MCP 工具桥（`tool_bridge: "mcp"`，可选）

引擎配置 `"tool_bridge": "mcp"` 时，sidecar 为每次 attempt 生成临时 MCP stdio server
（`runs/<runId>/mcp.json` 指向 `agent-sidecar mcp-bridge`），通过 `{{mcpConfig}}` 占位符
交给引擎（如 pi `--mcp-config {{mcpConfig}}`）加载：

- 暴露本步 `step.tools`（按 ToolSpec 的 name/description/inputSchema）与保留工具
  `complete_step`（`inputSchema = step.outputSchema`）；
- 引擎调用平台工具 → 父 sidecar 走现有 `tool_call` 回调契约，平台回执的 `result`/`error`
  作为 MCP 工具结果（`isError`）返回引擎；
- 引擎调用 `complete_step` → 父 sidecar 发 `step_completed{submitted, output}` 交平台裁决；
  回执投递失败同样 fail-closed（`PLATFORM_UNREACHABLE`）。

### 引擎三块目录（sidecar 本地布局）

`--work-root` 下三块分离：`sessions/<sessionId>/`（会话，跨 run 复用）、
`runs/<runId>/code/`（引擎 cwd）、`runs/<runId>/artifacts/`（产物）；存留记录 `runs/<runId>/run.json`。
引擎通过 `AGENT_SIDECAR_CODE_DIR` / `AGENT_SIDECAR_ARTIFACT_DIR` / `AGENT_SIDECAR_SESSION_DIR`
读取路径（id 进目录名前做 %XX 安全编码）。

### 引擎会话恢复（续跑，可选）

平台重派新 attempt 时可在 `runtime.agentSessionId` 下发已持久化的引擎会话绑定（可选字段）。
引擎配置 `resume_args`（如 `["--session-id", "{{agentSessionId}}"]`）仅在平台下发该字段时
追加到 argv，同时注入环境变量 `AGENT_SIDECAR_AGENT_SESSION_ID`；平台不下发时行为与首次执行一致。

---

## 8. 信任等级（AI 面契约）

| 等级 | 含义 |
|---|---|
| `read` | 只读取数据，不改变系统状态 |
| `act` | 改变系统状态，但可回滚 |
| `submit` | 产生外部可见/不可逆的结果 |

- 工具声明 `minTrust`；目录按**会话信任度**过滤；执行时**二次校验**；**并把信任等级告知 agent**。
- **权威动作不属于任何档位——它们根本不在工具目录里**（而不是「在目录里但挂高档位」）。前者可静态审计。

---

## 9. 变更约定

| 变更类型 | 要求 |
|---|---|
| 新增可选字段 | 允许，`protocolVersion` 不变 |
| 新增枚举值 | 允许，但消费方须容忍未知值 |
| 删改字段 / 改语义 / 改必填 | **破坏性变更** → `protocolVersion` +1，并同步 `CHANGELOG.md` 与各语言 SDK 版本 |
| schema 子集变更 | 需同步 `Capabilities.schemaKeywords`，平台在发布期据此拒绝越界 schema |
