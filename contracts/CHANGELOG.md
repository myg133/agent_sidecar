# L1 运行时协议契约 · 变更记录

本文件记录**契约正文的破坏性变更**。新增可选字段与新增枚举值不记在此（见 `spec/events.md` §9 变更约定）。

## v2 — 2026-12-13

`protocolVersion = 2`。**模型接入点与凭据归平台管**：平台下发 `runtime.baseUrl` 与
短期 `runtime.modelToken`，sidecar 按引擎配置注入给引擎进程——外部 agent 用平台的
接入点与凭据跑这一步，而不是自带模型配置。

### 破坏性变更

1. **`runtime.modelToken` 的语义变更**：v1 写的是「不得回传给 agent」，v2 改为
   「可以按引擎配置注入给**引擎进程的环境变量**」。其余约束不变：只在内存持有、
   不得落盘、不得进日志、不得出现在回调负载里。
   —— 令牌由平台签发并绑定 runId/attemptId/modelId/baseUrl 与有效期，
   平台侧凭据（厂商 key）**不下发**给 sidecar。

### 新增字段（可选）

2. **`runtime.baseUrl`**：模型接入点（OpenAI 兼容基址）。平台下发，sidecar 不得
   自行选择或改写。
3. **`runtime.agentSessionId`**：平台持久化的引擎会话绑定（续跑时下发）。sidecar 按
   引擎配置的 `resume_args` / 环境变量 `AGENT_SIDECAR_AGENT_SESSION_ID` 注入引擎；
   首次执行不发。非破坏性可选字段，不改 `protocolVersion`。
4. **`Capabilities.engines[].modelSource`**：该引擎的模型配置来源模式（`engine` = CLI 自配；
   `platform` = 平台运行时下发，按 `model_env` / `{{modelId}}`/`{{baseUrl}}` 注入）。
   可选能力自描述字段；缺省视为 `engine`（v1 行为），用于平台识别两种兼容模式。

### 兼容性

- sidecar 同时受理 v1 与 v2（`/v1/capabilities` 的 `protocolVersions` 广告两者）：
  旧平台不发那两个字段，行为与从前一致。
- **平台侧必须先协商再发新字段**：v1 的 schema 对 `runtime` 是
  `additionalProperties: false`，严格校验的实现会拒 `baseUrl`。

## v1 — 2026-12-11

首个版本。`protocolVersion = 1`。

### 内容

| 文件 | 内容 |
|---|---|
| `spec/envelope.schema.json` | 公共信封 + 共享 `$defs`：`Id` / `Runtime` / `Error` / `Usage` / `SchemaSubset` / `ReservedToolName` |
| `spec/events.schema.json` | 流式事件 6 类：`turn` / `step_completed` / `tool_call` / `tool_result` / `heartbeat` / `settled`；附 `HeartbeatReceipt` |
| `spec/tool.schema.json` | AI 面工具契约 `ToolSpec`、信任等级 `TrustLevel`（`read`/`act`/`submit`）、工具目录 `ToolCatalog` |
| `spec/step.schema.json` | AI 面 `StepSpec` / `StepOutcome` / `StepAction`（`next`/`retry`/`finish`/`fail`/`suspend`） |
| `spec/audit.schema.json` | 审计事件 `AuditEvent` / `AuditEventList` |
| `spec/openapi.yaml` | 控制面 HTTP 端点（OpenAPI 3.1.0）：受理、查询、回调、心跳、取消、能力自描述 + 运维管理面 |

### 关键决议（随 v1 冻结）

1. **状态在平台侧**：sidecar 无状态，业务状态（run/attempt/step/租约/幂等/会话映射）全部由平台落库。
2. **会话映射存平台侧**：sidecar 不持业务会话真相；`agentSessionId` 由平台持久化为 binding。
3. **租约由平台持有**：sidecar 只能申请续租；租约过期 = 失业务写权，不是判死。
4. **工具在平台侧执行**：sidecar 只负责把「我要调 tool X、参数 Y」转成一次合规、幂等、租约内的平台调用；agent 不持内部令牌、不直连业务 API。
5. **双粒度**：`stepRunId` = 恢复单位（每步换新），`sessionId` = 上下文单位（跨步共用），`attemptId` = 执行单位（重送沿用、续跑换新）。
6. **权威动作不在工具目录里**：不靠高档位拦截，靠目录缺失。
7. **schema 子集白名单**：仅允许 `type/properties/required/additionalProperties/items/minItems/maxItems/description/minimum/maximum/minLength/maxLength/enum`；发布期拒绝，不运行期才炸。
8. **FDE 会话语义**：一次对话 = 一个 session，归属客户 + 商机。

### 修正记录（v1 发布前）

| 日期 | 修正 | 发现方式 |
|---|---|---|
| 2026-12-11 | `TurnEvent` / `HeartbeatEvent` / `SettledEvent` 三个分支补声明 `callbackId`；`HeartbeatEvent` 补 `stepRunId` / `sessionId` | **S1 一致性套件抓到**：这三个分支的 `additionalProperties:false` 会把 sidecar 实际发出的 `callbackId` 判为非法字段 |
| 2026-12-11 | `ToolResultEvent` 补声明 `sessionId`；注明它走 `tool_call` 的 HTTP 响应体（平台 → sidecar 方向） | 同上 |
| 2026-12-11 | `Runtime.deadlineAt` / `HeartbeatReceipt.leaseUntil` 补 `pattern`（UTC RFC3339 秒精度） | **S1 负例抓到**：`format: date-time` 在多数工具链里只是**注解**、不被强制（jsonschema 默认不校验 `format`，且需额外装 `rfc3339-validator` 才有 `date-time` 检查器），`"not-a-time"` 能混过 |
| 2026-12-11 | `RunView` 补可选字段 `pid`（integer，0..4294967295）；`Capabilities.protocolVersions` 的项与 `Limits` 三个整数补上下界 | **S3 契约代码生成**暴露：无界 integer 生成不出稳定 Rust 类型，补上下界后生成 `u32`；`pid` 是排查孤儿进程必需的观测字段 |
| 2026-12-11 | 新增 `$defs/SchemaDocument`（不透明 JSON，`x-rust-type: serde_json::Value`）；`ToolSpec.inputSchema` / `ToolSpec.outputSchema` / `StepSpec.inputSchema` / `StepSpec.outputSchema` 四个用法点由 `SchemaSubset` 改为 `SchemaDocument`（`SchemaSubset` 保留为「子集规则」定义，仍照常生成） | **S3 契约代码生成**暴露：用户提供的 schema 文档是**不透明 JSON**，强生成固定结构会让 SDK 侧无法表达；「必须落在子集内」改由**发布期**校验器把关（`validate.py` + `Capabilities.schemaKeywords`），运行期不再强校验结构 |
| 2026-12-11 | `events.schema.json` 补 `x-rust-name: CallbackEvent`（生成器注解，不影响线格式） | S3 生成器需要稳定的 Rust 类型名，不从文件名/标题推断 |

| 2026-12-11 | `StepAction` 明确：**`next`/`retry` 必须带 `step`**（缺定义显式失败，不得当 `finish` 收尾）；人读版错误码表补 `STEP_NEXT_UNSUPPORTED` / `STEP_RETRY_MISSING_STEP` / `STEP_RUN_ID_REUSED` / `STEP_SPEC_INVALID` | **多步推进落地时暴露**：schema 里 `step` 不是必填 → `{"action":"next"}` 是合法消息却推不动；两个实现可以各行其是（一个失败、一个忽略）——正是「可平替」要防的分叉。schema 表达不了条件必填（生成器也不支持 `if/then`），故用描述 + 错误码表写死语义 |
> 结论：**sidecar → 平台的每一条消息都是逻辑回调，都带幂等键**；契约必须与之对齐。
> 另：**关键约束不能只写在 `format` 里**——要可强制就得给 `pattern`。

### 已知待补（不阻塞 v1）

- 信任等级的 FDE 具体档位映射（§7.2 #13）——`ToolSpec.minTrust` 字段已就位，枚举值待业务确认。
- Rust 侧类型生成器选型（`typify` vs `openapi-generator`）——不影响契约本身。
