# agent-sidecar

**L1 运行时协议 + Rust 参考实现** —— 让 agent / Bot 以「无状态 sidecar」的方式嵌入既有系统。

- 状态在**平台侧**（run / attempt / step / 租约 / 幂等 / 会话映射）
- sidecar **无状态**，只负责进程管理、流式转发、工具调用回路
- **契约先行**：`contracts/spec/**` 是唯一真值，Rust 类型由它生成
- **多实现可平替**：同一套一致性用例对任何实现都必须为绿

```
agent-sidecar/
├── contracts/            # ★ 契约（真值）
│   ├── spec/             #   JSON Schema + OpenAPI 3.1 + 人读版事件表
│   ├── tools/            #   validate.py（校验）· gen-rust.py（生成）· gen-manifest.py（pin）
│   └── manifest.json     #   逐文件 sha256 —— 下游 pin 本契约的凭据
├── crates/               # Rust 实现
│   ├── contracts/        #   生成物 generated.rs + 手写桥 lib.rs
│   ├── core/             #   纯逻辑：时间/标识/引擎抽象/平台 HTTP 客户端
│   ├── engine/           #   pi · codex 两种 JSONL parser
│   ├── lifecycle/        #   工作目录隔离 / KillAll / 孤儿回收
│   ├── server/           #   axum 控制面 + 引擎驱动
│   └── agent-sidecar/    #   二进制
└── conformance/          # 一致性套件（黑盒，跨语言）
```

---

## 快速开始

```bash
# 构建
cargo build --release

# 单测
cargo test

# 契约校验 + 生成物一致性（CI 门禁）
python contracts/tools/validate.py
python contracts/tools/gen-rust.py --check

# 一致性套件（默认测本仓的 Rust 实现）
python conformance/run.py
python conformance/run.py -k lifecycle        # 只跑某一组
FDE_SIDECAR=python python conformance/run.py # 改测 Python 参考实现
```

启动：

```bash
target/release/agent-sidecar --config <engine-config.json> [--host 127.0.0.1] [--port 0] [--work-root <dir>] [--gc-older-than-hours <h>]
# 打印：sidecar listening on http://127.0.0.1:9100
# 容器 / K8s 部署用 --host 0.0.0.0（默认只绑本机）
```

引擎配置（平台下发或版本化共享配置）：

```json
{
  "platform": { "callback_url": "http://127.0.0.1:8000/internal/callbacks" },
  "engines": {
    "fake": { "command": ["python", "fake_agent.py", "--mode", "normal"], "parser": "pi" }
  }
}
```

**模型配置（v2 起）**——平台下发 `runtime.baseUrl` 与短期 `runtime.modelToken`，
sidecar 按下面的映射注入给**引擎进程的环境变量**（令牌只在子进程内存里）：

```json
{
  "engines": {
    "pi": {
      "command": ["pi", "--print", "--mode", "json"],
      "parser": "pi",
      "model_env": {
        "model": "PI_MODEL",
        "base_url": "PI_BASE_URL",
        "token": "PI_API_KEY"
      }
    }
  }
}
```

不配 `model_env` → 引擎用自己那份模型配置（v1 行为）。变量名由部署方定——
pi 与 codex 认的名字不一样。**厂商 key 不下发**：平台只给短期令牌，令牌由平台
自管的模型网关验签（见契约 CHANGELOG v2）。

- **`pi` 多轮会话推荐配置**（去掉 `--no-session`，让引擎把会话存到共享会话目录）：
  ```json
  {
    "command": ["pi", "-p", "--mode", "json", "--approve",
                "--session-dir", "{{sessionDir}}", "{{instruction}}"],
    "resume_args": ["--session-id", "{{agentSessionId}}"],
    "parser": "pi"
  }
  ```
  首次运行 pi 生成并上报 `session.id`（平台持久化为 `runtime.agentSessionId`），后续 run 由
  `resume_args` 注入 `--session-id` 恢复同一会话；`--session-dir` 指向共享的
  `sessions/<sessionId>/`（跨 run 复用）。若平台不下发 `agentSessionId`，sidecar 每次启动的是新引擎上下文。
- **可选 turn 文本合并**：`platform.stream_coalesce_ms`（默认 `0` 关闭）与
  `platform.stream_coalesce_max_bytes`（默认 `4096`）；开启后在窗口内合并连续 `turn` 文本增量
  （保持信封字段与顺序；契约本就要求客户端不得假设逐字粒度），降低本地平台回调/写库次数。
- **模型配置两种模式兼容**（企业集中管理 ↔ 引擎 CLI 自配）：
- 引擎配置可选 `"model_source": "platform" | "engine"`；缺省按是否存在注入通道
  （`model_env` 或 `{{modelId}}`/`{{baseUrl}}` 占位符）自动推断：
  - `platform`（企业集中管理）：平台在 `runtime.modelId / baseUrl / modelToken` 实时下发；
    sidecar 按 `model_env` 注入环境变量，并把 `{{modelId}}`/`{{baseUrl}}` 渲染进 argv。
    **令牌只允许进环境变量**（没有 `{{modelToken}}` 占位符）：不落盘、不写日志、不进回调负载。
  - `engine`（CLI 自配）：sidecar 不注入任何平台模型字段（v1 行为），平台下发的模型字段被忽略。
- `GET /v1/capabilities` 的 `engines[].modelSource` 如实自描述当前模式；`platform` 却没有任何注入
  通道、或 `engine` 却配了 `model_env`/模型占位符 → **启动期 fail-fast**（配置错误不静默降级）。

---

## 通用能力（可选）

- **控制面鉴权**：配置 `auth.bearer_tokens` 后，除 `/healthz` 外 `/v1/*`（含 `/v1/admin/*`）要求
  `Authorization: Bearer <token>`；常量时间比较，返回 401 `UNAUTHORIZED`；不配置时保持本地/测试默认不鉴权。
- **出站回调鉴权**：配置 `platform.callback_token` 后，sidecar → 平台的每个回调都带
  `Authorization: Bearer <token>`（不配置则不带）；用于平台侧验证 sidecar 身份。
- **HTTPS 回调**：`cargo build --release --features tls` 启用可选 `ureq + rustls` 回调客户端，
  支持 `https://` 平台回调；默认构建仍为手写 `http://` 最小客户端，不增加默认依赖。
  私有 CA 场景可配 `platform.callback_ca_cert`（PEM 根证书路径，仅 `tls` feature 下生效）。
- **并发/超时限额**：`/v1/admin/limits` 的 `concurrencyTotal`、`concurrencyPerEngine`、
  `timeoutSeconds` 现在**真正参与调度**——超并发返回 `429 TOO_MANY_RUNS` + `Retry-After: 1`；
  timeout 作为 attempt 的截止/预算上限。默认 8/4/600 不改变既有行为。
- **回调重试**：5xx / 429 / 网络错误用**同一请求体与同一 `callbackId`** 有界退避重试
  （4 次；429/5xx 若带 `Retry-After` 则按它退避，封顶 5s）；其余 4xx 立即判投递失败，不重试也不伪装成回执。
  `step_completed` 回调拿不到回执（投递失败/非 2xx）时 **fail-closed**：收尾为
  `failed{PLATFORM_UNREACHABLE}`，绝不按 `finish` 谎报完成（2xx 但无 `stepAction` 仍保留旧平台 `finish` 兼容语义）。
- **事件交付模式**（默认 `callback`，可选 `sse`）：
  - `platform.delivery: "callback"`（默认）：需 `platform.callback_url`，sidecar 回调平台（既有行为）；
  - `platform.delivery: "sse"`（无回调地址）：不向平台 POST 回调；事件按 `seq` 存入 run 事件流，
    平台长轮询 `GET /v1/runs/{runId}/events?after=<seq>`（支持 `Last-Event-ID` 断线续传 / `wait` 毫秒），
    `tool_call` / `step_completed` 分别经 `POST /v1/runs/{runId}/tool-result` 与
    `POST /v1/runs/{runId}/step-action` 按 `callbackId` 幂等回执；心跳 stop 由
    `POST /v1/runs/{runId}/heartbeat` body `{"command":"stop"}` 下发。
    两种模式信封、幂等与终态语义一致；未启用 SSE 模式时相关端点为 404。
- **目录布局**（`--work-root <dir>`，三块分离）：
  ```
  <work_root>/
    sessions/<sessionId>/     # 会话目录：跨 run 复用（续跑依赖；需共享 POSIX 存储）
    runs/<runId>/
      code/                   # 引擎 cwd（代码 / 临时文件）
      artifacts/              # 产物目录
      run.json                # 存活记录（崩溃后孤儿回收）
    .session_locks/           # 跨副本会话锁（OS 文件锁，进程退出自动释放）
  ```
  引擎通过环境变量拿到三块目录：`AGENT_SIDECAR_CODE_DIR` / `AGENT_SIDECAR_ARTIFACT_DIR` /
  `AGENT_SIDECAR_SESSION_DIR`（cwd 指向 `code/`）；会话 id 与 run id 进目录名前会做安全编码防路径穿越。
- **跨副本会话锁**：同一 `sessionId` 同时只允许一个活跃 attempt（共享 `work_root` 上的
  `flock`/`LockFileEx`，`.session_locks/`）；冲突返回 `409 STALE_SESSION`；终态/`suspend`/取消
  先释放锁再发 `settled`，进程崩溃时锁随 fd 关闭自动释放。
- **用量与清理**：
  - 引擎 JSONL 里的 `usage`（codex `turn.completed.usage`、pi `message_end.usage` 等）会被抽取：
    `step_completed.usage`（本步）、`settled.usage` 与 `GET /v1/runs/{id}.usage`（attempt 级累计）；
  - `--gc-older-than-hours <h>`（默认关闭）：启动时清理超过阈值且无 `run.json` 的
    `runs/<runId>/` 目录，避免 run 目录无限堆积（不误删带存活记录的目录；`sessions/` 不动）；
  - 孤儿回收带 **PID 复用防护**：Linux 下记录并用 `/proc/<pid>/stat` 的 starttime 校验，
    标记不匹配说明 PID 已被复用，不再误杀无关进程。
- **可观测性**：
  - `/metrics`（Prometheus 文本格式）：`sidecar_runs_active`、`sidecar_runs_settled_total{status}`、
    `sidecar_callbacks_total{outcome}`（进程内计数，不跨重启持久化；受 `auth.bearer_tokens` 保护）；
  - **结构化日志**：`tracing` 输出到 stderr，默认 `agent_sidecar_server=info,warn`，可用 `RUST_LOG` 覆盖；
    只记录生命周期（受理 / 取代 / 收敛 / 退出 / 回调失败），不记录事件正文、令牌与 instruction。
- **万用引擎配置**：
  - command 参数支持占位符 `{{instruction}}`、`{{input}}`、`{{stepRunId}}`、`{{sessionId}}`、
    `{{sessionDir}}`（会话目录路径；续跑/多轮会话引擎用）、`{{mcpConfig}}`（MCP 工具桥配置路径，
    `tool_bridge=mcp` 时生成），以及 platform 模式的 `{{modelId}}`/`{{baseUrl}}`；
  - 或配置 `"instruction_arg": true` 将 instruction 追加为最后参数；
  - 引擎可通过环境变量 `AGENT_SIDECAR_INSTRUCTION` 等读取当前步骤上下文；
  - 默认 `stdin=null`；新增 `generic`（别名 `jsonl`）parser 面向常见 stream-json 引擎（claude/cursor/gemini 等），
    原有 `pi`/`codex` 严格 parser 保留；
  - 可选 `"tool_bridge": "stdin"`：保持引擎 stdin 管道，每次 `tool_call` 收到平台回执后
    向引擎 stdin 写一行 JSON `{"type":"tool_result","toolName":...,"callbackId":...,"result"|"error":...}`
    （引擎据此继续执行；不配置则保持 `stdin=null` 的既有行为）；
  - 可选 `"resume_args": ["--session-id", "{{agentSessionId}}"]`：续跑时平台在
    `runtime.agentSessionId` 下发持久化的引擎会话绑定，sidecar 才追加这些参数并注入
    环境变量 `AGENT_SIDECAR_AGENT_SESSION_ID`，让引擎恢复到原会话（首次执行不追加）；
  - 多引擎示例见 [`examples/config.multi-engine.json`](examples/config.multi-engine.json)，
    鉴权示例见 [`examples/config.auth.json`](examples/config.auth.json)。
- **MCP 工具桥（`tool_bridge: "mcp"`，可选）**：为引擎注入一个临时 MCP stdio server
  （`agent-sidecar mcp-bridge`），把本步 `step.tools` 与保留工具 `complete_step`
  （`inputSchema = outputSchema`）以 MCP 工具暴露给引擎；pi 用 `--mcp-config {{mcpConfig}}` 加载
  （建议同时加 `--no-builtin-tools` 避免策略外内建工具）：
  - 引擎经 MCP 调用平台工具 → 走**现有 `tool_call` 回调契约**（不新增通道），平台回执的
    `result`/`error` 经 MCP 工具结果（`isError`）返回引擎；
  - 引擎经 MCP 调用 `complete_step` → sidecar 发 `step_completed{submitted, output}` 交平台裁决
    （与普通路径同样 fail-closed）；
  - 每次 attempt 在 `runs/<runId>/mcp.json` 生成配置，回执端点只监听 `127.0.0.1` 随机端口 +
    随机令牌；未启用时完全走既有 `parser` / `tool_bridge: "stdin"` 路径。
  - 真实 pi 推荐配置（平台工具 + 多轮会话 + 模型集中下发）：
    ```json
    {
      "command": ["pi", "-p", "--mode", "json", "--approve", "--no-builtin-tools",
                  "--mcp-config", "{{mcpConfig}}", "--session-dir", "{{sessionDir}}", "{{instruction}}"],
      "parser": "pi",
      "tool_bridge": "mcp",
      "resume_args": ["--session-id", "{{agentSessionId}}"]
    }
    ```

---

## 协议（L1）

| 面 | 方向 | 载体 |
|---|---|---|
| 受理 | 平台 → sidecar | `POST /v1/runs` → 202 |
| 回调 | sidecar → platform | 事件 POST 到平台配置的 `platform.callback_url`（路径约定见契约 `postCallback`）；平台回执走同一 HTTP 响应体 |
| 心跳 | sidecar → platform | `POST /v1/runs/{runId}/heartbeat` |
| 取消 | platform → sidecar | `POST /v1/runs/{runId}/cancel` |
| 能力自描述 | platform → sidecar | `GET /v1/capabilities` |
| 运维面 | — | `/v1/admin/*`（不对外承诺版本） |

信封字段：`protocolVersion` · `kind` · `runId` · `attemptId` · `stepRunId` · `sessionId` · `traceId` · `callbackId` · `runtime` · `payload`

三条核心不变量：

1. **受理幂等**：`attemptId` 是受理幂等键——同键同体返回原回执，同键异体 409。
2. **回调幂等**：`callbackId` 是逻辑回调幂等键——重送沿用原 id 与原请求体。
3. **工具在平台侧执行**：sidecar 只把「我要调 tool X、参数 Y」转成一次合规调用；agent **不持内部令牌、不直连业务 API**。

---

## 契约 → 代码生成

`contracts/spec/**` 是唯一真值，Rust 类型由 `contracts/tools/gen-rust.py` 生成到
`crates/contracts/src/generated.rs`（带 `DO NOT EDIT` 头）。CI 用 `--check` 检测漂移。

生成物**过一遍 `rustfmt`**（与 `cargo fmt --check` 同一形态）——否则「格式门禁」与「漂移门禁」
会互相打架：一个说「要重排」，一个说「和提交的不一样」。
Rust 工具链版本在 CI 里钉死为 **1.96.0**：rustfmt 版本漂移会让 `--check` 误报漂移。

生成器覆盖：跨文件 `$ref` · OpenAPI 内部引用 · object/array/enum/const · 递归引用自动装箱 · Rust 关键字转义（`r#type`）· `x-rust-type`（不透明 JSON 文档）。

**根级 `oneOf` 不生成 Rust `enum`**——事件是判别联合但**线格式是扁平对象**，生成为 `untagged` 枚举会在反序列化时静默选错分支；因此生成**扁平结构**（属性取各分支并集、必填取各分支交集），分支由 `kind` 判别。

---

## 一致性套件

**黑盒**：只通过 HTTP 与被测实现交互，不碰内部结构。任何语言实现了 L1 就能跑同一套用例。

- `fake_agent.py` —— 假 agent，5 种模式（normal / slow / hang / crash / badjson）× 2 种真实 JSONL 形态（pi / codex）
- `harness.py` —— 平台侧桩（兼客户端 + 回调服务端）+ 契约校验器
- `test_contract_strictness.py` —— **负例**：证明校验器真会拒绝坏消息
- `test_acceptance.py` / `test_streaming.py` / `test_lifecycle.py` / `test_multistep.py` / `test_concurrency.py`（并发多 run、幂等竞态、限额 429、同 runId 重派取代）/ `test_resume.py`（引擎会话恢复）/ `test_mcp_bridge.py`（MCP 工具注入与 complete_step）

**当前状态：Rust 89/89、Python 参考实现 89/89。CI 两者都跑**（矩阵 `[rust, python]`）——
「两实现互为平替」是机器验证的结论，不是口头承诺。

---

## 已知边界

| 项 | 状态 |
|---|---|
| 平台回调走 HTTPS | 默认手写 HTTP/1.1 客户端只做 `http://`；启用 `--features tls` 可支持 `https://`（私有 CA 用 `platform.callback_ca_cert`）；CI conformance 以 `--features tls` 构建并跑 HTTPS 用例 |
| 多步推进（`StepAction.next` / `retry`） | **已实现**——平台回执带回下一步定义就继续跑（同一 session/attempt，新的 `stepRunId`）；没带定义就**显式失败**，不谎报完成 |
| 断点续跑 | **平台侧为主 + sidecar 能力已备**：平台按已接收 revision 组好下一步/输入后重派新 attempt；sidecar 支持 `runtime.agentSessionId` + `resume_args` 恢复引擎会话、按共享 `sessions/<sessionId>/session.json` 校验历史（缺失则 `SESSION_HISTORY_UNAVAILABLE`）。revision 状态与日志在平台侧，sidecar 不持 revision |
| 跨副本会话锁 | **已实现**——共享 `work_root` 上的 OS 文件锁（`.session_locks/`），冲突 409 `STALE_SESSION`；`STALE_SESSION` 语义见契约 |
| 优雅退出 | SIGTERM / Ctrl+C 先杀光所有 run，并**并发 best-effort 补发 `settled{cancelled}`**（每 run 封顶 2s），平台不必干等租约过期 |
| 多租户 / 回调路由 | **不在 sidecar 职责内**——sidecar 不感知租户，回调统一发往配置的单一 `platform.callback_url`，事件只带 `runId` / `attemptId` / `sessionId` / `traceId` 等执行标识；归属与分发由平台 / 调用方按 `runId` 处理（见契约 `spec/events.md` §2.1 与 `openapi.yaml`） |
| agent 会话目录 | `sessions/<sessionId>/`，需指向共享 **POSIX** 存储（JuiceFS 可；直接挂 MinIO 不行——对象语义，追加写与文件锁不可靠） |
| 并发配额 | `concurrencyTotal` / `concurrencyPerEngine` / `timeoutSeconds` 已参与调度（429 + `Retry-After`、attempt 超时上限） |
| Rust 工具链版本 | CI 钉在 **1.96.0**——生成物要过 rustfmt，版本漂移会让 `gen-rust.py --check` 误报漂移 |

---

## 设计取舍

- **依赖刻意精简**（默认只有 tokio / axum / serde / serde_json / thiserror）：最小 HTTP 客户端、RFC3339 时间、xorshift ID 全部手写——**依赖越少，别的项目拿去用时冲突面越小**。HTTPS 是可选 `tls` feature（`ureq + rustls`），默认构建不引入。
- **core 零 IO**：协议语义可被穷举单测，且未来任何语言都能照着重写一份。
- **无状态不等于无责任**：退出时必须杀光所有 run；崩溃后靠 `run.json` 扫盘回收孤儿。
- **两个实现互为平替证明**：只有当两套独立实现通过同一套用例，契约才是可实现的，而不是某一版实现的内部约定。
