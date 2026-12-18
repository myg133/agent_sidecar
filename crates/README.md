# Rust 参考实现（agent-sidecar）

**S2 的目标**：用 Rust 实现一个符合 L1 契约的 sidecar，并让**同一套 46 个一致性用例**对它同样为绿——这才是「可平替」成立的证明。

当前状态：**46/46 全绿**（Windows 本地实测见 `conformance/README.md`；Linux CI 实测见 CI 日志），**28 个 Rust 单测全绿**。

---

## 结构

```
crates/
├── contracts/     L1 协议类型：生成物 generated.rs + 手写桥 lib.rs
├── core/          纯逻辑：时间、标识、引擎抽象、平台回调客户端（零业务 IO）
├── engine/        pi / codex 两种 JSONL parser
├── lifecycle/     工作目录隔离、KillAll、孤儿回收（含跨平台存活探测）
├── server/        axum 控制面 + 引擎驱动
└── agent-sidecar/ 二进制入口
```

## 构建与运行

```bash
cargo build --release
cargo test

target/release/agent-sidecar \
  --config <engine-config.json> [--port 0] [--work-root <dir>]
```

启动后打印 `sidecar listening on http://host:port`（与一致性套件的启动器约定一致）。

## 关键设计

| 点 | 做法 |
|---|---|
| **无状态** | 业务状态（run/attempt/step/租约/幂等/会话映射）在平台侧；sidecar 只持有执行中的进程与易失租约 |
| **退出杀光所有 run** | `kill_all()` 在 HTTP 关闭前执行；否则被拉起的 agent 进程会变孤儿继续烧 token |
| **崩溃后回收孤儿** | run 目录写 `run.json`（pid/run_id/session_id/engine）；下次启动扫描回收。**宁可多杀一个已退出的 PID，不可漏掉真孤儿** |
| **跨平台存活探测** | Windows 必须走 Win32 `OpenProcess`+`GetExitCodeProcess`（`kill(pid,0)` 在 Windows 会**真的杀掉进程**）；Unix 用 `kill(pid,0)` |
| **超时独立于输出** | 读行用 `tokio::time::timeout(剩余预算)` 包裹——引擎不吐字时超时照样生效（`hang` 模式必须能被杀） |
| **UTC 解析** | `deadlineAt` 是 UTC；必须用 `calendar.timegm` 语义，**不能**用本地时间解释（东八区会早 8 小时 → 立刻超时） |
| **回调重送** | 5xx/网络错误时用**同一请求体**（同一 `callbackId`）有界重试 |
| **工具边界** | 只能调用本步 `step.tools` 声明过的工具；入参不得携带执行标识或回调地址 |
| **平台裁决不谎报** | `suspend` → `settled{suspended}`；`next` / `retry` **必须带下一步定义**——带了继续跑下一步，没带就**显式失败**（`STEP_NEXT_UNSUPPORTED` / `STEP_RETRY_MISSING_STEP`），**不得静默当成完成** |
| **多步推进** | 平台回 `next` / `retry` 并带回 `StepSpec` → sidecar 换上新步骤继续跑：同一 `sessionId`、同一 `attemptId`、**新的 `stepRunId`**；预算是 attempt 级的（跨步骤累计） |
| **平台回调客户端** | 手写最小 HTTP/1.1 客户端（仅 `http://`）；接 HTTPS 需换成带 TLS 的实现，**接口不变** |

## 依赖

刻意保持精简：**各 crate 的直接依赖只有** `tokio`（运行时/进程/网络）、`axum`（HTTP 服务）、`serde`/`serde_json`（JSON）、`thiserror`。（工作区 Cargo.toml 里另声明了 `tracing`/`tracing-subscriber`，但没有任何 crate 引用它们。）

**默认没有引入**：HTTP 客户端库（手写最小实现；仅 `tls` feature 可选引入 `ureq`）、时间库（手写 RFC3339）、UUID 库（手写 xorshift 混合）、Protobuf（协议面走 JSON）。

> 依赖越少，**别的项目拿去用**时的冲突面越小——这是「可复用模块」的实际约束。

## 已知边界（诚实说明）

| 项 | 状态 |
|---|---|
| 平台回调走 HTTPS | 默认手写客户端只做 `http://`；`--features tls` 启用 `ureq + rustls` 支持 `https://` |
| 多步推进（`StepAction.next` / `retry`） | **已实现**——见下节「多步推进」 |
| 多步之间的引擎会话复用 | **未实现**——每步拉起**新**引擎进程（不续跑旧会话），engine 会话 id 变了就重新上报给平台；真正的会话续跑依赖引擎侧的 resume 能力 |
| 断点续跑 | **后续里程碑**——无状态模型要求平台重派新 attempt |
| 跨副本会话锁 | **后续里程碑**——需要共享 POSIX 存储与分布式锁 |
| 契约类型 codegen | **已实现**——`crates/contracts/src/generated.rs` 由 `contracts/tools/gen-rust.py` 从 `contracts/spec/**` 生成（带 `DO NOT EDIT` 头），CI 用 `--check` 检测漂移；手写部分只剩 `lib.rs` 里的便捷构造与别名 |
| 并发配额 | `concurrencyTotal` / `concurrencyPerEngine` / `timeoutSeconds` 已参与调度（超限 429 + `Retry-After`、attempt 超时上限） |
| 控制面鉴权 | 可选 `auth.bearer_tokens`（Bearer token，`/healthz` 公开）；默认关闭保持测试兼容 |
| 引擎 instruction 注入 | 支持 `{{instruction}}` 等占位符 / `instruction_arg` / 环境变量；默认 `stdin=null`；新增 `generic` parser |
| MCP 工具桥/`complete_step` 注入 | 未内置；当前依赖引擎/外部代理产生 `tool_call` 或输出 JSON |
| Rust 工具链版本 | CI 钉在 **1.96.0**——`generated.rs` 由生成器经 rustfmt 产出，rustfmt 版本漂移会让 `gen-rust.py --check` 误报漂移 |

## 多步推进（`StepAction.next` / `retry`）

平台在 `step_completed` 的回执里裁决这一步之后做什么。sidecar 的处理规则：

| 裁决 | 回执带 `step`？ | sidecar 的行为 |
|---|---|---|
| `finish` | — | `settled{completed}` |
| `fail` | — | `settled{failed}`，错误码 `STEP_FAILED` |
| `suspend` | — | `settled{suspended}`（run 保持可恢复） |
| `next` | ✅ | 换上新步骤继续跑（业务的下一步） |
| `next` | ❌ | `settled{failed}`，`STEP_NEXT_UNSUPPORTED`——**不谎报完成** |
| `retry` | ✅ | 用**同一步**重跑（新的 `stepRunId`） |
| `retry` | ❌ | `settled{failed}`，`STEP_RETRY_MISSING_STEP`——**不谎报完成** |
| 未知取值 | — | 按 `finish` 处理（契约 §9：消费方须容忍未知枚举值） |

推进时的两条硬规则：

1. **`stepRunId` 必须换新**（契约 `StepSpec.stepRunId`：「下一步、业务重试、中断恢复均分配新 id」）。平台复用了旧 id → `STEP_RUN_ID_REUSED`，显式失败；
2. **预算是 attempt 级的**——契约 `Runtime.budgetSeconds` 写明「整个 attempt 的执行预算，**跨步骤累计**，先到者为准」，所以多步共用同一份预算与截止时间，而不是每步重新给一份。

`next` 与 `retry` 在 sidecar 侧是**同一条路径**：跑回执里给的那一步，只是 `stepRunId` 必须换新。**「是同一步的重试还是业务的下一步」由平台说了算**——sidecar 不替平台猜系统流程（业务状态在平台侧）。

`sessionId` 与 `attemptId` 在多步之间**不变**；信封里的 `stepRunId` 始终是**当前步骤**的（工具边界也跟着当前步骤的 `tools` 声明走）。

> **为什么不用生成物的 `StepAction` 反序列化**：它带 `step` 字段，一旦 step 定义不合法，整个反序列化就失败 → 裁决被当成「没有裁决」→ 静默按 `finish` 收尾——那是在谎报完成。所以实现只取 `action` 字段，下一步定义单独按 `StepSpec` 解析（解析失败 → `STEP_SPEC_INVALID`，显式失败）。

## 被一致性套件抓到的 Rust 侧缺陷（留档）

| 缺陷 | 表现 | 修正 |
|---|---|---|
| axum 路由参数语法 | 用了 axum 0.8+ 的 `{run_id}`，而本项目是 axum 0.7（`:run_id`）→ **所有带 run_id 的端点一律 404** | 5 处路由改回 `:run_id` |
| `Content-Length` 按字符截断 | 用 `chars().take(n)` 截 HTTP body，中文 body 会算错 | 改按字节截断 |
| `deadlineAt` 用本地时间解释 | UTC 字符串被当本地时间 → 东八区下早 8 小时 → 立刻超时 | 用 UTC 语义（`timegm`） |

## 被 Linux CI 抓到的 Rust 侧缺陷（留档）

Windows 本地全绿、只有 Linux CI 才暴露的差异——这类盲区正是「只在开发机上验证过」的代价。

| 缺陷 | 表现 | 修正 |
|---|---|---|
| Unix 上 `kill(0, sig)` 是**进程组操作** | `process_alive(0)` 恒为真；`terminate(0)` 会向**整个进程组**广播 SIGTERM+SIGKILL——连 sidecar 自己一起杀掉。触发路径：`run.json` 里 pid 异常为 0（文件损坏/被手改）→ 孤儿回收器误杀进程组。Linux CI 上表现为测试进程被 143（SIGTERM）打死 | `process_alive` / `terminate` 在进平台分支之前先挡掉 `pid == 0` |
| Unix 僵尸进程语义 | 被 kill 但未 `wait()` 的子进程仍在进程表里，`kill(pid, 0)` 仍返回成功 → 「进程已被回收」的断言在 Linux 上必然超时失败 | 测试先 `child.wait()` 回收僵尸再轮询；生产侧 sidecar 杀引擎时本来就有 `wait()` ✓ |
| 「退出时杀光所有 run」没在 SIGTERM 路径上实现 | `main.rs` 只在 `axum::serve` 正常返回后调 `kill_all()`；而 Linux 上 SIGTERM 的默认动作是**立刻终止进程** → serve 永不返回 → 引擎进程变孤儿继续烧 token——正是该 crate 自己在注释里写的后果。Windows 没有 SIGTERM，本地永远测不到 | 显式接住 SIGTERM / Ctrl+C，三条退出路径统一先 `kill_all()` 再退出 |
