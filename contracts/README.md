# Agent Sidecar · L1 运行时协议契约

**sidecar 是被集成方，状态在平台侧。** 本目录是 L1 协议的唯一真值（hand-written source）。

| 文件 | 内容 | 消费方 |
|---|---|---|
| `spec/envelope.schema.json` | 公共信封 + 共享 `$defs`（`Id` / `Runtime` / `Error` / `Usage` / `SchemaSubset` / `SchemaDocument` / `ReservedToolName`） | 全部 |
| `spec/events.schema.json` | 流式事件（`turn` / `step_completed` / `tool_call` / `tool_result` / `heartbeat` / `settled`） | sidecar → 平台 |
| `spec/tool.schema.json` | AI 面：工具契约 `ToolSpec`、信任等级 `TrustLevel`、工具目录 `ToolCatalog` | 平台声明 → agent 消费 |
| `spec/step.schema.json` | AI 面：步骤 `StepSpec`、步骤结果 `StepOutcome`、平台裁决 `StepAction` | 平台 → sidecar → agent |
| `spec/audit.schema.json` | 审计事件 | sidecar → 平台 |
| `spec/openapi.yaml` | 控制面 HTTP 端点（OpenAPI **3.1.0**，与 JSON Schema 2020-12 对齐） | 平台侧 SDK / sidecar server |
| `spec/events.md` | 人读版事件表、错误码、状态机、恢复语义 | 人（**只做注释，不是真值**） |
| `manifest.json` | 逐文件 sha256 —— **下游 pin 本契约的凭据** | 下游项目 |
| `tools/gen-rust.py` | 从 `spec/**` 生成 Rust 类型 / `--check` 检测漂移 | CI + `crates/contracts` |
| `tools/gen-manifest.py` | 生成 / 校验 manifest | CI |

---

## 分发流水线

```
spec/**                      手写源（唯一真值）                    ✅ 已实现
   │ tools/validate.py（元校验 + $ref 解析 + 一致性）
   ▼
（校验通过）                                                    ✅ 已实现
   │ tools/gen-rust.py
   ▼
crates/contracts/src/generated.rs   Rust 类型（DO NOT EDIT）       ✅ 已实现
   │ tools/gen-rust.py --check
   ▼
CI 门禁：契约变了但生成物没重生成 → 失败                            ✅ 已实现
```

> **当前状态**：上面每一段都是真实可跑的。
> `tools/gen-rust.py` 从 `spec/**` 生成 Rust 类型；`--check` 检测漂移；
> `tools/gen-manifest.py` 产出逐文件 sha256（供**下游项目** pin 本契约）。
>
> **尚未实现**：`bundle`（把多个文件合成单文件 OpenAPI）与**其他语言**的生成器
> （Python / TypeScript / Go）。跨语言生成器接入时，照着 `gen-rust.py` 的结构再写一份即可——
> 契约是唯一真值，生成器只是翻译。

**规则**：
- 禁止手写生成物；禁止在业务代码里复制契约字段。
- **多租户不在 sidecar 职责内**：sidecar 不感知租户，事件只发往单一 `platform.callback_url` 且只带
  `runId` 等执行标识；租户归属、回调路由与隔离由平台 / 调用方自行处理（见 `spec/events.md` §2.1）。
- 生成物**过一遍 rustfmt**（与 `cargo fmt --check` 同一形态）——否则格式门禁与漂移门禁互相打架；
  CI 因此钉住 Rust 工具链版本（1.96.0），rustfmt 版本漂移会让 `--check` 误报漂移。
- **关键约束不能只写在 `format` 里**：`format: date-time` 在多数工具链里只是注解、不被强制，
  要可强制就得同时给 `pattern`（本契约的时间戳已带 `pattern`）。
- 破坏性变更（删改字段 / 改语义 / 改必填）必须 bump `protocolVersion` + 契约 `version`，并写 `CHANGELOG.md`。
- 新增可选字段、 新增枚举值（消费方须容忍未知值）不改版本。

---

## 本地校验

```bash
# 1) 契约漂移检查（spec 与 manifest 是否一致）
python contracts/tools/gen-manifest.py --check

# 2) schema 元校验 + $ref 解析 + 一致性检查
python contracts/tools/validate.py
```

`validate.py` 检查：JSON/YAML 可解析、每份 schema 通过 draft 2020-12 元校验、所有 `$ref` 可解析、
`events.oneOf` 覆盖全部 `kind`、`envelope.Kind` 与 events 一致。

---

## 下游怎么 pin

```json
{
  "contract": "agent-sidecar-l1",
  "version": "v1",
  "pinnedAt": "<日期>",
  "files": { "...": "<sha256>" }
}
```

放进自己的 `contracts.lock`，CI 里比对 `manifest.json` 即可发现上游契约更新。
下游**只存 pin，不存契约正文副本**——避免本地副本过期造成误导。
