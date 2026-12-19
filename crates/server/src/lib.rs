//! sidecar 控制面：HTTP 端点 + 引擎驱动。
//!
//! 端点契约见 `contracts/spec/openapi.yaml`：
//!
//! | 端点 | 方向 |
//! |---|---|
//! | `POST /v1/runs` | 平台 → sidecar：受理 |
//! | `POST /v1/runs/{id}/callbacks` | 双向：回调与回执 |
//! | `POST /v1/runs/{id}/heartbeat` | 平台 → sidecar：心跳续租 |
//! | `POST /v1/runs/{id}/cancel` | 平台 → sidecar：取消 |
//! | `GET  /v1/capabilities` | 平台 → sidecar：能力自描述 |
//! | `/v1/admin/*` | 运维面（不对外承诺版本） |

pub mod mcp_bridge;

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use agent_sidecar_contracts::*;
use agent_sidecar_core::platform_client::{HttpResponse, PlatformClient};
use agent_sidecar_core::{ids, time, EventFactory};
use agent_sidecar_lifecycle::{
    process_start_marker, RunDirs, RunRecord, SessionLock, SessionRecord, WorkRoot,
};
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};

// ── 配置 ────────────────────────────────────────────────────────────────

/// 事件交付模式：`callback`（默认，平台提供 callback_url）或 `sse`（无回调地址：
/// 事件存 run 事件流，平台经 GET /v1/runs/{runId}/events 拉取，经 tool-result / step-action
/// 端点回执）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum DeliveryMode {
    #[default]
    Callback,
    Sse,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    #[serde(rename = "callback_url", default)]
    pub callback_url: String,
    #[serde(rename = "delivery", default)]
    pub delivery: DeliveryMode,
    /// 出站回调凭据（可选）：配置后每个回调带 `Authorization: Bearer <token>`。
    #[serde(rename = "callback_token", default)]
    pub callback_token: Option<String>,
    /// 出站 HTTPS 回调的自定义根证书路径（PEM，可选；仅 `tls` feature 下生效）。
    #[serde(rename = "callback_ca_cert", default)]
    pub callback_ca_cert: Option<String>,
    /// `turn` 文本增量合并窗口（毫秒，默认 0 = 关闭，逐事件发）。
    /// 窗口内合并连续的 `turn` 文本增量；契约明确客户端不得假设逐字粒度，默认行为不变。
    #[serde(rename = "stream_coalesce_ms", default)]
    pub stream_coalesce_ms: u64,
    /// 合并缓冲最大字节数（默认 4096；达到立即 flush）。
    #[serde(
        rename = "stream_coalesce_max_bytes",
        default = "default_coalesce_max_bytes"
    )]
    pub stream_coalesce_max_bytes: usize,
}

fn default_coalesce_max_bytes() -> usize {
    4096
}

#[derive(Debug, Clone, Deserialize)]
pub struct EngineConfig {
    pub command: Vec<String>,
    #[serde(default = "default_parser")]
    pub parser: String,
    /// 模型配置注入到**哪些环境变量**——不同引擎（pi / codex）认的名字不一样，
    /// 由部署方声明。平台下发的 `modelId` / `baseUrl` / `modelToken` 按这里映射注入。
    /// 不配 = 引擎用自己那份模型配置（与 v1 行为一致）。
    #[serde(default)]
    pub model_env: Option<ModelEnv>,
    /// 模型配置来源模式（可选）：
    /// - `engine`   = 引擎自配（企业外 / CLI 自带模型配置；sidecar 不注入 runtime 模型字段）
    /// - `platform` = 平台运行时下发（企业集中管理；按 `model_env` / 模型占位符注入）
    ///
    /// 缺省按是否存在注入通道（`model_env` 或 `{{modelId}}`/`{{baseUrl}}` 占位符）自动推断。
    #[serde(default)]
    pub model_source: Option<ModelSource>,
    /// 当 command 的后续参数中不含 `{{instruction}}` 占位符时，是否把当前 StepSpec.instruction
    /// 追加为最后一个 argv。占位符支持 `{{instruction}}` / `{{input}}` / `{{stepRunId}}` / `{{sessionId}}`。
    #[serde(default)]
    pub instruction_arg: bool,
    /// 工具结果回注通道（可选）：`"stdin"` 时保持引擎子进程 stdin 打开，
    /// 每次 tool_call 收到平台回执后向 stdin 写一行 JSON（`type="tool_result"`）。
    /// 不配 = `stdin=null`（既有行为，引擎自己处理工具或交付结构化结果）。
    #[serde(default)]
    pub tool_bridge: Option<String>,
    /// 续跑参数（可选）：`runtime.agentSessionId` 存在时才追加到 argv。
    /// 支持 `{{agentSessionId}}`（以及 `{{instruction}}`/`{{input}}`/`{{stepRunId}}`/`{{sessionId}}`）。
    /// 例：`["--session-id", "{{agentSessionId}}"]`。
    #[serde(default)]
    pub resume_args: Vec<String>,
}

/// 模型配置的环境变量映射（值是**变量名**，不是值本身）。
#[derive(Debug, Clone, Deserialize)]
pub struct ModelEnv {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub base_url: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
}

/// 模型配置来源模式（部署侧声明，两模式兼容）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelSource {
    /// 引擎自配（CLI 自带模型配置；平台下发的 runtime 模型字段被忽略）
    Engine,
    /// 平台运行时下发（企业集中管理；注入 runtime.modelId/baseUrl/modelToken）
    Platform,
}

impl EngineConfig {
    /// 是否在命令/续跑参数里使用了模型占位符（`{{modelId}}` / `{{baseUrl}}`）。
    pub fn has_model_placeholders(&self) -> bool {
        self.command
            .iter()
            .chain(self.resume_args.iter())
            .any(|a| a.contains("{{modelId}}") || a.contains("{{baseUrl}}"))
    }

    /// 生效的模型来源模式：显式 `model_source` 优先；否则按注入通道自动推断。
    pub fn effective_model_source(&self) -> ModelSource {
        match self.model_source {
            Some(m) => m,
            None if self.model_env.is_some() || self.has_model_placeholders() => {
                ModelSource::Platform
            }
            None => ModelSource::Engine,
        }
    }

    /// 校验显式模式与注入通道不矛盾（启动期 fail-fast）。
    pub fn validate_model_source(&self) -> Result<(), String> {
        let source = self.effective_model_source();
        let has_channel = self.model_env.is_some() || self.has_model_placeholders();
        match (source, has_channel, self.model_source) {
            (ModelSource::Platform, false, _) => Err(
                "model_source=platform 需要配置 model_env 或 {{modelId}}/{{baseUrl}} 占位符".into(),
            ),
            (ModelSource::Engine, true, Some(_)) => {
                Err("model_source=engine 与 model_env/模型占位符冲突".into())
            }
            _ => Ok(()),
        }
    }
}

/// 本 sidecar 受理的协议版本。
/// v2 引入 `runtime.baseUrl` 与「令牌可注入引擎进程」的语义；v1 仍受理
/// （旧平台不发那两个字段，行为与从前一致）。
const SUPPORTED_PROTOCOL_VERSIONS: &[u32] = &[1, PROTOCOL_VERSION];

/// 把平台下发的模型配置注入引擎进程的环境变量。
///
/// 令牌只进**子进程的环境**（内存），不落盘、不写日志、不进回调负载。
/// 引擎没配 `model_env` → 外部 agent 用自己那份模型配置（与 v1 一致）。
fn apply_model_env(cmd: &mut Command, engine_cfg: &EngineConfig, runtime: &Runtime) {
    // 引擎自配模式：平台下发的模型字段一律不注入（v1 兼容行为）
    if engine_cfg.effective_model_source() != ModelSource::Platform {
        return;
    }
    for (name, value) in model_env_pairs(engine_cfg, runtime) {
        cmd.env(name, value);
    }
}

/// 模型配置 → 环境变量（名字, 值）。平台下发什么就映射什么，缺的不补。
fn model_env_pairs(engine_cfg: &EngineConfig, runtime: &Runtime) -> Vec<(String, String)> {
    let Some(map) = &engine_cfg.model_env else {
        return Vec::new();
    };
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let (Some(name), Some(value)) = (&map.model, &runtime.model_id) {
        pairs.push((name.clone(), value.clone()));
    }
    if let (Some(name), Some(value)) = (&map.base_url, &runtime.base_url) {
        pairs.push((name.clone(), value.clone()));
    }
    if let (Some(name), Some(value)) = (&map.token, &runtime.model_token) {
        pairs.push((name.clone(), value.clone()));
    }
    pairs
}

fn default_parser() -> String {
    "pi".to_string()
}

/// 引擎 argv：支持占位符 `{{instruction}}`/`{{input}}`/`{{stepRunId}}`/`{{sessionId}}`；
/// 未使用占位符且 `instruction_arg=true` 时，将当前步骤 instruction 追加为最后一个参数。
/// 既支持 `pi -p ... <prompt>` 这类 argv 传 prompt 的引擎，也保持旧配置（不加占位符/flag）行为不变。
struct CommandArgsCtx<'a> {
    step: &'a StepSpec,
    session_id: &'a str,
    agent_session_id: Option<&'a str>,
    model_id: Option<&'a str>,
    base_url: Option<&'a str>,
    session_dir: Option<&'a str>,
    mcp_config: Option<&'a str>,
}

#[cfg(test)]
fn test_args(
    engine_cfg: &EngineConfig,
    step: &StepSpec,
    session_id: &str,
    agent_session_id: Option<&str>,
    model_id: Option<&str>,
    base_url: Option<&str>,
    session_dir: Option<&str>,
) -> Vec<String> {
    engine_command_args(
        engine_cfg,
        &CommandArgsCtx {
            step,
            session_id,
            agent_session_id,
            model_id,
            base_url,
            session_dir,
            mcp_config: None,
        },
    )
}

fn engine_command_args(engine_cfg: &EngineConfig, ctx: &CommandArgsCtx<'_>) -> Vec<String> {
    let step = ctx.step;
    let input = step
        .input
        .as_ref()
        .map(Value::to_string)
        .unwrap_or_default();
    // 模型占位符只在 platform 模式渲染（engine 模式已校验不得出现占位符）；
    // 注意：刻意**不提供** `{{modelToken}}` 占位符——令牌只允许进环境变量，不进 argv。
    let (model_id, base_url) = if engine_cfg.effective_model_source() == ModelSource::Platform {
        (ctx.model_id.unwrap_or(""), ctx.base_url.unwrap_or(""))
    } else {
        ("", "")
    };
    let render = |arg: &str| -> String {
        arg.replace("{{instruction}}", &step.instruction)
            .replace("{{input}}", &input)
            .replace("{{stepRunId}}", &step.step_run_id)
            .replace("{{sessionId}}", ctx.session_id)
            .replace("{{agentSessionId}}", ctx.agent_session_id.unwrap_or(""))
            .replace("{{modelId}}", model_id)
            .replace("{{baseUrl}}", base_url)
            .replace("{{sessionDir}}", ctx.session_dir.unwrap_or(""))
            .replace("{{mcpConfig}}", ctx.mcp_config.unwrap_or(""))
    };
    let mut args: Vec<String> = engine_cfg
        .command
        .iter()
        .skip(1)
        .map(|arg| render(arg))
        .collect();
    // 续跑参数：只有平台下发了 agentSessionId 才追加
    if ctx.agent_session_id.is_some() {
        for tpl in &engine_cfg.resume_args {
            args.push(render(tpl));
        }
    }
    // 仅在 argv 中**没有** `{{instruction}}` 占位符时才追加：两者同时配时不得重复传 instruction。
    let has_placeholder = engine_cfg
        .command
        .iter()
        .skip(1)
        .any(|arg| arg.contains("{{instruction}}"));
    if engine_cfg.instruction_arg && !has_placeholder {
        args.push(step.instruction.clone());
    }
    args
}

/// 可选的控制面 Bearer 鉴权配置。
/// 不配置或 `bearer_tokens` 为空时保持本地/测试默认行为（不鉴权）。
#[derive(Debug, Clone, Deserialize, Default)]
pub struct AuthConfig {
    /// 允许调用 `/v1/*` 的 Bearer token 列表（常量时间比较；请限制配置文件权限，勿写入日志）。
    #[serde(default)]
    pub bearer_tokens: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub platform: PlatformConfig,
    #[serde(default)]
    pub engines: HashMap<String, EngineConfig>,
    #[serde(default)]
    pub auth: Option<AuthConfig>,
}

/// 运行配置（CLI）。
#[derive(Debug, Clone)]
pub struct SidecarOptions {
    pub config_path: String,
    pub port: u16,
    pub work_root: PathBuf,
}

// ── 运行单元 ────────────────────────────────────────────────────────────

pub struct RunHandle {
    pub run_id: String,
    pub attempt_id: String,
    pub session_id: String,
    /// **当前**步骤的定义。多步推进时由平台回执里的 `step` 覆盖（每步换新 `stepRunId`）。
    pub step: RwLock<StepSpec>,
    pub runtime: Runtime,
    pub status: RwLock<String>,
    pub cancel: AtomicBool,
    pub finished: AtomicBool,
    pub agent_session_id: RwLock<Option<String>>,
    pub pid: AtomicU32,
    pub child: Mutex<Option<Child>>,
    /// 三块分离的目录：runs/<runId>/{code,artifacts} + run.json 所在 run 根
    pub dirs: RunDirs,
    /// sessions/<sessionId>（跨 run 复用的会话目录）
    pub session_dir: PathBuf,
    /// 持有的跨副本会话锁（settle 时先于 settled 释放）
    pub session_lock: Mutex<Option<SessionLock>>,
    /// MCP 桥：引擎经 `complete_step` 工具交付的步骤结果（action / error）。
    pub mcp_completion: Mutex<Option<McpCompletion>>,
    /// MCP 桥侧记录的致命错误（工具边界违规 / 平台不可达），主循环检测后按 Fail 收束。
    pub mcp_fatal: Mutex<Option<(String, String)>>,
    /// 本次 attempt 生成的 MCP 配置文件路径（tool_bridge=mcp 时）。
    pub mcp_config_path: Mutex<Option<PathBuf>>,
    /// SSE 交付模式：事件流 + 长轮询唤醒。
    pub event_log: Mutex<EventLog>,
    pub event_notify: tokio::sync::Notify,
    /// SSE 交付模式：等待平台回执的 callbackId → (种类, oneshot sender)
    pub pending_receipts: Mutex<PendingReceipts>,
    /// SSE 交付模式：已解析回执的幂等缓存（callbackId → (请求指纹, ack 响应)）
    pub receipt_results: Mutex<ReceiptResults>,
    /// attempt 级累计用量（跨步骤累加；来自引擎 JSONL 的 usage）。
    pub usage: Mutex<Option<Usage>>,
    /// 准入名额是否已释放（防止 cancel/settle/异常路径重复扣减）。
    pub admission_released: AtomicBool,
    /// 事件顺序闸门：所有回调串行化，保证「settled 之后不再发普通事件」。
    pub event_gate: Mutex<()>,
    /// 是否已发过 settled（settled 只发一次，且是事件的最后一条）。
    pub settled_emitted: AtomicBool,
    /// 平台传入的 traceId；缺省回落 runId。
    pub trace_id: Option<String>,
    /// 本次 attempt 生效预算（受 /v1/admin/limits.timeoutSeconds 上限约束）。
    pub effective_budget_seconds: i64,
    pub effective_deadline_unix: i64,
    pub started_unix: i64,
}

impl RunHandle {
    /// 事件工厂：信封里的 `stepRunId` 始终是**当前步骤**的。
    pub async fn factory(&self) -> EventFactory {
        let step_run_id = self.step.read().await.step_run_id.clone();
        let trace = self.trace_id.as_deref().unwrap_or(&self.run_id);
        EventFactory::new(
            &self.run_id,
            &self.attempt_id,
            Some(&step_run_id),
            Some(&self.session_id),
            Some(trace),
        )
    }
}

/// SSE 交付模式：run 事件流（seq 从 1 递增；settle 后有限期保留，受 handle 历史上限约束）。
#[derive(Debug, Default)]
pub struct EventLog {
    pub items: VecDeque<(u64, Value)>,
    pub next_seq: u64,
    pub settled_seen: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingKind {
    Tool,
    Step,
}

type PendingReceipts = HashMap<String, (PendingKind, tokio::sync::oneshot::Sender<Option<Value>>)>;
type ReceiptResults = HashMap<String, (String, Value)>;

/// 一次平台工具调用（普通引擎回路与 MCP 桥共用）。
struct PlatformToolCall {
    payload: Value,
    reply_value: Option<Value>,
}

/// MCP 桥中 `complete_step` 的交付状态（由桥 HTTP 处理器写，run_step 退出时消费）。
pub struct McpCompletion {
    /// 平台的 stepAction 对象（None = 2xx 无 stepAction → Finish）
    pub action: Option<Value>,
    /// 回调投递失败（fail-closed）
    pub error: Option<(String, String)>,
}

/// 一步执行完之后的走向。
enum StepOutcome {
    /// 平台裁决结束（finish）。
    Finish,
    /// 平台裁决失败。
    Fail(ProtocolError),
    /// 平台登记了等待条件（suspend）。
    Suspend,
    /// 执行被取消。
    Cancelled,
    /// 平台要求继续：下一步的步骤定义（next / retry）。
    Advance(Box<StepSpec>),
}

// ── sidecar 主体 ────────────────────────────────────────────────────────

pub struct Sidecar {
    pub config: Config,
    pub delivery: DeliveryMode,
    pub client: Option<PlatformClient>,
    pub runs: RwLock<HashMap<String, Arc<RunHandle>>>,
    /// attemptId → (受理回执, 请求体指纹)：受理幂等
    pub accepted: Mutex<HashMap<String, (AcceptReceipt, String)>>,
    /// 受理记录插入顺序，用于上限淘汰（无 TTL 时防止无限增长）。
    pub accepted_order: Mutex<VecDeque<String>>,
    pub limits: RwLock<Limits>,
    /// 当前活跃 run 的准入计数（total / per-engine）；用于真正执行 limits。
    pub admission: Mutex<Admission>,
    pub work_root: WorkRoot,
    /// 本进程内已持有的会话（与文件锁配合：防止同进程重复持有/便于错误提示）。
    pub session_guard: Mutex<HashSet<String>>,
    /// 轻量进程内计数（`/metrics` 出口；不承诺跨重启持久化）。
    pub metrics: Metrics,
}

#[derive(Debug, Default)]
pub struct Metrics {
    pub settled_completed: AtomicU64,
    pub settled_failed: AtomicU64,
    pub settled_cancelled: AtomicU64,
    pub settled_suspended: AtomicU64,
    pub callbacks_delivered: AtomicU64,
    pub callbacks_failed: AtomicU64,
}

#[derive(Debug, Default)]
pub struct Admission {
    pub total: u32,
    pub by_engine: HashMap<String, u32>,
}

impl Admission {
    fn admit(&mut self, engine: &str, limits: &Limits) -> bool {
        let engine_active = self.by_engine.get(engine).copied().unwrap_or(0);
        if self.total >= limits.concurrency_total || engine_active >= limits.concurrency_per_engine
        {
            return false;
        }
        self.total += 1;
        *self.by_engine.entry(engine.to_string()).or_insert(0) += 1;
        true
    }

    fn release(&mut self, engine: &str) {
        self.total = self.total.saturating_sub(1);
        if let Some(count) = self.by_engine.get_mut(engine) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.by_engine.remove(engine);
            }
        }
    }
}

type Shared = Arc<Sidecar>;

/// 统一错误响应（契约里 `{error:{code,message}}`）。
fn err_response(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}

/// 统一成功响应。
fn ok_json<T: Serialize>(value: T) -> Response {
    (StatusCode::OK, Json(value)).into_response()
}

/// 把一步的 usage 累加进 attempt 级累计值（字段级相加；缺的保持 None）。
fn merge_usage(acc: &mut Option<Usage>, step: &Usage) {
    let cur = acc.get_or_insert_with(|| Usage {
        input_tokens: None,
        output_tokens: None,
        cost: None,
    });
    cur.input_tokens = match (cur.input_tokens, step.input_tokens) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (a, b) => a.or(b),
    };
    cur.output_tokens = match (cur.output_tokens, step.output_tokens) {
        (Some(a), Some(b)) => Some(a.saturating_add(b)),
        (a, b) => a.or(b),
    };
    cur.cost = match (cur.cost, step.cost) {
        (Some(a), Some(b)) => Some(a + b),
        (a, b) => a.or(b),
    };
}

/// 内部状态字符串 → 契约 `RunViewStatus`。
///
/// `settle` 写入的是 `completed` / `suspended`（与 settled 事件的 runtimeStatus 同词），
/// 而 RunViewStatus 里对应的是 `succeeded` / `waiting`——不映射会落回 `dispatching`。
fn map_run_status(status: &str) -> RunViewStatus {
    match status {
        "dispatching" => RunViewStatus::Dispatching,
        "running" => RunViewStatus::Running,
        "settling" => RunViewStatus::Settling,
        "waiting" | "suspended" => RunViewStatus::Waiting,
        "succeeded" | "completed" => RunViewStatus::Succeeded,
        "failed" => RunViewStatus::Failed,
        "cancelled" => RunViewStatus::Cancelled,
        _ => RunViewStatus::Dispatching,
    }
}

/// stderr 尾部诊断：只取尾部有限字符，压成单行附加到错误消息后面。
fn stderr_suffix(tail: &Arc<std::sync::Mutex<String>>) -> String {
    let Ok(buf) = tail.lock() else {
        return String::new();
    };
    let text = buf.trim();
    if text.is_empty() {
        return String::new();
    }
    let mut s: String = text
        .chars()
        .rev()
        .take(1024)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    s = s.replace('\n', " | ");
    format!(" [stderr] {s}")
}

/// 追加一条事件到 run 事件流（seq 单调递增；上限 4096 条，超出丢最旧）。
async fn append_sse_event(handle: &Arc<RunHandle>, event: &Value) {
    let mut log = handle.event_log.lock().await;
    log.next_seq += 1;
    let seq = log.next_seq;
    if event.get("kind").and_then(Value::as_str) == Some("settled") {
        log.settled_seen = true;
    }
    log.items.push_back((seq, event.clone()));
    while log.items.len() > 4096 {
        log.items.pop_front();
    }
}

/// SSE 等待平台回执的上限：attempt 的截止/预算剩余（至少 1s）。
fn sse_wait_duration(handle: &RunHandle) -> Duration {
    let now = time::now_unix();
    let deadline = handle.effective_deadline_unix.min(
        handle
            .started_unix
            .saturating_add(handle.effective_budget_seconds),
    );
    Duration::from_secs((deadline - now).max(1) as u64)
}

impl Sidecar {
    pub fn new(options: &SidecarOptions) -> Result<Self, String> {
        let raw = std::fs::read_to_string(&options.config_path).map_err(|e| e.to_string())?;
        let config: Config = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
        for (name, cfg) in &config.engines {
            cfg.validate_model_source()
                .map_err(|e| format!("引擎 {name} 模型配置非法: {e}"))?;
            if let Some(bridge) = cfg.tool_bridge.as_deref() {
                if !matches!(bridge, "stdin" | "mcp") {
                    return Err(format!(
                        "引擎 {name} tool_bridge 非法: {bridge}（仅支持 stdin / mcp）"
                    ));
                }
                if bridge == "mcp" && !cfg.command.iter().any(|a| a.contains("{{mcpConfig}}")) {
                    return Err(format!(
                        "引擎 {name} tool_bridge=mcp 需要在 command 中配置 {{{{mcpConfig}}}} 占位符"
                    ));
                }
            }
        }
        let delivery = config.platform.delivery;
        let client = if delivery == DeliveryMode::Callback {
            if config.platform.callback_url.is_empty() {
                return Err("delivery=callback 需要配置 platform.callback_url".to_string());
            }
            let ca_cert_pem = match &config.platform.callback_ca_cert {
                Some(path) => Some(
                    std::fs::read(path).map_err(|e| format!("读取 callback_ca_cert 失败: {e}"))?,
                ),
                None => None,
            };
            Some(
                PlatformClient::new(&config.platform.callback_url)?
                    .with_bearer_token(config.platform.callback_token.clone())
                    .with_ca_cert(ca_cert_pem),
            )
        } else {
            None
        };
        let work_root = WorkRoot::new(&options.work_root).map_err(|e| e.to_string())?;
        Ok(Self {
            config,
            delivery,
            client,
            runs: RwLock::new(HashMap::new()),
            accepted: Mutex::new(HashMap::new()),
            accepted_order: Mutex::new(VecDeque::new()),
            limits: RwLock::new(Limits::default()),
            admission: Mutex::new(Admission::default()),
            work_root,
            session_guard: Mutex::new(HashSet::new()),
            metrics: Metrics::default(),
        })
    }

    /// 回调平台：带幂等键的一条消息 → 回执。
    ///
    /// **顺序闸门**：`settled` 之后不得再发普通事件，且普通事件不得越过已在途的 `settled`。
    /// （取消路径在另一个任务里立刻 settle，而 drive 任务可能正卡在一条 `turn` 的发送上——
    /// 没有闸门时平台会先收到 `settled` 再收到 `step_completed`。）
    async fn emit(&self, handle: &Arc<RunHandle>, event: &Value) -> Option<HttpResponse> {
        if self.delivery == DeliveryMode::Sse {
            let kind = event
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or("event")
                .to_string();
            let cb = event
                .get("callbackId")
                .and_then(Value::as_str)
                .map(str::to_string);
            let need_wait = matches!(kind.as_str(), "tool_call" | "step_completed");
            let mut rx = None;
            {
                let _gate = handle.event_gate.lock().await;
                if handle.settled_emitted.load(Ordering::SeqCst) {
                    return None;
                }
                if need_wait {
                    if let Some(cid) = cb {
                        let (tx, r) = tokio::sync::oneshot::channel();
                        let pk = if kind == "tool_call" {
                            PendingKind::Tool
                        } else {
                            PendingKind::Step
                        };
                        handle.pending_receipts.lock().await.insert(cid, (pk, tx));
                        rx = Some(r);
                    }
                }
                append_sse_event(handle, event).await;
            }
            handle.event_notify.notify_waiters();
            self.metrics
                .callbacks_delivered
                .fetch_add(1, Ordering::Relaxed);
            let Some(rx) = rx else {
                return Some(HttpResponse {
                    status: 200,
                    body: "{}".to_string(),
                    headers: Vec::new(),
                });
            };
            // 等平台回执（不持事件闸门，避免阻塞取消/收尾）；收尾会唤醒并返回 None
            match tokio::time::timeout(sse_wait_duration(handle), rx).await {
                Ok(Ok(Some(receipt))) => Some(HttpResponse {
                    status: 200,
                    body: receipt.to_string(),
                    headers: Vec::new(),
                }),
                _ => None,
            }
        } else {
            let _gate = handle.event_gate.lock().await;
            if handle.settled_emitted.load(Ordering::SeqCst) {
                return None;
            }
            let kind = event.get("kind").and_then(Value::as_str).unwrap_or("event");
            self.send_callback(kind, &event.to_string()).await
        }
    }

    /// 执行一次平台工具调用：工具边界校验 → tool_call 事件 → 等待平台回执。
    /// 普通引擎工具回路与 MCP 桥共用同一语义（校验/回调/幂等一致）。
    async fn call_platform_tool(
        self: &Shared,
        handle: &Arc<RunHandle>,
        tool_name: &str,
        args: &Value,
    ) -> Result<PlatformToolCall, Box<ProtocolError>> {
        // 工具边界：只能调用**本步**声明过的工具（换了步骤，声明也跟着换）
        let declared: Vec<String> = handle
            .step
            .read()
            .await
            .tools
            .iter()
            .map(|t| t.name.clone())
            .collect();
        if !declared.is_empty() && !declared.contains(&tool_name.to_string()) {
            return Err(Box::new(ProtocolError::new(
                "TOOL_NOT_DECLARED",
                format!("工具未在本步声明: {tool_name}"),
            )));
        }
        // 工具入参不得携带执行标识或回调地址
        const BANNED: [&str; 7] = [
            "runId",
            "attemptId",
            "stepRunId",
            "sessionId",
            "callbackId",
            "callbackUrl",
            "traceId",
        ];
        if let Some(obj) = args.as_object() {
            if BANNED.iter().any(|k| obj.contains_key(*k)) {
                return Err(Box::new(ProtocolError::new(
                    "TOOL_ARGS_FORBIDDEN",
                    "工具入参携带了执行标识或回调地址",
                )));
            }
        }
        let mut e = handle.factory().await.event(EventKind::ToolCall);
        e.tool_name = Some(tool_name.to_string());
        e.args = Some(args.clone());
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        let reply = self.emit(handle, &payload).await;
        let Some(reply) = reply else {
            return Err(Box::new(ProtocolError::new(
                "PLATFORM_UNREACHABLE",
                "平台回调失败",
            )));
        };
        Ok(PlatformToolCall {
            payload,
            reply_value: reply.json(),
        })
    }

    /// 发一条 turn 文本事件。
    async fn emit_turn_text(self: &Shared, handle: &Arc<RunHandle>, text: String) {
        if text.is_empty() {
            return;
        }
        let mut e = handle.factory().await.event(EventKind::Turn);
        e.text = Some(text);
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        self.emit(handle, &payload).await;
    }

    /// 合并模式：flush 待发文本缓冲（顺序保持在调用点）。
    async fn flush_turn_text(
        self: &Shared,
        handle: &Arc<RunHandle>,
        pending: &mut String,
        since: &mut Option<std::time::Instant>,
    ) {
        if pending.is_empty() {
            return;
        }
        let text = std::mem::take(pending);
        *since = None;
        self.emit_turn_text(handle, text).await;
    }

    /// 统一回调出口：计数 + 失败可观测（不记录事件正文，避免泄漏模型输出）。
    async fn send_callback(&self, kind: &str, body: &str) -> Option<HttpResponse> {
        let resp = match &self.client {
            Some(client) => client.post(body).await,
            None => None,
        };
        if resp.is_some() {
            self.metrics
                .callbacks_delivered
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics
                .callbacks_failed
                .fetch_add(1, Ordering::Relaxed);
            warn!(kind, "callback delivery failed");
        }
        resp
    }

    /// 回滚准入名额与受理占位（失败路径共用）。
    async fn rollback_admission(&self, engine: &str) {
        self.admission.lock().await.release(engine);
    }

    async fn rollback_accepted(&self, attempt_id: &str, fingerprint: &str) {
        let mut map = self.accepted.lock().await;
        if map
            .get(attempt_id)
            .map(|(_, fp)| fp.as_str() == fingerprint)
            .unwrap_or(false)
        {
            map.remove(attempt_id);
        }
    }

    async fn rollback_session_failure(&self, engine: &str, attempt_id: &str, fingerprint: &str) {
        self.rollback_admission(engine).await;
        self.rollback_accepted(attempt_id, fingerprint).await;
    }

    /// 受理。
    async fn dispatch(
        self: &Shared,
        body: Result<Json<RunRequest>, axum::extract::rejection::JsonRejection>,
    ) -> Response {
        let Json(req) = match body {
            Ok(v) => v,
            Err(_) => {
                return err_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_PAYLOAD",
                    "请求体不是合法 JSON",
                )
            }
        };
        if !SUPPORTED_PROTOCOL_VERSIONS.contains(&req.protocol_version) {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "UNSUPPORTED_VERSION",
                &format!("仅支持 protocolVersion={SUPPORTED_PROTOCOL_VERSIONS:?}"),
            );
        }
        if req.run_id.is_empty() || req.attempt_id.is_empty() || req.session_id.is_empty() {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                "缺少 runId / attemptId / sessionId",
            );
        }
        let Some(engine_cfg) = self.config.engines.get(&req.runtime.engine).cloned() else {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                &format!("未知 engine: {}", req.runtime.engine),
            );
        };
        if engine_cfg.command.is_empty() {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                "引擎命令为空",
            );
        }
        if let Some(bridge) = engine_cfg.tool_bridge.as_deref() {
            if !matches!(bridge, "stdin" | "mcp") {
                return err_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_PAYLOAD",
                    &format!("未知 tool_bridge: {bridge}（仅支持 stdin / mcp）"),
                );
            }
        }
        if let Some(sid) = req.runtime.agent_session_id.as_deref() {
            if sid.is_empty() {
                return err_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_PAYLOAD",
                    "agentSessionId 不能为空",
                );
            }
        }
        // 非法 deadlineAt 不得被静默当成「无截止」——契约的时间戳是带 pattern 的必填格式。
        if let Some(raw) = req.runtime.deadline_at.as_deref() {
            if time::parse_rfc3339(raw).is_none() {
                return err_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_PAYLOAD",
                    &format!("deadlineAt 不是合法 RFC3339 时间戳: {raw}"),
                );
            }
        }

        // 受理幂等：**单锁 check-and-reserve**。
        // 不能「读一次锁再写一次锁」——两个并发同 attemptId 请求会同时通过检查、各起一个进程。
        let fingerprint = serde_json::to_string(&req).unwrap_or_default();
        let receipt = AcceptReceipt {
            protocol_version: PROTOCOL_VERSION,
            run_id: req.run_id.clone(),
            attempt_id: req.attempt_id.clone(),
            status: ACCEPT_RECEIPT_STATUS.to_string(),
        };
        {
            let mut accepted = self.accepted.lock().await;
            if let Some((prev_receipt, prev)) = accepted.get(&req.attempt_id) {
                if *prev == fingerprint {
                    return (StatusCode::ACCEPTED, Json(prev_receipt.clone())).into_response();
                }
                return err_response(
                    StatusCode::CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "attemptId 已被不同请求体占用",
                );
            }
            accepted.insert(
                req.attempt_id.clone(),
                (receipt.clone(), fingerprint.clone()),
            );
            let mut order = self.accepted_order.lock().await;
            order.push_back(req.attempt_id.clone());
            while order.len() > 2048 {
                if let Some(old) = order.pop_front() {
                    accepted.remove(&old);
                }
            }
        }

        // 同一 runId 的新 attempt 取代旧 attempt：
        // 旧 handle 若不主动收掉，被 runs.insert 覆盖后 cancel / kill_all 都摸不到它 → 漏杀孤儿。
        let old = { self.runs.read().await.get(&req.run_id).cloned() };
        if let Some(old) = old {
            if !old.finished.load(Ordering::SeqCst) {
                info!(
                    run_id = %req.run_id,
                    old_attempt = %old.attempt_id,
                    new_attempt = %req.attempt_id,
                    "superseding active attempt"
                );
                old.cancel.store(true, Ordering::SeqCst);
                self.kill_child(&old).await;
                let old_usage = old.usage.lock().await.clone();
                self.settle(&old, "cancelled", None, old_usage).await;
            }
        }

        // 限额真正参与调度：total/per-engine 并发满 → 429 TOO_MANY_RUNS（可用 Retry-After 重试）。
        let limits_snapshot = self.limits.read().await.clone();
        {
            let mut admission = self.admission.lock().await;
            if !admission.admit(&req.runtime.engine, &limits_snapshot) {
                drop(admission);
                // 受理失败路径必须回滚占位，否则同一 attemptId 被永久卡住。
                self.rollback_accepted(&req.attempt_id, &fingerprint).await;
                let mut resp = err_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    "TOO_MANY_RUNS",
                    &format!(
                        "并发配额已满（total={}, per_engine={}）",
                        limits_snapshot.concurrency_total, limits_snapshot.concurrency_per_engine
                    ),
                );
                resp.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
                return resp;
            }
        }

        // 跨副本会话锁：同一 sessionId 同时只允许一个活跃 attempt（STALE_SESSION）。
        // 锁文件在共享 work_root 的 .session_locks/ 下；进程崩溃时由 OS 自动释放。
        let session_lock = {
            let mut guard = self.session_guard.lock().await;
            if guard.contains(&req.session_id) {
                drop(guard);
                self.rollback_session_failure(&req.runtime.engine, &req.attempt_id, &fingerprint)
                    .await;
                return err_response(StatusCode::CONFLICT, "STALE_SESSION", "会话锁被他人持有");
            }
            match self.work_root.acquire_session_lock(&req.session_id) {
                Ok(Some(lock)) => {
                    guard.insert(req.session_id.clone());
                    drop(guard);
                    lock
                }
                Ok(None) => {
                    drop(guard);
                    self.rollback_session_failure(
                        &req.runtime.engine,
                        &req.attempt_id,
                        &fingerprint,
                    )
                    .await;
                    return err_response(StatusCode::CONFLICT, "STALE_SESSION", "会话锁被他人持有");
                }
                Err(e) => {
                    drop(guard);
                    self.rollback_session_failure(
                        &req.runtime.engine,
                        &req.attempt_id,
                        &fingerprint,
                    )
                    .await;
                    return err_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "SESSION_LOCK_FAILED",
                        &e.to_string(),
                    );
                }
            }
        };

        // 目录三块分离（准入与锁都拿到后才建）：sessions/<sessionId>、runs/<runId>/{code,artifacts}
        let session_dir = match self.work_root.ensure_session_dir(&req.session_id) {
            Ok(d) => d,
            Err(e) => {
                drop(session_lock);
                self.session_guard.lock().await.remove(&req.session_id);
                self.rollback_session_failure(&req.runtime.engine, &req.attempt_id, &fingerprint)
                    .await;
                return err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "SESSION_DIR_FAILED",
                    &e.to_string(),
                );
            }
        };
        let dirs = match self.work_root.prepare(&req.run_id) {
            Ok(d) => d,
            Err(e) => {
                drop(session_lock);
                self.session_guard.lock().await.remove(&req.session_id);
                self.rollback_session_failure(&req.runtime.engine, &req.attempt_id, &fingerprint)
                    .await;
                return err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "WORKDIR_FAILED",
                    &e.to_string(),
                );
            }
        };

        let now = time::now_unix();
        let admin_deadline = now.saturating_add(limits_snapshot.timeout_seconds as i64);
        let effective_deadline_unix = req
            .runtime
            .deadline_at
            .as_deref()
            .and_then(time::parse_rfc3339)
            .unwrap_or(i64::MAX)
            .min(admin_deadline);
        let effective_budget_seconds = (req.runtime.budget_seconds.unwrap_or(30) as i64)
            .min(limits_snapshot.timeout_seconds as i64)
            .max(1);

        let handle = Arc::new(RunHandle {
            run_id: req.run_id.clone(),
            attempt_id: req.attempt_id.clone(),
            session_id: req.session_id.clone(),
            step: RwLock::new(req.step.clone()),
            runtime: req.runtime.clone(),
            status: RwLock::new("dispatching".to_string()),
            cancel: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            agent_session_id: RwLock::new(None),
            pid: AtomicU32::new(0),
            child: Mutex::new(None),
            dirs,
            session_dir,
            session_lock: Mutex::new(Some(session_lock)),
            mcp_completion: Mutex::new(None),
            mcp_fatal: Mutex::new(None),
            mcp_config_path: Mutex::new(None),
            event_log: Mutex::new(EventLog::default()),
            event_notify: tokio::sync::Notify::new(),
            pending_receipts: Mutex::new(HashMap::new()),
            receipt_results: Mutex::new(HashMap::new()),
            usage: Mutex::new(None),
            admission_released: AtomicBool::new(false),
            event_gate: Mutex::new(()),
            settled_emitted: AtomicBool::new(false),
            trace_id: req.trace_id.clone(),
            effective_budget_seconds,
            effective_deadline_unix,
            started_unix: now,
        });
        {
            let mut runs = self.runs.write().await;
            runs.insert(req.run_id.clone(), handle.clone());
        }
        info!(
            run_id = %req.run_id,
            attempt_id = %req.attempt_id,
            engine = %req.runtime.engine,
            "run accepted"
        );

        let sidecar = self.clone();
        tokio::spawn(async move {
            sidecar.drive(handle, engine_cfg).await;
        });

        (StatusCode::ACCEPTED, Json(receipt)).into_response()
    }

    /// 引擎驱动（**attempt 级**）：拉起进程 → 解析 JSONL → 按契约产出事件 → 回调平台。
    ///
    /// **多步推进**：平台在 `step_completed` 回执里回 `next` / `retry` 时会带回下一步的
    /// `StepSpec`；sidecar 换上新步骤继续跑——同一 `sessionId`、同一 `attemptId`、
    /// 新的 `stepRunId`。预算是 attempt 级的（契约 `Runtime.budgetSeconds`：
    /// 「整个 attempt 的执行预算，跨步骤累计，先到者为准」），所以多步共用同一份
    /// 预算与截止时间。
    async fn drive(self: Shared, handle: Arc<RunHandle>, engine_cfg: EngineConfig) {
        let budget = handle.effective_budget_seconds;
        let deadline = handle.effective_deadline_unix;
        let started = handle.started_unix;

        // MCP 工具桥（可选）：为本次 attempt 启动内部回执端点并生成引擎 MCP 配置
        let _mcp_bridge = if engine_cfg.tool_bridge.as_deref() == Some("mcp") {
            match self.start_mcp_bridge(&handle).await {
                Ok(guard) => Some(guard),
                Err(e) => {
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new("MCP_BRIDGE_FAILED", e)),
                        None,
                    )
                    .await;
                    return;
                }
            }
        } else {
            None
        };

        // 续跑历史校验（session 级恢复）：平台下发了 agentSessionId，但会话目录没有匹配的
        // 历史记录（session.json）→ 上报 SESSION_HISTORY_UNAVAILABLE，由平台决定是否改用
        // 全新上下文重派（events.md §6）。
        if let Some(want) = handle.runtime.agent_session_id.as_deref() {
            let matched = self
                .work_root
                .read_session_record(&handle.session_dir)
                .and_then(|r| r.agent_session_id)
                .map(|sid| sid == want)
                .unwrap_or(false);
            if !matched {
                self.settle(
                    &handle,
                    "failed",
                    Some(ProtocolError::new(
                        "SESSION_HISTORY_UNAVAILABLE",
                        format!("会话历史缺失或与 agentSessionId 不匹配: {want}"),
                    )),
                    None,
                )
                .await;
                return;
            }
        }

        // 心跳：整个 attempt 一条线程（步骤换了，心跳里的 stepRunId 跟着换）
        Self::spawn_heartbeat(&self, &handle);

        loop {
            match self
                .run_step(&handle, &engine_cfg, budget, deadline, started)
                .await
            {
                StepOutcome::Finish => {
                    let usage = handle.usage.lock().await.clone();
                    self.settle(&handle, "completed", None, usage).await;
                    return;
                }
                StepOutcome::Fail(error) => {
                    let usage = handle.usage.lock().await.clone();
                    self.settle(&handle, "failed", Some(error), usage).await;
                    return;
                }
                StepOutcome::Suspend => {
                    let usage = handle.usage.lock().await.clone();
                    self.settle(&handle, "suspended", None, usage).await;
                    return;
                }
                StepOutcome::Cancelled => {
                    let usage = handle.usage.lock().await.clone();
                    self.settle(&handle, "cancelled", None, usage).await;
                    return;
                }
                StepOutcome::Advance(step) => {
                    // 换下一步：工具边界与 stepRunId 都跟着新步骤走
                    *handle.step.write().await = *step;
                }
            }
        }
    }

    /// 心跳：租约由平台持有，sidecar 只能申请续租（整个 attempt 一条线程）。
    fn spawn_heartbeat(sidecar: &Shared, handle: &Arc<RunHandle>) {
        let hb_interval = handle.runtime.heartbeat_interval_seconds.unwrap_or(0);
        if hb_interval == 0 {
            return;
        }
        let hb_sidecar = sidecar.clone();
        let hb_handle = handle.clone();
        tokio::spawn(async move {
            let secs = Duration::from_secs(hb_interval as u64);
            loop {
                tokio::time::sleep(secs).await;
                if hb_handle.finished.load(Ordering::SeqCst)
                    || hb_handle.cancel.load(Ordering::SeqCst)
                {
                    return;
                }
                let ev = hb_handle.factory().await.event(EventKind::Heartbeat);
                let payload = serde_json::to_value(&ev).unwrap_or(Value::Null);
                if let Some(resp) = hb_sidecar.emit(&hb_handle, &payload).await {
                    if let Some(v) = resp.json() {
                        if v.get("command").and_then(Value::as_str) == Some("stop") {
                            hb_handle.cancel.store(true, Ordering::SeqCst);
                            hb_sidecar.kill_child(&hb_handle).await;
                            return;
                        }
                    }
                }
            }
        });
    }

    /// 执行**一步**：拉起进程 → 解析 JSONL → 交付结构化结果 → 由平台裁决。
    async fn run_step(
        self: &Shared,
        handle: &Arc<RunHandle>,
        engine_cfg: &EngineConfig,
        budget: i64,
        deadline: i64,
        started: i64,
    ) -> StepOutcome {
        // 预算跨步骤累计：这一步可能已经没时间了——不得再拉起引擎
        let now = time::now_unix();
        if now > deadline || now - started > budget {
            return StepOutcome::Fail(ProtocolError::new("TIMEOUT", "执行超出预算或截止时间"));
        }
        let Some(mut parser) = agent_sidecar_engine::by_name(&engine_cfg.parser) else {
            return StepOutcome::Fail(ProtocolError::new(
                "UNKNOWN_PARSER",
                format!("未知 parser: {}", engine_cfg.parser),
            ));
        };

        let step_snapshot = handle.step.read().await.clone();
        let mut cmd = Command::new(&engine_cfg.command[0]);
        let session_dir_str = handle.session_dir.to_string_lossy().into_owned();
        let mcp_config_str = handle
            .mcp_config_path
            .lock()
            .await
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        let args_ctx = CommandArgsCtx {
            step: &step_snapshot,
            session_id: &handle.session_id,
            agent_session_id: handle.runtime.agent_session_id.as_deref(),
            model_id: handle.runtime.model_id.as_deref(),
            base_url: handle.runtime.base_url.as_deref(),
            session_dir: Some(&session_dir_str),
            mcp_config: mcp_config_str.as_deref(),
        };
        cmd.args(engine_command_args(engine_cfg, &args_ctx));
        // 引擎 prompt 通过 argv 占位符/instruction_arg 或环境变量提供；默认关闭 stdin，
        // 避免像 pi -p 这类引擎等待 stdin EOF 而挂起。
        // 配了 `tool_bridge: "stdin"` 时才保持 stdin 管道，用于回注 tool_result。
        let tool_bridge_stdin = engine_cfg.tool_bridge.as_deref() == Some("stdin");
        if tool_bridge_stdin {
            cmd.stdin(Stdio::piped());
        } else {
            cmd.stdin(Stdio::null());
        }
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // 隔离工作目录：引擎 cwd 指向 code/，与会话目录/产物目录分离
        let _ = cmd.current_dir(&handle.dirs.code_dir);
        cmd.env("AGENT_SIDECAR_CODE_DIR", &handle.dirs.code_dir);
        cmd.env("AGENT_SIDECAR_ARTIFACT_DIR", &handle.dirs.artifact_dir);
        cmd.env("AGENT_SIDECAR_SESSION_DIR", &handle.session_dir);
        // 模型配置：平台下发的接入点与短期令牌，按引擎配置注入环境变量
        apply_model_env(&mut cmd, engine_cfg, &handle.runtime);
        // 引擎可通过环境变量读取当前步骤上下文（不写日志；不包含内部令牌）。
        cmd.env("AGENT_SIDECAR_INSTRUCTION", &step_snapshot.instruction);
        cmd.env("AGENT_SIDECAR_STEP_ID", &step_snapshot.step_id);
        cmd.env("AGENT_SIDECAR_STAGE_ID", &step_snapshot.stage_id);
        cmd.env("AGENT_SIDECAR_SESSION_ID", &handle.session_id);
        // 续跑：平台下发的引擎会话绑定（只在内存，不写日志）
        if let Some(sid) = handle.runtime.agent_session_id.as_deref() {
            cmd.env("AGENT_SIDECAR_AGENT_SESSION_ID", sid);
        }
        if let Some(input) = &step_snapshot.input {
            cmd.env("AGENT_SIDECAR_INPUT", input.to_string());
        }

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return StepOutcome::Fail(ProtocolError::new("ENGINE_SPAWN_FAILED", e.to_string()));
            }
        };
        let pid = child.id().unwrap_or(0);
        handle.pid.store(pid, Ordering::SeqCst);
        {
            let mut slot = handle.child.lock().await;
            *slot = Some(child);
        }
        // 存活记录：崩溃后靠它回收孤儿
        let _ = self.work_root.write_record(
            &handle.dirs.run_dir,
            &RunRecord {
                pid,
                run_id: handle.run_id.clone(),
                session_id: Some(handle.session_id.clone()),
                engine: Some(handle.runtime.engine.clone()),
                start_marker: process_start_marker(pid),
            },
        );
        *handle.status.write().await = "running".to_string();

        // 工具结果回注通道：取出引擎 stdin（仅 tool_bridge=stdin 时存在）
        let mut engine_stdin = {
            let mut slot = handle.child.lock().await;
            slot.as_mut().and_then(|c| c.stdin.take())
        };
        let stdout = {
            let mut slot = handle.child.lock().await;
            slot.as_mut().and_then(|c| c.stdout.take())
        };
        let Some(stdout) = stdout else {
            self.kill_child(handle).await;
            return StepOutcome::Fail(ProtocolError::new(
                "ENGINE_SPAWN_FAILED",
                "无法取得引擎 stdout",
            ));
        };
        // stderr 尾部诊断：失败时能看到引擎到底报了什么错；只保留尾部有限长度，不进日志。
        let stderr_tail: Arc<std::sync::Mutex<String>> =
            Arc::new(std::sync::Mutex::new(String::new()));
        let stderr = {
            let mut slot = handle.child.lock().await;
            slot.as_mut().and_then(|c| c.stderr.take())
        };
        if let Some(stderr) = stderr {
            let tail = stderr_tail.clone();
            tokio::spawn(async move {
                let mut err = stderr;
                let mut lines = BufReader::new(&mut err).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Ok(mut buf) = tail.lock() {
                        buf.push_str(&line);
                        buf.push('\n');
                        if buf.len() > 8192 {
                            let mut cut = buf.len() - 4096;
                            while cut < buf.len() && !buf.is_char_boundary(cut) {
                                cut += 1;
                            }
                            buf.drain(..cut);
                        }
                    }
                }
            });
        }
        let mut lines = BufReader::new(stdout).lines();
        // 可选 turn 文本合并（默认关闭）：窗口内合并连续文本增量，保持顺序与其他事件语义。
        let coalesce_ms = self.config.platform.stream_coalesce_ms;
        let coalesce_max = self.config.platform.stream_coalesce_max_bytes.max(1);
        let mut pending_text = String::new();
        let mut pending_since: Option<std::time::Instant> = None;

        loop {
            if handle.cancel.load(Ordering::SeqCst) {
                break;
            }
            if let Some((code, message)) = handle.mcp_fatal.lock().await.take() {
                self.kill_child(handle).await;
                return StepOutcome::Fail(ProtocolError::new(&code, message));
            }
            let now = time::now_unix();
            if now > deadline || now - started > budget {
                self.kill_child(handle).await;
                return StepOutcome::Fail(ProtocolError::new("TIMEOUT", "执行超出预算或截止时间"));
            }
            let remaining = (deadline.min(started + budget) - now).max(1) as u64;
            let wait = if coalesce_ms > 0 && !pending_text.is_empty() {
                let elapsed = pending_since.map(|t| t.elapsed()).unwrap_or_default();
                let until = Duration::from_millis(coalesce_ms)
                    .saturating_sub(elapsed)
                    .max(Duration::from_millis(1));
                until.min(Duration::from_secs(remaining))
            } else {
                Duration::from_secs(remaining)
            };
            let next = tokio::time::timeout(wait, lines.next_line()).await;
            let line = match next {
                Err(_) => {
                    if coalesce_ms > 0 && !pending_text.is_empty() {
                        // 合并窗口到点：flush 后继续读（预算耗尽会在下一轮头部检查收敛 TIMEOUT）
                        self.flush_turn_text(handle, &mut pending_text, &mut pending_since)
                            .await;
                        continue;
                    }
                    // 读超时：引擎长时间无输出
                    self.kill_child(handle).await;
                    return StepOutcome::Fail(ProtocolError::new(
                        "TIMEOUT",
                        "引擎长时间无输出，已终止",
                    ));
                }
                Ok(Ok(None)) => break, // EOF
                Ok(Err(e)) => {
                    // 读错误不得静默当成 EOF
                    self.kill_child(handle).await;
                    return StepOutcome::Fail(ProtocolError::new(
                        "AGENT_OUTPUT_INVALID",
                        format!("读取引擎输出失败: {e}"),
                    ));
                }
                Ok(Ok(Some(line))) => line,
            };
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            let events = match parser.feed(line) {
                Ok(evs) => evs,
                Err(e) => {
                    self.kill_child(handle).await;
                    return StepOutcome::Fail(ProtocolError::new(
                        "AGENT_OUTPUT_INVALID",
                        e.to_string(),
                    ));
                }
            };

            // 会话绑定：拿到 engine 会话 id 时告知平台，由平台持久化 binding
            // （多步时每步是新引擎进程 → 会话 id 会变 → 变了就重新上报）
            if let Some(sid) = parser.agent_session_id() {
                let already = handle.agent_session_id.read().await.as_deref() == Some(sid);
                if !already {
                    self.flush_turn_text(handle, &mut pending_text, &mut pending_since)
                        .await;
                    *handle.agent_session_id.write().await = Some(sid.to_string());
                    // 记录会话历史（session.json）：续跑前据此校验 SESSION_HISTORY_UNAVAILABLE
                    let _ = self.work_root.write_session_record(
                        &handle.session_dir,
                        &SessionRecord {
                            agent_session_id: Some(sid.to_string()),
                            run_id: Some(handle.run_id.clone()),
                            attempt_id: Some(handle.attempt_id.clone()),
                        },
                    );
                    let mut ev = handle.factory().await.event(EventKind::Turn);
                    ev.engine = Some(handle.runtime.engine.clone());
                    ev.agent_session_id = Some(sid.to_string());
                    let payload = serde_json::to_value(&ev).unwrap_or(Value::Null);
                    self.emit(handle, &payload).await;
                }
            }

            for ev in events {
                let agent_sidecar_core::EngineEvent::Text(text) = ev;
                if coalesce_ms == 0 {
                    self.emit_turn_text(handle, text).await;
                } else {
                    if pending_text.is_empty() {
                        pending_since = Some(std::time::Instant::now());
                    }
                    pending_text.push_str(&text);
                    if pending_text.len() >= coalesce_max {
                        self.flush_turn_text(handle, &mut pending_text, &mut pending_since)
                            .await;
                    }
                }
            }

            let tool_calls = parser.take_tool_calls();
            if !tool_calls.is_empty() {
                // 工具调用前先 flush 已合并文本，保持「文本在 tool_call 之前」的顺序
                self.flush_turn_text(handle, &mut pending_text, &mut pending_since)
                    .await;
            }
            for tc in tool_calls {
                let call = match self
                    .call_platform_tool(handle, &tc.tool_name, &tc.args)
                    .await
                {
                    Ok(call) => call,
                    Err(err) => {
                        self.kill_child(handle).await;
                        return StepOutcome::Fail(*err);
                    }
                };
                // 工具结果走 tool_call 的 HTTP 响应体（平台 → sidecar 方向），
                // 不反向发事件——否则同一份回执会被记两次。
                if tool_bridge_stdin {
                    if let Some(stdin) = engine_stdin.as_mut() {
                        let mut out = serde_json::Map::new();
                        out.insert("type".into(), json!("tool_result"));
                        out.insert("toolName".into(), json!(tc.tool_name));
                        if let Some(cb) = call.payload.get("callbackId").cloned() {
                            out.insert("callbackId".into(), cb);
                        }
                        if let Some(result) = call
                            .reply_value
                            .as_ref()
                            .and_then(|v| v.get("result"))
                            .cloned()
                        {
                            out.insert("result".into(), result);
                        }
                        if let Some(error) = call
                            .reply_value
                            .as_ref()
                            .and_then(|v| v.get("error"))
                            .cloned()
                        {
                            out.insert("error".into(), error);
                        }
                        let mut line = Value::Object(out).to_string();
                        line.push('\n');
                        let write = async {
                            stdin.write_all(line.as_bytes()).await?;
                            stdin.flush().await
                        }
                        .await;
                        if let Err(e) = write {
                            self.kill_child(handle).await;
                            return StepOutcome::Fail(ProtocolError::new(
                                "ENGINE_TOOL_BRIDGE_FAILED",
                                format!("向引擎 stdin 写入 tool_result 失败: {e}"),
                            ));
                        }
                    }
                }
            }
        }

        // 步骤读循环结束 → flush 剩余合并文本；再关掉引擎 stdin。
        self.flush_turn_text(handle, &mut pending_text, &mut pending_since)
            .await;
        drop(engine_stdin);

        // 等待引擎退出
        let exit_code = {
            let mut slot = handle.child.lock().await;
            match slot.as_mut() {
                Some(c) => c.wait().await.ok(),
                None => None,
            }
        };
        self.work_root.clear_record(&handle.dirs.run_dir);

        if handle.cancel.load(Ordering::SeqCst) {
            return StepOutcome::Cancelled;
        }
        if let Some((code, message)) = handle.mcp_fatal.lock().await.take() {
            return StepOutcome::Fail(ProtocolError::new(&code, message));
        }
        match exit_code {
            Some(code) if !code.success() => {
                let code_num = code.code().unwrap_or(-1);
                StepOutcome::Fail(ProtocolError::new(
                    "AGENT_EXIT_NONZERO",
                    format!("引擎退出码 {code_num}{}", stderr_suffix(&stderr_tail)),
                ))
            }
            None => StepOutcome::Fail(ProtocolError::new(
                "ENGINE_EXIT_UNKNOWN",
                "无法确认引擎退出状态",
            )),
            Some(_) => {
                // MCP 工具桥：引擎已通过 complete_step 工具交付结果（step_completed 已在桥处理器发过）
                if let Some(state) = handle.mcp_completion.lock().await.take() {
                    if let Some((code, message)) = state.error {
                        return StepOutcome::Fail(ProtocolError::new(&code, message));
                    }
                    return Self::decide_action(handle, state.action).await;
                }
                if !parser.finished() && !parser.finished_on_eof() {
                    return StepOutcome::Fail(ProtocolError::new(
                        "AGENT_OUTPUT_INVALID",
                        format!("引擎未给出结束标志{}", stderr_suffix(&stderr_tail)),
                    ));
                }
                self.complete_step(handle, parser.output_text(), parser.usage())
                    .await
            }
        }
    }

    /// 交付一步的结构化结果，交由平台裁决——系统流程与 agent 流程的唯一交接点。
    ///
    /// 裁决为 `next` / `retry` 时，回执里必须带下一步的 `StepSpec`：
    /// 带了就继续执行下一步（换新 `stepRunId`），没带就**显式失败**——不得谎报完成。
    async fn complete_step(
        self: &Shared,
        handle: &Arc<RunHandle>,
        output_text: Option<&str>,
        step_usage: Option<Usage>,
    ) -> StepOutcome {
        let mut status = CallbackEventStatus::MissingOutput;
        let mut output: Option<Value> = None;
        if let Some(text) = output_text {
            if let Ok(v) = serde_json::from_str::<Value>(text) {
                output = Some(v);
                status = CallbackEventStatus::Submitted;
            }
        }
        if let Some(u) = &step_usage {
            let mut acc = handle.usage.lock().await;
            merge_usage(&mut acc, u);
        }
        let mut e = handle.factory().await.event(EventKind::StepCompleted);
        e.status = Some(status);
        e.output = output.clone();
        e.usage = step_usage;
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        let reply = self.emit(handle, &payload).await;
        // fail-closed：step_completed 回执没拿到（投递失败 / 平台 4xx / 重试耗尽）→
        // 绝不能当成 finish 谎报完成；按平台不可达显式失败。
        let Some(reply) = reply else {
            return StepOutcome::Fail(ProtocolError::new(
                "PLATFORM_UNREACHABLE",
                "step_completed 回调未拿到回执（投递失败或平台返回非 2xx）",
            ));
        };
        let action = reply
            .json()
            .and_then(|v| v.get("stepAction").cloned())
            .filter(|v| v.is_object());
        Self::decide_action(handle, action).await
    }

    /// 平台裁决 → 下一步走向（普通输出交付与 MCP `complete_step` 共用）。
    async fn decide_action(handle: &Arc<RunHandle>, action: Option<Value>) -> StepOutcome {
        // 2xx 回执但平台没给 stepAction → 按 finish 收尾（v1/旧平台兼容语义）
        let Some(action) = action else {
            return StepOutcome::Finish;
        };
        // **不用生成物的 `StepAction` 反序列化**：它带着 `step` 字段，一旦 step 定义不合法，
        // 整个反序列化就会失败 → 裁决被当成「没有裁决」→ 静默按 finish 收尾——那是在谎报完成。
        // 这里只取 `action` 字段（字符串），下一步定义单独按 `StepSpec` 解析。
        match action.get("action").and_then(Value::as_str) {
            Some("next") => Self::advance(handle, &action, false).await,
            Some("retry") => Self::advance(handle, &action, true).await,
            Some("fail") => {
                StepOutcome::Fail(ProtocolError::new("STEP_FAILED", "平台裁决该步骤失败"))
            }
            Some("suspend") => StepOutcome::Suspend,
            // 未知取值按 finish 处理：契约 §9 要求消费方容忍未知枚举值
            _ => StepOutcome::Finish,
        }
    }

    /// 平台要求继续：校验下一步定义，然后换上新步骤继续执行。
    ///
    /// `next` = 业务的下一步；`retry` = 同一步重试。两者在 sidecar 侧是**同一条路径**：
    /// 跑回执里给的那一步，只是 `stepRunId` 必须换新（契约：下一步、业务重试、
    /// 中断恢复均分配新 id）——**是同一步还是下一步，由平台说了算**。
    async fn advance(handle: &Arc<RunHandle>, action: &Value, retry: bool) -> StepOutcome {
        let Some(raw_step) = action.get("step") else {
            // 没带下一步定义 → 显式失败（不谎报完成）
            return StepOutcome::Fail(ProtocolError::new(
                if retry {
                    "STEP_RETRY_MISSING_STEP"
                } else {
                    "STEP_NEXT_UNSUPPORTED"
                },
                if retry {
                    "平台要求 retry 但回执未带步骤定义（step）"
                } else {
                    "平台要求 next 但回执未带下一步定义（step）"
                },
            ));
        };
        let step: StepSpec = match serde_json::from_value(raw_step.clone()) {
            Ok(s) => s,
            Err(e) => {
                return StepOutcome::Fail(ProtocolError::new(
                    "STEP_SPEC_INVALID",
                    format!("平台回执里的步骤定义不合法: {e}"),
                ))
            }
        };
        let current_step_run_id = handle.step.read().await.step_run_id.clone();
        if step.step_run_id == current_step_run_id {
            return StepOutcome::Fail(ProtocolError::new(
                "STEP_RUN_ID_REUSED",
                "下一步的 stepRunId 必须换新（契约：下一步/业务重试/中断恢复均分配新 id）",
            ));
        }
        StepOutcome::Advance(Box::new(step))
    }

    async fn release_admission(&self, handle: &RunHandle) {
        if handle.admission_released.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut admission = self.admission.lock().await;
        admission.release(&handle.runtime.engine);
    }

    /// 终态上报（只发一次，且是事件的最后一条）。
    async fn settle(
        &self,
        handle: &Arc<RunHandle>,
        runtime_status: &str,
        error: Option<ProtocolError>,
        usage: Option<Usage>,
    ) {
        self.release_admission(handle).await;
        // 整个「检查 finished + 置位 + 发送」都在事件闸门内完成：并发调用者（取消 / kill_all /
        // drive 任务）必须等 settled 真正发完才返回，不会出现「先退进程、settled 还没发出去」。
        let _gate = handle.event_gate.lock().await;
        if handle.finished.swap(true, Ordering::SeqCst) {
            return;
        }
        *handle.status.write().await = runtime_status.to_string();
        // 契约：引擎进程与会话锁清理**完成后**才发 settled（此处先释放会话锁）。
        let _ = handle.session_lock.lock().await.take();
        self.session_guard.lock().await.remove(&handle.session_id);
        match runtime_status {
            "completed" => self
                .metrics
                .settled_completed
                .fetch_add(1, Ordering::Relaxed),
            "cancelled" => self
                .metrics
                .settled_cancelled
                .fetch_add(1, Ordering::Relaxed),
            "suspended" => self
                .metrics
                .settled_suspended
                .fetch_add(1, Ordering::Relaxed),
            _ => self.metrics.settled_failed.fetch_add(1, Ordering::Relaxed),
        };
        let mut e = handle.factory().await.event(EventKind::Settled);
        e.runtime_status = Some(match runtime_status {
            "completed" => CallbackEventRuntimeStatus::Completed,
            "cancelled" => CallbackEventRuntimeStatus::Cancelled,
            "suspended" => CallbackEventRuntimeStatus::Suspended,
            _ => CallbackEventRuntimeStatus::Failed,
        });
        e.error = error;
        e.usage = usage;
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        if self.delivery == DeliveryMode::Sse {
            if !handle.settled_emitted.swap(true, Ordering::SeqCst) {
                append_sse_event(handle, &payload).await;
                self.metrics
                    .callbacks_delivered
                    .fetch_add(1, Ordering::Relaxed);
            }
            // 唤醒并清空等待回执的 waiter（None → 收尾/失败）
            let mut pending = handle.pending_receipts.lock().await;
            for (_, (_, tx)) in pending.drain() {
                let _ = tx.send(None);
            }
            drop(pending);
            handle.event_notify.notify_waiters();
        } else if !handle.settled_emitted.swap(true, Ordering::SeqCst) {
            self.send_callback("settled", &payload.to_string()).await;
        }
        info!(
            run_id = %handle.run_id,
            attempt_id = %handle.attempt_id,
            status = runtime_status,
            "run settled"
        );

        // 终态历史有界：只留最近的一部分 handle，防止长期 1:N 运行下内存无限增长。
        let mut runs = self.runs.write().await;
        if runs.len() > 256 {
            let excess = runs.len() - 256;
            let evict: Vec<String> = runs
                .iter()
                .filter(|(id, h)| {
                    id.as_str() != handle.run_id.as_str() && h.finished.load(Ordering::SeqCst)
                })
                .map(|(id, _)| id.clone())
                .take(excess)
                .collect();
            for id in evict {
                runs.remove(&id);
            }
        }
    }

    async fn kill_child(&self, handle: &Arc<RunHandle>) {
        {
            let mut slot = handle.child.lock().await;
            if let Some(child) = slot.as_mut() {
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
            *slot = None;
        }
        self.work_root.clear_record(&handle.dirs.run_dir);
    }

    /// 启动 MCP 工具桥的内部回执端点，并写出本次 attempt 的 MCP 配置文件。
    async fn start_mcp_bridge(
        self: &Shared,
        handle: &Arc<RunHandle>,
    ) -> Result<BridgeGuard, String> {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(|e| format!("绑定 MCP 桥内部端口失败: {e}"))?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let token = format!("{}{}", ids::run_id(), ids::run_id());
        let state = BridgeState {
            sidecar: self.clone(),
            handle: handle.clone(),
            token: token.clone(),
        };
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, bridge_router(state)).await;
        });
        let exe = match std::env::current_exe() {
            Ok(p) => p.to_string_lossy().into_owned(),
            Err(e) => {
                task.abort();
                return Err(format!("无法定位 sidecar 可执行文件: {e}"));
            }
        };
        let cfg_path = handle.dirs.run_dir.join("mcp.json");
        let cfg = json!({
            "mcpServers": {
                "platform": {
                    "command": exe,
                    "args": ["mcp-bridge"],
                    "env": {
                        "AGENT_SIDECAR_BRIDGE_URL": format!("http://{addr}"),
                        "AGENT_SIDECAR_BRIDGE_TOKEN": token
                    },
                    "exposure": "direct",
                    "timeout": 3600
                }
            }
        });
        if let Err(e) = std::fs::write(
            &cfg_path,
            serde_json::to_vec_pretty(&cfg).unwrap_or_default(),
        ) {
            task.abort();
            return Err(format!("写 mcp.json 失败: {e}"));
        }
        *handle.mcp_config_path.lock().await = Some(cfg_path);
        Ok(BridgeGuard { task })
    }

    /// 退出时杀光所有 run（不变式：先于 HTTP 关闭）。
    ///
    /// 对被中止的活跃 run **并发 best-effort 补发 `settled{cancelled}`**（每 run 封顶 2s），
    /// 让平台不必干等租约过期；平台不可达也不拖住退出流程。
    pub async fn kill_all(self: &Arc<Self>) -> usize {
        let runs: Vec<Arc<RunHandle>> = self.runs.read().await.values().cloned().collect();
        let mut killed = 0;
        let mut tasks = Vec::new();
        for handle in runs {
            let alive = {
                let mut slot = handle.child.lock().await;
                match slot.as_mut() {
                    Some(c) => c.try_wait().ok().flatten().is_none(),
                    None => false,
                }
            };
            if alive {
                killed += 1;
            }
            // 先置 cancel 再杀进程：否则 drive 任务可能先看到 EOF/cancel=false，
            // 把这次退出误判成引擎异常退出（ENGINE_EXIT_UNKNOWN → failed）。
            handle.cancel.store(true, Ordering::SeqCst);
            self.kill_child(&handle).await;
            self.release_admission(&handle).await;
            let sc = self.clone();
            let h = handle.clone();
            tasks.push(tokio::spawn(async move {
                // 永远调 settle（幂等）：若 drive 任务已置 finished==true 且正在发 settled，
                // 这里会等它把 settled 发完（同一事件闸门），保证进程退出前不会截断上报。
                let usage = h.usage.lock().await.clone();
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    sc.settle(&h, "cancelled", None, usage),
                )
                .await;
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
        if killed > 0 {
            info!(killed, "shutdown: killed active runs");
        }
        killed
    }
}

// ── MCP 桥（tool_bridge=mcp）内部端点 ──────────────────────────────────

struct BridgeGuard {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for BridgeGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
struct BridgeState {
    sidecar: Shared,
    handle: Arc<RunHandle>,
    token: String,
}

fn bridge_router(state: BridgeState) -> Router {
    Router::new()
        .route("/step-info", post(bridge_step_info))
        .route("/tool-call", post(bridge_tool_call))
        .route("/complete-step", post(bridge_complete_step))
        .with_state(state)
}

fn bridge_authorized(state: &BridgeState, headers: &HeaderMap) -> bool {
    match bearer_token(headers) {
        Some(t) => constant_time_eq(t.as_bytes(), state.token.as_bytes()),
        None => false,
    }
}

async fn bridge_step_info(State(state): State<BridgeState>, headers: HeaderMap) -> Response {
    if !bridge_authorized(&state, &headers) {
        return err_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "bridge token 无效",
        );
    }
    let step = state.handle.step.read().await.clone();
    let mut tools: Vec<Value> = step
        .tools
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "description": t.description,
                "inputSchema": t.input_schema,
            })
        })
        .collect();
    tools.push(json!({
        "name": "complete_step",
        "description": "交付本步的结构化结果并结束步骤：参数必须符合 outputSchema。",
        "inputSchema": step.output_schema,
    }));
    ok_json(json!({ "tools": tools }))
}

#[derive(Debug, Deserialize)]
struct BridgeToolCallReq {
    #[serde(rename = "toolName")]
    tool_name: String,
    #[serde(default)]
    args: Value,
}

async fn bridge_tool_call(
    State(state): State<BridgeState>,
    headers: HeaderMap,
    Json(body): Json<BridgeToolCallReq>,
) -> Response {
    if !bridge_authorized(&state, &headers) {
        return err_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "bridge token 无效",
        );
    }
    let args = if body.args.is_null() {
        json!({})
    } else {
        body.args
    };
    match state
        .sidecar
        .call_platform_tool(&state.handle, &body.tool_name, &args)
        .await
    {
        Ok(call) => ok_json(json!({ "ok": true, "reply": call.reply_value })),
        Err(err) => {
            *state.handle.mcp_fatal.lock().await = Some((err.code.clone(), err.message.clone()));
            ok_json(json!({
                "ok": false,
                "error": { "code": err.code, "message": err.message }
            }))
        }
    }
}

#[derive(Debug, Deserialize)]
struct BridgeCompleteReq {
    #[serde(default)]
    output: Value,
}

async fn bridge_complete_step(
    State(state): State<BridgeState>,
    headers: HeaderMap,
    Json(body): Json<BridgeCompleteReq>,
) -> Response {
    if !bridge_authorized(&state, &headers) {
        return err_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "bridge token 无效",
        );
    }
    let handle = &state.handle;
    let mut slot = handle.mcp_completion.lock().await;
    if slot.is_some() {
        return ok_json(json!({
            "ok": false,
            "error": { "code": "STEP_ALREADY_COMPLETED", "message": "complete_step 已调用" }
        }));
    }
    let mut e = handle.factory().await.event(EventKind::StepCompleted);
    e.status = Some(CallbackEventStatus::Submitted);
    e.output = Some(body.output);
    let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
    match state.sidecar.emit(handle, &payload).await {
        None => {
            let msg = "step_completed 回调未拿到回执（投递失败或平台返回非 2xx）".to_string();
            *slot = Some(McpCompletion {
                action: None,
                error: Some(("PLATFORM_UNREACHABLE".to_string(), msg.clone())),
            });
            ok_json(json!({
                "ok": false,
                "error": { "code": "PLATFORM_UNREACHABLE", "message": msg }
            }))
        }
        Some(reply) => {
            let action = reply
                .json()
                .and_then(|v| v.get("stepAction").cloned())
                .filter(|v| v.is_object());
            let action_name = action.as_ref().and_then(|a| a.get("action")).cloned();
            *slot = Some(McpCompletion {
                action,
                error: None,
            });
            ok_json(json!({ "ok": true, "action": action_name }))
        }
    }
}

// ── HTTP 处理器 ─────────────────────────────────────────────────────────

async fn post_runs(
    State(sc): State<Shared>,
    body: Result<Json<RunRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    sc.dispatch(body).await
}

#[derive(Debug, Deserialize)]
struct AttemptQuery {
    #[serde(rename = "attemptId", default)]
    attempt_id: Option<String>,
}

async fn get_run(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    Query(query): Query<AttemptQuery>,
) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    // 指定 attempt：本实例只跟踪最新 attempt，指定值不匹配 → 404（与「缺省返回最近一次」一致）
    if let Some(want) = query.attempt_id.as_deref() {
        if want != handle.attempt_id {
            return err_response(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                &format!(
                    "{run_id} 的 attempt {want} 不在本实例（当前 attempt={}）",
                    handle.attempt_id
                ),
            );
        }
    }
    let status = handle.status.read().await.clone();
    let agent_session_id = handle.agent_session_id.read().await.clone();
    let view = RunView {
        run_id: handle.run_id.clone(),
        attempt_id: handle.attempt_id.clone(),
        step_run_id: Some(handle.step.read().await.step_run_id.clone()),
        session_id: Some(handle.session_id.clone()),
        status: map_run_status(&status),
        lease_until: None,
        engine: Some(handle.runtime.engine.clone()),
        agent_session_id,
        pid: Some(handle.pid.load(Ordering::SeqCst)),
        started_at: Some(time::format_rfc3339(handle.started_unix)),
        usage: handle.usage.lock().await.clone(),
    };
    ok_json(view)
}

async fn post_heartbeat(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    body: Option<Json<Value>>,
) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    if handle.finished.load(Ordering::SeqCst) {
        return err_response(StatusCode::CONFLICT, "STALE_ATTEMPT", "执行已结束");
    }
    let lease = handle.runtime.heartbeat_interval_seconds.unwrap_or(5) * 4;
    let until = time::format_rfc3339(time::now_unix() + lease as i64);
    // 平台→sidecar 的 stop 通道（SSE 模式无回调响应体，心跳/取消均可下发 stop）
    let stop = body
        .as_ref()
        .and_then(|b| b.0.get("command"))
        .and_then(Value::as_str)
        == Some("stop");
    if stop {
        handle.cancel.store(true, Ordering::SeqCst);
        sc.kill_child(&handle).await;
        let usage = handle.usage.lock().await.clone();
        sc.settle(&handle, "cancelled", None, usage).await;
        return ok_json(HeartbeatReceipt {
            protocol_version: PROTOCOL_VERSION,
            command: HeartbeatReceiptCommand::Stop,
            lease_until: Some(until),
        });
    }
    ok_json(HeartbeatReceipt {
        protocol_version: PROTOCOL_VERSION,
        command: HeartbeatReceiptCommand::Continue,
        lease_until: Some(until),
    })
}

async fn post_cancel(State(sc): State<Shared>, AxumPath(run_id): AxumPath<String>) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    // 已终态的 run 不能再「取消」：返回 STALE_ATTEMPT（契约：执行已失效）。
    if handle.finished.load(Ordering::SeqCst) {
        return err_response(StatusCode::CONFLICT, "STALE_ATTEMPT", "执行已结束");
    }
    handle.cancel.store(true, Ordering::SeqCst);
    sc.kill_child(&handle).await;
    let usage = handle.usage.lock().await.clone();
    sc.settle(&handle, "cancelled", None, usage).await;
    (
        StatusCode::ACCEPTED,
        Json(AcceptReceipt {
            protocol_version: PROTOCOL_VERSION,
            run_id: handle.run_id.clone(),
            attempt_id: handle.attempt_id.clone(),
            status: ACCEPT_RECEIPT_STATUS.to_string(),
        }),
    )
        .into_response()
}

async fn get_capabilities(State(sc): State<Shared>) -> Response {
    let engines: Vec<EngineCapability> = sc
        .config
        .engines
        .iter()
        .map(|(name, cfg)| EngineCapability {
            name: name.clone(),
            version: None,
            parser: Some(cfg.parser.clone()),
            available: true,
            supports_resume: Some(!cfg.resume_args.is_empty()),
            model_source: Some(match cfg.effective_model_source() {
                ModelSource::Engine => EngineCapabilityModelSource::Engine,
                ModelSource::Platform => EngineCapabilityModelSource::Platform,
            }),
        })
        .collect();
    let limits = (*sc.limits.read().await).clone();
    ok_json(Capabilities {
        protocol_versions: SUPPORTED_PROTOCOL_VERSIONS.to_vec(),
        engines,
        schema_keywords: vec![
            "type".to_string(),
            "properties".to_string(),
            "required".to_string(),
            "additionalProperties".to_string(),
            "items".to_string(),
            "minItems".to_string(),
            "maxItems".to_string(),
            "description".to_string(),
            "minimum".to_string(),
            "maximum".to_string(),
            "minLength".to_string(),
            "maxLength".to_string(),
            "enum".to_string(),
        ],
        limits: Some(limits),
    })
}

async fn get_admin_engines(State(sc): State<Shared>) -> Response {
    let engines: Vec<EngineCapability> = sc
        .config
        .engines
        .iter()
        .map(|(name, cfg)| EngineCapability {
            name: name.clone(),
            version: None,
            parser: Some(cfg.parser.clone()),
            available: true,
            supports_resume: Some(!cfg.resume_args.is_empty()),
            model_source: Some(match cfg.effective_model_source() {
                ModelSource::Engine => EngineCapabilityModelSource::Engine,
                ModelSource::Platform => EngineCapabilityModelSource::Platform,
            }),
        })
        .collect();
    ok_json(json!({"items": engines}))
}

async fn get_admin_runs(State(sc): State<Shared>) -> Response {
    let handles: Vec<Arc<RunHandle>> = sc.runs.read().await.values().cloned().collect();
    let mut items = Vec::new();
    for handle in handles {
        let status = handle.status.read().await.clone();
        items.push(json!({
            "runId": handle.run_id,
            "attemptId": handle.attempt_id,
            "sessionId": handle.session_id,
            "status": status,
        }));
    }
    ok_json(json!({"items": items}))
}

async fn post_admin_kill(State(sc): State<Shared>, AxumPath(run_id): AxumPath<String>) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    if handle.finished.load(Ordering::SeqCst) {
        return err_response(StatusCode::CONFLICT, "STALE_ATTEMPT", "执行已结束");
    }
    handle.cancel.store(true, Ordering::SeqCst);
    sc.kill_child(&handle).await;
    let usage = handle.usage.lock().await.clone();
    sc.settle(&handle, "cancelled", None, usage).await;
    (
        StatusCode::ACCEPTED,
        Json(AcceptReceipt {
            protocol_version: PROTOCOL_VERSION,
            run_id: handle.run_id.clone(),
            attempt_id: handle.attempt_id.clone(),
            status: ACCEPT_RECEIPT_STATUS.to_string(),
        }),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct LimitsBody {
    #[serde(rename = "concurrencyTotal")]
    concurrency_total: Option<u32>,
    #[serde(rename = "concurrencyPerEngine")]
    concurrency_per_engine: Option<u32>,
    #[serde(rename = "timeoutSeconds")]
    timeout_seconds: Option<u32>,
}

async fn put_admin_limits(State(sc): State<Shared>, Json(body): Json<LimitsBody>) -> Response {
    {
        let mut limits = sc.limits.write().await;
        if let Some(v) = body.concurrency_total {
            limits.concurrency_total = v;
        }
        if let Some(v) = body.concurrency_per_engine {
            limits.concurrency_per_engine = v;
        }
        if let Some(v) = body.timeout_seconds {
            limits.timeout_seconds = v;
        }
    }
    let limits = (*sc.limits.read().await).clone();
    ok_json(limits)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

fn auth_allows(config: &Config, headers: &HeaderMap) -> bool {
    let Some(auth) = config.auth.as_ref() else {
        return true;
    };
    if auth.bearer_tokens.is_empty() {
        return true;
    }
    let Some(token) = bearer_token(headers) else {
        return false;
    };
    auth.bearer_tokens
        .iter()
        .any(|allowed| constant_time_eq(allowed.as_bytes(), token.as_bytes()))
}

async fn auth_middleware(State(sc): State<Shared>, request: Request, next: Next) -> Response {
    // /healthz 始终公开；其余 /v1/*（含 admin）在配置 auth.bearer_tokens 后要求 Bearer。
    if request.uri().path() == "/healthz" || auth_allows(&sc.config, request.headers()) {
        next.run(request).await
    } else {
        let mut resp = err_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "缺少或无效的 Bearer token",
        );
        resp.headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        resp
    }
}

// ── SSE 交付模式：事件流与回执端点 ──────────────────────────────────────

#[derive(Debug, Deserialize)]
struct EventsQuery {
    #[serde(default)]
    after: Option<u64>,
    #[serde(default)]
    wait: Option<u64>,
}

async fn get_run_events(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    Query(q): Query<EventsQuery>,
    headers: HeaderMap,
) -> Response {
    if sc.delivery != DeliveryMode::Sse {
        return err_response(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "仅 platform.delivery=sse 提供事件流",
        );
    }
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    let header_after = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    let after = q.after.or(header_after).unwrap_or(0);
    let wait_ms = q.wait.unwrap_or(30_000).min(60_000);
    let deadline = std::time::Instant::now() + Duration::from_millis(wait_ms);
    loop {
        let notify = handle.event_notify.notified();
        tokio::pin!(notify);
        notify.as_mut().enable();
        {
            let log = handle.event_log.lock().await;
            let items: Vec<Value> = log
                .items
                .iter()
                .filter(|(seq, _)| *seq > after)
                .map(|(seq, ev)| json!({"seq": seq, "event": ev}))
                .collect();
            if !items.is_empty() || log.settled_seen {
                let last = items
                    .last()
                    .and_then(|v| v.get("seq"))
                    .and_then(Value::as_u64)
                    .unwrap_or(after);
                return ok_json(json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "runId": handle.run_id,
                    "items": items,
                    "nextSeq": last,
                    "settled": log.settled_seen,
                }));
            }
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            break;
        }
        let _ = tokio::time::timeout(deadline - now, notify).await;
    }
    ok_json(json!({
        "protocolVersion": PROTOCOL_VERSION,
        "runId": handle.run_id,
        "items": [],
        "nextSeq": after,
        "settled": false,
    }))
}

/// 解析一条 SSE 回执：按 callbackId 幂等（同体重放原 ack / 异体 409），并唤醒等待者。
async fn resolve_sse_receipt(
    handle: &Arc<RunHandle>,
    callback_id: &str,
    expected: PendingKind,
    body_fp: String,
    receipt: Value,
) -> Result<Value, Response> {
    {
        let results = handle.receipt_results.lock().await;
        if let Some((prev_fp, prev_ack)) = results.get(callback_id) {
            if *prev_fp == body_fp {
                return Ok(prev_ack.clone());
            }
            return Err(err_response(
                StatusCode::CONFLICT,
                "IDEMPOTENCY_CONFLICT",
                "同一 callbackId 收到不同回执请求体",
            ));
        }
    }
    let entry = {
        let mut pending = handle.pending_receipts.lock().await;
        match pending.get(callback_id) {
            Some((k, _)) if *k == expected => pending.remove(callback_id),
            Some(_) => {
                return Err(err_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_PAYLOAD",
                    "callbackId 对应的等待类型不匹配",
                ))
            }
            None => {
                return Err(err_response(
                    StatusCode::NOT_FOUND,
                    "NOT_FOUND",
                    "没有等待该 callbackId 回执的调用",
                ))
            }
        }
    };
    let ack =
        json!({ "protocolVersion": PROTOCOL_VERSION, "callbackId": callback_id, "ack": true });
    {
        let mut results = handle.receipt_results.lock().await;
        results.insert(callback_id.to_string(), (body_fp, ack.clone()));
        while results.len() > 512 {
            if let Some(k) = results.keys().next().cloned() {
                results.remove(&k);
            }
        }
    }
    if let Some((_, tx)) = entry {
        let _ = tx.send(Some(receipt));
    }
    Ok(ack)
}

async fn post_tool_result(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if sc.delivery != DeliveryMode::Sse {
        return err_response(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "仅 platform.delivery=sse 支持事件流回执",
        );
    }
    let Ok(Json(value)) = body else {
        return err_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_PAYLOAD",
            "请求体不是合法 JSON",
        );
    };
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    let Some(cb) = value.get("callbackId").and_then(Value::as_str) else {
        return err_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_PAYLOAD",
            "缺少 callbackId",
        );
    };
    let mut receipt = serde_json::Map::new();
    receipt.insert("protocolVersion".into(), json!(PROTOCOL_VERSION));
    receipt.insert("callbackId".into(), json!(cb));
    if let Some(r) = value.get("result") {
        receipt.insert("result".into(), r.clone());
    }
    if let Some(e) = value.get("error") {
        receipt.insert("error".into(), e.clone());
    }
    let fp = value.to_string();
    match resolve_sse_receipt(&handle, cb, PendingKind::Tool, fp, Value::Object(receipt)).await {
        Ok(ack) => ok_json(ack),
        Err(resp) => resp,
    }
}

async fn post_step_action(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    if sc.delivery != DeliveryMode::Sse {
        return err_response(
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "仅 platform.delivery=sse 支持事件流回执",
        );
    }
    let Ok(Json(value)) = body else {
        return err_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_PAYLOAD",
            "请求体不是合法 JSON",
        );
    };
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    let fp = value.to_string();
    let (cb, step_action) = if let Some(cb) = value.get("callbackId").and_then(Value::as_str) {
        let Some(sa) = value.get("stepAction").cloned() else {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                "缺少 stepAction",
            );
        };
        if !sa.is_object() {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                "stepAction 必须是对象",
            );
        }
        (cb.to_string(), sa)
    } else {
        if !value.is_object() {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_PAYLOAD",
                "StepAction 必须是对象",
            );
        }
        let pending = handle.pending_receipts.lock().await;
        let steps: Vec<String> = pending
            .iter()
            .filter(|(_, (k, _))| *k == PendingKind::Step)
            .map(|(id, _)| id.clone())
            .collect();
        drop(pending);
        if steps.len() != 1 {
            return err_response(
                StatusCode::CONFLICT,
                "STALE_ATTEMPT",
                "没有唯一的待裁决 step_completed",
            );
        }
        (steps[0].clone(), value.clone())
    };
    let receipt = json!({
        "protocolVersion": PROTOCOL_VERSION,
        "callbackId": cb,
        "stepAction": step_action
    });
    match resolve_sse_receipt(&handle, &cb, PendingKind::Step, fp, receipt).await {
        Ok(_) => ok_json(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "callbackId": cb,
            "ack": true
        })),
        Err(resp) => resp,
    }
}

/// Prometheus 文本格式的轻量指标（进程内计数，不跨重启持久化）。
async fn get_metrics(State(sc): State<Shared>) -> Response {
    let active = sc.admission.lock().await.total;
    let m = &sc.metrics;
    let body = format!(
        "# HELP sidecar_runs_active 当前活跃（已准入）的 run 数\n\
# TYPE sidecar_runs_active gauge\n\
sidecar_runs_active {active}\n\
# HELP sidecar_runs_settled_total 已收敛 run 计数\n\
# TYPE sidecar_runs_settled_total counter\n\
sidecar_runs_settled_total{{status=\"completed\"}} {c}\n\
sidecar_runs_settled_total{{status=\"failed\"}} {f}\n\
sidecar_runs_settled_total{{status=\"cancelled\"}} {x}\n\
sidecar_runs_settled_total{{status=\"suspended\"}} {s}\n\
# HELP sidecar_callbacks_total 回调投递计数\n\
# TYPE sidecar_callbacks_total counter\n\
sidecar_callbacks_total{{outcome=\"delivered\"}} {d}\n\
sidecar_callbacks_total{{outcome=\"failed\"}} {e}\n",
        c = m.settled_completed.load(Ordering::Relaxed),
        f = m.settled_failed.load(Ordering::Relaxed),
        x = m.settled_cancelled.load(Ordering::Relaxed),
        s = m.settled_suspended.load(Ordering::Relaxed),
        d = m.callbacks_delivered.load(Ordering::Relaxed),
        e = m.callbacks_failed.load(Ordering::Relaxed),
    );
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// 组装 HTTP 路由。
pub fn router(state: Shared) -> Router {
    let protected = Router::new()
        .route("/v1/runs", post(post_runs))
        .route("/v1/runs/:run_id", get(get_run))
        .route("/v1/runs/:run_id/heartbeat", post(post_heartbeat))
        .route("/v1/runs/:run_id/cancel", post(post_cancel))
        .route("/v1/runs/:run_id/events", get(get_run_events))
        .route("/v1/runs/:run_id/tool-result", post(post_tool_result))
        .route("/v1/runs/:run_id/step-action", post(post_step_action))
        .route("/v1/capabilities", get(get_capabilities))
        .route("/v1/admin/engines", get(get_admin_engines))
        .route("/v1/admin/runs", get(get_admin_runs))
        .route("/v1/admin/runs/:run_id/kill", post(post_admin_kill))
        .route("/v1/admin/limits", put(put_admin_limits))
        .route("/metrics", get(get_metrics))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));
    protected
        .route("/healthz", get(|| async { Json(json!({"ok": true})) }))
        .with_state(state)
}

/// 便于测试与外部引用：生成一个新的 run 标识。
pub fn new_run_id() -> String {
    ids::run_id()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime_with(
        model_id: Option<&str>,
        base_url: Option<&str>,
        token: Option<&str>,
    ) -> Runtime {
        Runtime {
            engine: "pi".to_string(),
            engine_version: None,
            model_id: model_id.map(str::to_string),
            base_url: base_url.map(str::to_string),
            model_token: token.map(str::to_string),
            budget_seconds: Some(30),
            deadline_at: Some("2026-12-13T00:00:00Z".to_string()),
            heartbeat_interval_seconds: Some(5),
            max_tokens: Some(1024),
            max_cost: None,
            agent_session_id: None,
        }
    }

    fn engine_with_model_env() -> EngineConfig {
        EngineConfig {
            command: vec!["pi".to_string()],
            parser: "pi".to_string(),
            model_env: Some(ModelEnv {
                model: Some("PI_MODEL".to_string()),
                base_url: Some("PI_BASE_URL".to_string()),
                token: Some("PI_API_KEY".to_string()),
            }),
            model_source: None,
            instruction_arg: false,
            tool_bridge: None,
            resume_args: Vec::new(),
        }
    }

    #[test]
    fn 模型配置按引擎声明注入环境变量() {
        let cfg = engine_with_model_env();
        let runtime = runtime_with(
            Some("gpt-4o-mini"),
            Some("https://gw.example/v1"),
            Some("tok-123"),
        );
        let pairs = model_env_pairs(&cfg, &runtime);
        assert_eq!(
            pairs,
            vec![
                ("PI_MODEL".to_string(), "gpt-4o-mini".to_string()),
                (
                    "PI_BASE_URL".to_string(),
                    "https://gw.example/v1".to_string()
                ),
                ("PI_API_KEY".to_string(), "tok-123".to_string()),
            ]
        );
    }

    #[test]
    fn 平台没下发的字段不注入() {
        let cfg = engine_with_model_env();
        let runtime = runtime_with(Some("gpt-4o-mini"), None, None);
        let pairs = model_env_pairs(&cfg, &runtime);
        assert_eq!(
            pairs,
            vec![("PI_MODEL".to_string(), "gpt-4o-mini".to_string())]
        );
    }

    #[test]
    fn 引擎没配映射就沿用它自己的模型配置() {
        let cfg = EngineConfig {
            command: vec!["pi".to_string()],
            parser: "pi".to_string(),
            model_env: None,
            model_source: None,
            instruction_arg: false,
            tool_bridge: None,
            resume_args: Vec::new(),
        };
        let runtime = runtime_with(
            Some("gpt-4o-mini"),
            Some("https://gw.example/v1"),
            Some("tok"),
        );
        assert!(model_env_pairs(&cfg, &runtime).is_empty());
    }

    #[test]
    fn 同时受理_v1_与_v2() {
        assert!(SUPPORTED_PROTOCOL_VERSIONS.contains(&1));
        assert!(SUPPORTED_PROTOCOL_VERSIONS.contains(&PROTOCOL_VERSION));
        assert_eq!(PROTOCOL_VERSION, 2);
        assert!(!SUPPORTED_PROTOCOL_VERSIONS.contains(&99));
    }

    #[tokio::test]
    async fn 注入的环境变量真的进了子进程() {
        let cfg = engine_with_model_env();
        let runtime = runtime_with(
            Some("gpt-4o-mini"),
            Some("https://gw.example/v1"),
            Some("tok-123"),
        );
        let mut cmd = if cfg!(unix) {
            let mut c = Command::new("sh");
            c.args(["-c", "echo $PI_MODEL $PI_BASE_URL $PI_API_KEY"]);
            c
        } else {
            let mut c = Command::new("cmd");
            // 用空格分隔——「|」在 cmd 里是管道符。
            c.args(["/C", "echo %PI_MODEL% %PI_BASE_URL% %PI_API_KEY%"]);
            c
        };
        cmd.stdout(Stdio::piped()).stderr(Stdio::null());
        apply_model_env(&mut cmd, &cfg, &runtime);

        let output = cmd.output().await.expect("子进程应当跑起来");
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains("gpt-4o-mini"), "模型没进环境：{text}");
        assert!(
            text.contains("https://gw.example/v1"),
            "接入点没进环境：{text}"
        );
        assert!(text.contains("tok-123"), "令牌没进环境：{text}");
    }
}

#[cfg(test)]
mod generic_config_tests {
    use super::*;

    #[test]
    fn auth_is_optional_and_accepts_configured_bearer() {
        let no_auth: Config = serde_json::from_str(
            r#"{"platform":{"callback_url":"http://127.0.0.1:1/cb"},"engines":{}}"#,
        )
        .unwrap();
        assert!(auth_allows(&no_auth, &HeaderMap::new()));

        let cfg: Config = serde_json::from_str(
            r#"{"platform":{"callback_url":"http://127.0.0.1:1/cb"},"engines":{},"auth":{"bearer_tokens":["s3cr3t"]}}"#,
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        assert!(!auth_allows(&cfg, &headers));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer s3cr3t"),
        );
        assert!(auth_allows(&cfg, &headers));
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong"),
        );
        assert!(!auth_allows(&cfg, &headers));
    }

    #[test]
    fn admission_enforces_total_and_per_engine_limits() {
        let limits = Limits {
            concurrency_total: 2,
            concurrency_per_engine: 1,
            timeout_seconds: 60,
        };
        let mut admission = Admission::default();
        assert!(admission.admit("pi", &limits));
        assert!(
            !admission.admit("pi", &limits),
            "per-engine limit must reject"
        );
        assert!(admission.admit("codex", &limits));
        assert!(
            !admission.admit("claude", &limits),
            "total limit must reject"
        );
        admission.release("pi");
        assert!(admission.admit("pi", &limits));
        admission.release("codex");
        admission.release("pi");
        assert_eq!(admission.total, 0);
        assert!(admission.by_engine.is_empty());
    }
}

#[cfg(test)]
mod instruction_arg_tests {
    use super::*;

    fn step() -> StepSpec {
        serde_json::from_value(json!({
            "stageId": "s1",
            "stepId": "p1",
            "stepRunId": "sr1",
            "instruction": "fix bug",
            "input": {"path": "a.rs"},
            "tools": [],
            "outputSchema": {}
        }))
        .unwrap()
    }

    fn engine(command: &[&str], instruction_arg: bool) -> EngineConfig {
        EngineConfig {
            command: command.iter().map(|s| s.to_string()).collect(),
            parser: "generic".into(),
            model_env: None,
            model_source: None,
            instruction_arg,
            tool_bridge: None,
            resume_args: Vec::new(),
        }
    }

    #[test]
    fn placeholders_are_substituted() {
        let cfg = engine(
            &[
                "pi",
                "-p",
                "{{instruction}}",
                "--input",
                "{{input}}",
                "{{stepRunId}}",
            ],
            false,
        );
        let args = test_args(&cfg, &step(), "sess-1", None, None, None, None);
        assert_eq!(args[0], "-p");
        assert_eq!(args[1], "fix bug");
        assert_eq!(args[4], "sr1");
    }

    #[test]
    fn instruction_arg_appends_and_legacy_does_not_inject() {
        let step = step();
        let with_arg = test_args(
            &engine(&["codex", "exec", "--json"], true),
            &step,
            "s",
            None,
            None,
            None,
            None,
        );
        assert_eq!(with_arg.last().map(String::as_str), Some("fix bug"));
        let legacy = test_args(
            &engine(&["fake_agent"], false),
            &step,
            "s",
            None,
            None,
            None,
            None,
        );
        assert!(legacy.is_empty());
    }

    #[test]
    fn instruction_arg_does_not_duplicate_placeholder() {
        // 同时配占位符与 instruction_arg=true：占位符已传过 instruction，不得再追加一次
        let cfg = engine(&["pi", "-p", "{{instruction}}"], true);
        let args = test_args(&cfg, &step(), "s", None, None, None, None);
        assert_eq!(args, vec!["-p".to_string(), "fix bug".to_string()]);
    }

    #[test]
    fn resume_args_appended_only_with_agent_session_id() {
        let mut cfg = engine(&["pi", "--print"], false);
        cfg.resume_args = vec!["--session-id".into(), "{{agentSessionId}}".into()];
        let first = test_args(&cfg, &step(), "s", None, None, None, None);
        assert_eq!(
            first,
            vec!["--print".to_string()],
            "首次执行不得追加 resume_args"
        );
        let resumed = test_args(&cfg, &step(), "s", Some("as-1"), None, None, None);
        assert_eq!(
            resumed,
            vec![
                "--print".to_string(),
                "--session-id".to_string(),
                "as-1".to_string()
            ]
        );
    }

    #[test]
    fn model_source_mode_inference_and_validation() {
        // 无注入通道 → engine 自配（v1 兼容）
        assert_eq!(
            engine(&["pi", "--print"], false).effective_model_source(),
            ModelSource::Engine
        );
        // 配了 model_env 或模型占位符 → platform 平台下发
        let mut with_env = engine(&["pi", "--print"], false);
        with_env.model_env = Some(ModelEnv {
            model: Some("M".into()),
            base_url: None,
            token: None,
        });
        assert_eq!(with_env.effective_model_source(), ModelSource::Platform);
        assert!(with_env.validate_model_source().is_ok());
        let with_ph = engine(&["pi", "--model", "{{modelId}}"], false);
        assert_eq!(with_ph.effective_model_source(), ModelSource::Platform);

        // 显式 platform 但无注入通道 → 启动期报错（fail-fast）
        let mut bad = engine(&["pi"], false);
        bad.model_source = Some(ModelSource::Platform);
        assert!(bad.validate_model_source().is_err());
        // 显式 engine 却配了 model_env → 冲突报错
        let mut bad2 = with_env.clone();
        bad2.model_source = Some(ModelSource::Engine);
        assert!(bad2.validate_model_source().is_err());
        // 显式 engine 且无通道 → 合法
        let mut ok_engine = engine(&["pi"], false);
        ok_engine.model_source = Some(ModelSource::Engine);
        assert!(ok_engine.validate_model_source().is_ok());
    }

    #[test]
    fn model_placeholders_render_only_in_platform_mode() {
        let cfg = engine(
            &["cli", "--model", "{{modelId}}", "--base-url", "{{baseUrl}}"],
            false,
        );
        let args = test_args(
            &cfg,
            &step(),
            "s",
            None,
            Some("gpt-x"),
            Some("https://gw.example/v1"),
            None,
        );
        assert_eq!(args[1], "gpt-x");
        assert_eq!(args[3], "https://gw.example/v1");
        // 平台字段缺失 → 渲染为空串（不残留占位符字面量）
        let empty = test_args(&cfg, &step(), "s", None, None, None, None);
        assert_eq!(empty[1], "");
        assert_eq!(empty[3], "");
    }

    #[test]
    fn session_dir_placeholder_renders_for_multi_turn_engines() {
        let cfg = engine(
            &[
                "pi",
                "--session-dir",
                "{{sessionDir}}",
                "--id",
                "{{sessionId}}",
            ],
            false,
        );
        let args = test_args(
            &cfg,
            &step(),
            "ses-1",
            None,
            None,
            None,
            Some("/w/sessions/ses-1"),
        );
        assert_eq!(args[1], "/w/sessions/ses-1");
        assert_eq!(args[3], "ses-1");
    }

    #[test]
    fn run_status_maps_contract_enum() {
        assert_eq!(
            map_run_status("completed"),
            RunViewStatus::Succeeded,
            "settle 写 completed，RunView 必须报 succeeded"
        );
        assert_eq!(map_run_status("suspended"), RunViewStatus::Waiting);
        assert_eq!(map_run_status("failed"), RunViewStatus::Failed);
        assert_eq!(map_run_status("cancelled"), RunViewStatus::Cancelled);
    }
}
