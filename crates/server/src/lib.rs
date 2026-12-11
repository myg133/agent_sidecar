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

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use agent_sidecar_contracts::*;
use agent_sidecar_core::platform_client::{HttpResponse, PlatformClient};
use agent_sidecar_core::{ids, time, EventFactory};
use agent_sidecar_lifecycle::{RunRecord, WorkRoot};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock};

// ── 配置 ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
pub struct PlatformConfig {
    #[serde(rename = "callback_url")]
    pub callback_url: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EngineConfig {
    pub command: Vec<String>,
    #[serde(default = "default_parser")]
    pub parser: String,
}

fn default_parser() -> String {
    "pi".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub platform: PlatformConfig,
    #[serde(default)]
    pub engines: HashMap<String, EngineConfig>,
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
    pub step: StepSpec,
    pub runtime: Runtime,
    pub status: RwLock<String>,
    pub cancel: AtomicBool,
    pub finished: AtomicBool,
    pub agent_session_id: RwLock<Option<String>>,
    pub pid: AtomicU32,
    pub child: Mutex<Option<Child>>,
    pub work_dir: PathBuf,
    pub replies: Mutex<HashMap<String, Value>>,
}

impl RunHandle {
    pub fn factory(&self) -> EventFactory {
        EventFactory::new(
            &self.run_id,
            &self.attempt_id,
            Some(&self.step.step_run_id),
            Some(&self.session_id),
            Some(&self.run_id),
        )
    }
}

// ── sidecar 主体 ────────────────────────────────────────────────────────

pub struct Sidecar {
    pub config: Config,
    pub client: PlatformClient,
    pub runs: RwLock<HashMap<String, Arc<RunHandle>>>,
    /// attemptId → (受理回执, 请求体指纹)：受理幂等
    pub accepted: Mutex<HashMap<String, (AcceptReceipt, String)>>,
    pub limits: RwLock<Limits>,
    pub work_root: WorkRoot,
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

impl Sidecar {
    pub fn new(options: &SidecarOptions) -> Result<Self, String> {
        let raw = std::fs::read_to_string(&options.config_path).map_err(|e| e.to_string())?;
        let config: Config = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
        let client = PlatformClient::new(&config.platform.callback_url)?;
        let work_root = WorkRoot::new(&options.work_root).map_err(|e| e.to_string())?;
        Ok(Self {
            config,
            client,
            runs: RwLock::new(HashMap::new()),
            accepted: Mutex::new(HashMap::new()),
            limits: RwLock::new(Limits::default()),
            work_root,
        })
    }

    /// 回调平台：带幂等键的一条消息 → 回执。
    async fn emit(&self, _handle: &RunHandle, event: &Value) -> Option<HttpResponse> {
        self.client.post(&event.to_string()).await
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
        if req.protocol_version != PROTOCOL_VERSION {
            return err_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "UNSUPPORTED_VERSION",
                &format!("仅支持 protocolVersion={PROTOCOL_VERSION}"),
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

        // 受理幂等：同 attemptId 同体重送返回原回执；异体 409
        let fingerprint = serde_json::to_string(&req).unwrap_or_default();
        {
            let accepted = self.accepted.lock().await;
            if let Some((receipt, prev)) = accepted.get(&req.attempt_id) {
                if *prev == fingerprint {
                    return (StatusCode::ACCEPTED, Json(receipt.clone())).into_response();
                }
                return err_response(
                    StatusCode::CONFLICT,
                    "IDEMPOTENCY_CONFLICT",
                    "attemptId 已被不同请求体占用",
                );
            }
        }

        let work_dir = match self.work_root.prepare(&req.run_id) {
            Ok(d) => d,
            Err(e) => {
                return err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "WORKDIR_FAILED",
                    &e.to_string(),
                )
            }
        };

        let handle = Arc::new(RunHandle {
            run_id: req.run_id.clone(),
            attempt_id: req.attempt_id.clone(),
            session_id: req.session_id.clone(),
            step: req.step.clone(),
            runtime: req.runtime.clone(),
            status: RwLock::new("dispatching".to_string()),
            cancel: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            agent_session_id: RwLock::new(None),
            pid: AtomicU32::new(0),
            child: Mutex::new(None),
            work_dir,
            replies: Mutex::new(HashMap::new()),
        });
        {
            let mut runs = self.runs.write().await;
            runs.insert(req.run_id.clone(), handle.clone());
        }
        let receipt = AcceptReceipt {
            protocol_version: PROTOCOL_VERSION,
            run_id: req.run_id.clone(),
            attempt_id: req.attempt_id.clone(),
            status: ACCEPT_RECEIPT_STATUS.to_string(),
        };
        {
            let mut accepted = self.accepted.lock().await;
            accepted.insert(req.attempt_id.clone(), (receipt.clone(), fingerprint));
        }

        let sidecar = self.clone();
        tokio::spawn(async move {
            sidecar.drive(handle, engine_cfg).await;
        });

        (StatusCode::ACCEPTED, Json(receipt)).into_response()
    }

    /// 引擎驱动：拉起进程 → 解析 JSONL → 按契约产出事件 → 回调平台。
    async fn drive(self: Shared, handle: Arc<RunHandle>, engine_cfg: EngineConfig) {
        let Some(mut parser) = agent_sidecar_engine::by_name(&engine_cfg.parser) else {
            self.settle(
                &handle,
                "failed",
                Some(ProtocolError::new(
                    "UNKNOWN_PARSER",
                    format!("未知 parser: {}", engine_cfg.parser),
                )),
                None,
            )
            .await;
            return;
        };

        let mut cmd = Command::new(&engine_cfg.command[0]);
        cmd.args(&engine_cfg.command[1..]);
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        // 隔离工作目录
        let _ = cmd.current_dir(&handle.work_dir);

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                self.settle(
                    &handle,
                    "failed",
                    Some(ProtocolError::new("ENGINE_SPAWN_FAILED", e.to_string())),
                    None,
                )
                .await;
                return;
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
            &handle.work_dir,
            &RunRecord {
                pid,
                run_id: handle.run_id.clone(),
                session_id: Some(handle.session_id.clone()),
                engine: Some(handle.runtime.engine.clone()),
            },
        );
        *handle.status.write().await = "running".to_string();

        // 心跳：租约由平台持有，sidecar 只能申请续租
        let hb_interval = handle.runtime.heartbeat_interval_seconds.unwrap_or(0);
        if hb_interval > 0 {
            let hb_sidecar = self.clone();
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
                    let ev = hb_handle.factory().event(EventKind::Heartbeat);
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

        // 预算与截止时间
        let budget = handle.runtime.budget_seconds.unwrap_or(30) as i64;
        let deadline = handle
            .runtime
            .deadline_at
            .as_deref()
            .and_then(time::parse_rfc3339)
            .unwrap_or(i64::MAX);
        let started = time::now_unix();

        let stdout = {
            let mut slot = handle.child.lock().await;
            slot.as_mut().and_then(|c| c.stdout.take())
        };
        let Some(stdout) = stdout else {
            self.settle(
                &handle,
                "failed",
                Some(ProtocolError::new(
                    "ENGINE_SPAWN_FAILED",
                    "无法取得引擎 stdout",
                )),
                None,
            )
            .await;
            return;
        };
        let mut lines = BufReader::new(stdout).lines();

        loop {
            if handle.cancel.load(Ordering::SeqCst) {
                break;
            }
            let now = time::now_unix();
            if now > deadline || now - started > budget {
                self.kill_child(&handle).await;
                self.settle(
                    &handle,
                    "failed",
                    Some(ProtocolError::new("TIMEOUT", "执行超出预算或截止时间")),
                    None,
                )
                .await;
                return;
            }
            let remaining = (deadline.min(started + budget) - now).max(1) as u64;
            let next =
                tokio::time::timeout(Duration::from_secs(remaining), lines.next_line()).await;
            let line = match next {
                Err(_) => {
                    // 读超时：引擎长时间无输出
                    self.kill_child(&handle).await;
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new("TIMEOUT", "引擎长时间无输出，已终止")),
                        None,
                    )
                    .await;
                    return;
                }
                Ok(Ok(None)) => break, // EOF
                Ok(Err(_)) => break,   // 读错误
                Ok(Ok(Some(line))) => line,
            };
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            let events = match parser.feed(line) {
                Ok(evs) => evs,
                Err(e) => {
                    self.kill_child(&handle).await;
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new("AGENT_OUTPUT_INVALID", e.to_string())),
                        None,
                    )
                    .await;
                    return;
                }
            };

            // 会话绑定：首次拿到 engine 会话 id 时告知平台，由平台持久化 binding
            if let Some(sid) = parser.agent_session_id() {
                let already = handle.agent_session_id.read().await.is_some();
                if !already {
                    *handle.agent_session_id.write().await = Some(sid.to_string());
                    let mut ev = handle.factory().event(EventKind::Turn);
                    ev.engine = Some(handle.runtime.engine.clone());
                    ev.agent_session_id = Some(sid.to_string());
                    let payload = serde_json::to_value(&ev).unwrap_or(Value::Null);
                    self.emit(&handle, &payload).await;
                }
            }

            for ev in events {
                let agent_sidecar_core::EngineEvent::Text(text) = ev;
                let mut e = handle.factory().event(EventKind::Turn);
                e.text = Some(text);
                let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
                self.emit(&handle, &payload).await;
            }

            for tc in parser.take_tool_calls() {
                // 工具边界：只能调用本步声明过的工具
                let declared: Vec<String> =
                    handle.step.tools.iter().map(|t| t.name.clone()).collect();
                if !declared.is_empty() && !declared.contains(&tc.tool_name) {
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new(
                            "TOOL_NOT_DECLARED",
                            format!("工具未在本步声明: {}", tc.tool_name),
                        )),
                        None,
                    )
                    .await;
                    self.kill_child(&handle).await;
                    return;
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
                if let Some(obj) = tc.args.as_object() {
                    if BANNED.iter().any(|k| obj.contains_key(*k)) {
                        self.settle(
                            &handle,
                            "failed",
                            Some(ProtocolError::new(
                                "TOOL_ARGS_FORBIDDEN",
                                "工具入参携带了执行标识或回调地址",
                            )),
                            None,
                        )
                        .await;
                        self.kill_child(&handle).await;
                        return;
                    }
                }
                let mut e = handle.factory().event(EventKind::ToolCall);
                e.tool_name = Some(tc.tool_name.clone());
                e.args = Some(tc.args.clone());
                let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
                let reply = self.emit(&handle, &payload).await;
                let Some(reply) = reply else {
                    self.kill_child(&handle).await;
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new("PLATFORM_UNREACHABLE", "平台回调失败")),
                        None,
                    )
                    .await;
                    return;
                };
                // 工具结果走 tool_call 的 HTTP 响应体（**平台 → sidecar 方向**），
                // sidecar **不**再把它作为事件反向发回平台——否则同一份回执会被记两次。
                let _ = reply.json();
            }
        }

        // 等待引擎退出
        let exit_code = {
            let mut slot = handle.child.lock().await;
            match slot.as_mut() {
                Some(c) => c.wait().await.ok(),
                None => None,
            }
        };
        self.work_root.clear_record(&handle.work_dir);

        if handle.cancel.load(Ordering::SeqCst) {
            self.settle(&handle, "cancelled", None, None).await;
            return;
        }
        match exit_code {
            Some(code) if !code.success() => {
                let code_num = code.code().unwrap_or(-1);
                self.settle(
                    &handle,
                    "failed",
                    Some(ProtocolError::new(
                        "AGENT_EXIT_NONZERO",
                        format!("引擎退出码 {code_num}"),
                    )),
                    None,
                )
                .await;
            }
            None => {
                self.settle(
                    &handle,
                    "failed",
                    Some(ProtocolError::new(
                        "ENGINE_EXIT_UNKNOWN",
                        "无法确认引擎退出状态",
                    )),
                    None,
                )
                .await;
            }
            Some(_) => {
                if !parser.finished() {
                    self.settle(
                        &handle,
                        "failed",
                        Some(ProtocolError::new(
                            "AGENT_OUTPUT_INVALID",
                            "引擎未给出结束标志",
                        )),
                        None,
                    )
                    .await;
                    return;
                }
                self.complete_step(&handle, parser.output_text()).await;
            }
        }
    }

    /// 交付一步的结构化结果，交由平台裁决——系统流程与 agent 流程的唯一交接点。
    async fn complete_step(self: &Shared, handle: &Arc<RunHandle>, output_text: Option<&str>) {
        let mut status = CallbackEventStatus::MissingOutput;
        let mut output: Option<Value> = None;
        if let Some(text) = output_text {
            if let Ok(v) = serde_json::from_str::<Value>(text) {
                output = Some(v);
                status = CallbackEventStatus::Submitted;
            }
        }
        let mut e = handle.factory().event(EventKind::StepCompleted);
        e.status = Some(status);
        e.output = output.clone();
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        let reply = self.emit(handle, &payload).await;

        let action = reply
            .as_ref()
            .and_then(|r| r.json())
            .and_then(|v| v.get("stepAction").cloned())
            .and_then(|v| serde_json::from_value::<StepAction>(v).ok());
        let act = action.map(|a| a.action).unwrap_or(StepActionAction::Finish);

        match act {
            StepActionAction::Fail => {
                self.settle(
                    handle,
                    "failed",
                    Some(ProtocolError::new("STEP_FAILED", "平台裁决该步骤失败")),
                    None,
                )
                .await;
            }
            StepActionAction::Retry => {
                self.settle(
                    handle,
                    "failed",
                    Some(ProtocolError::new(
                        "STEP_RETRY_REQUESTED",
                        "平台要求重试（参考实现未实现多步重试）",
                    )),
                    None,
                )
                .await;
            }
            StepActionAction::Suspend => {
                // 平台已登记等待条件：清理并释放会话锁，run 保持可恢复
                self.settle(handle, "suspended", None, None).await;
            }
            StepActionAction::Next => {
                // 平台要继续下一步；参考实现只做单步——不得静默当成完成
                self.settle(
                    handle,
                    "failed",
                    Some(ProtocolError::new(
                        "STEP_NEXT_UNSUPPORTED",
                        "参考实现未实现多步推进",
                    )),
                    None,
                )
                .await;
            }
            _ => {
                self.settle(handle, "completed", None, None).await;
            }
        }
    }

    /// 终态上报（只发一次）。
    async fn settle(
        &self,
        handle: &Arc<RunHandle>,
        runtime_status: &str,
        error: Option<ProtocolError>,
        usage: Option<Usage>,
    ) {
        if handle.finished.swap(true, Ordering::SeqCst) {
            return;
        }
        *handle.status.write().await = runtime_status.to_string();
        let mut e = handle.factory().event(EventKind::Settled);
        e.runtime_status = Some(match runtime_status {
            "completed" => CallbackEventRuntimeStatus::Completed,
            "cancelled" => CallbackEventRuntimeStatus::Cancelled,
            "suspended" => CallbackEventRuntimeStatus::Suspended,
            _ => CallbackEventRuntimeStatus::Failed,
        });
        e.error = error;
        e.usage = usage;
        let payload = serde_json::to_value(&e).unwrap_or(Value::Null);
        self.emit(handle, &payload).await;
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
        self.work_root.clear_record(&handle.work_dir);
    }

    /// 退出时杀光所有 run（不变式：先于 HTTP 关闭）。
    pub async fn kill_all(&self) -> usize {
        let runs: Vec<Arc<RunHandle>> = self.runs.read().await.values().cloned().collect();
        let mut killed = 0;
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
            self.kill_child(&handle).await;
        }
        killed
    }
}

// ── HTTP 处理器 ─────────────────────────────────────────────────────────

async fn post_runs(
    State(sc): State<Shared>,
    body: Result<Json<RunRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    sc.dispatch(body).await
}

async fn get_run(State(sc): State<Shared>, AxumPath(run_id): AxumPath<String>) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    let status = handle.status.read().await.clone();
    let agent_session_id = handle.agent_session_id.read().await.clone();
    let view = RunView {
        run_id: handle.run_id.clone(),
        attempt_id: handle.attempt_id.clone(),
        step_run_id: Some(handle.step.step_run_id.clone()),
        session_id: Some(handle.session_id.clone()),
        status: match status.as_str() {
            "dispatching" => RunViewStatus::Dispatching,
            "running" => RunViewStatus::Running,
            "settling" => RunViewStatus::Settling,
            "waiting" => RunViewStatus::Waiting,
            "succeeded" => RunViewStatus::Succeeded,
            "failed" => RunViewStatus::Failed,
            "cancelled" => RunViewStatus::Cancelled,
            _ => RunViewStatus::Dispatching,
        },
        lease_until: None,
        engine: Some(handle.runtime.engine.clone()),
        agent_session_id,
        pid: Some(handle.pid.load(Ordering::SeqCst)),
        started_at: None,
        usage: None,
    };
    ok_json(view)
}

async fn post_callbacks(
    State(sc): State<Shared>,
    AxumPath(run_id): AxumPath<String>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(value)) = body else {
        return err_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_PAYLOAD",
            "请求体不是合法 JSON",
        );
    };
    if let Some(cb) = value.get("callbackId").and_then(Value::as_str) {
        let handle = { sc.runs.read().await.get(&run_id).cloned() };
        if let Some(handle) = handle {
            handle
                .replies
                .lock()
                .await
                .insert(cb.to_string(), value.clone());
        }
    }
    ok_json(json!({
        "protocolVersion": PROTOCOL_VERSION,
        "callbackId": value.get("callbackId").cloned().unwrap_or(Value::Null),
        "ack": true
    }))
}

async fn post_heartbeat(State(sc): State<Shared>, AxumPath(run_id): AxumPath<String>) -> Response {
    let handle = { sc.runs.read().await.get(&run_id).cloned() };
    let Some(handle) = handle else {
        return err_response(StatusCode::NOT_FOUND, "NOT_FOUND", &run_id);
    };
    if handle.finished.load(Ordering::SeqCst) {
        return err_response(StatusCode::CONFLICT, "STALE_ATTEMPT", "执行已结束");
    }
    let lease = handle.runtime.heartbeat_interval_seconds.unwrap_or(5) * 4;
    let until = time::format_rfc3339(time::now_unix() + lease as i64);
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
    handle.cancel.store(true, Ordering::SeqCst);
    sc.kill_child(&handle).await;
    sc.settle(&handle, "cancelled", None, None).await;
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
            supports_resume: None,
        })
        .collect();
    let limits = (*sc.limits.read().await).clone();
    ok_json(Capabilities {
        protocol_versions: vec![PROTOCOL_VERSION],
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
            supports_resume: None,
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
    handle.cancel.store(true, Ordering::SeqCst);
    sc.kill_child(&handle).await;
    sc.settle(&handle, "cancelled", None, None).await;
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

/// 组装 HTTP 路由。
pub fn router(state: Shared) -> Router {
    Router::new()
        .route("/v1/runs", post(post_runs))
        .route("/v1/runs/:run_id", get(get_run))
        .route("/v1/runs/:run_id/callbacks", post(post_callbacks))
        .route("/v1/runs/:run_id/heartbeat", post(post_heartbeat))
        .route("/v1/runs/:run_id/cancel", post(post_cancel))
        .route("/v1/capabilities", get(get_capabilities))
        .route("/v1/admin/engines", get(get_admin_engines))
        .route("/v1/admin/runs", get(get_admin_runs))
        .route("/v1/admin/runs/:run_id/kill", post(post_admin_kill))
        .route("/v1/admin/limits", put(put_admin_limits))
        .route("/healthz", get(|| async { Json(json!({"ok": true})) }))
        .with_state(state)
}

/// 便于测试与外部引用：生成一个新的 run 标识。
pub fn new_run_id() -> String {
    ids::run_id()
}
