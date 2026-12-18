//! L1 运行时的**纯逻辑**部分：时间、标识、引擎抽象、平台回调客户端。
//!
//! `core` 不碰网络与文件系统（除 HTTP 客户端外），因此协议语义可被穷举单测，
//! 且未来任何语言都能照着重写一份（架构方案 §3.22 ②）。

pub mod ids;
pub mod platform_client;
pub mod time;

use agent_sidecar_contracts::{CallbackEvent, EventKind, Id, ProtocolError, Usage};
/// 引擎解析错误：解析失败必须显式报错，不得静默丢弃。
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("JSONL 解析失败: {0}")]
    Json(String),
    #[error("记录缺少 type 字段")]
    MissingType,
    #[error("记录缺少必要字段: {0}")]
    MissingField(&'static str),
}

/// 引擎产生的事件。
#[derive(Debug, Clone, PartialEq)]
pub enum EngineEvent {
    /// 文本增量（粒度由 parser 决定，客户端不得假设逐字）。
    Text(String),
}

/// 引擎请求的一次工具调用。
#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub tool_name: String,
    pub args: serde_json::Value,
}

/// 外部 agent 输出解析器。
///
/// 加新 agent 优先「只改配置」（选一个内置 parser）；格式确实不同才实现本 trait。
pub trait Parser: Send + Sync {
    /// 解析一行 JSONL。返回引擎事件；解析失败必须返回 Err。
    fn feed(&mut self, line: &str) -> Result<Vec<EngineEvent>, ParseError>;
    /// 引擎侧会话 id（会话映射存平台侧，由 sidecar 上报）。
    fn agent_session_id(&self) -> Option<&str>;
    /// 本步的结构化产出原文（通常是 JSON 字符串）。
    fn output_text(&self) -> Option<&str>;
    /// 引擎是否已给出结束标志。
    fn finished(&self) -> bool;
    /// EOF 是否等价于正常结束（`raw_text` 这类没有显式结束标志的 parser）。
    fn finished_on_eof(&self) -> bool {
        false
    }
    /// 引擎自报的用量（JSONL 里的 usage）；没有则 None。
    fn usage(&self) -> Option<Usage> {
        None
    }
    /// 取出待发起的工具调用。
    fn take_tool_calls(&mut self) -> Vec<ToolCall>;
}

/// 一次回调的本地构造器：保证信封字段齐全、幂等键稳定。
pub struct EventFactory {
    pub run_id: Id,
    pub attempt_id: Id,
    pub step_run_id: Option<Id>,
    pub session_id: Option<Id>,
    pub trace_id: Option<Id>,
}

impl EventFactory {
    pub fn new(
        run_id: &str,
        attempt_id: &str,
        step_run_id: Option<&str>,
        session_id: Option<&str>,
        trace_id: Option<&str>,
    ) -> Self {
        Self {
            run_id: run_id.to_string(),
            attempt_id: attempt_id.to_string(),
            step_run_id: step_run_id.map(str::to_string),
            session_id: session_id.map(str::to_string),
            trace_id: trace_id.map(str::to_string),
        }
    }

    /// 构造一条事件，并附带新的 `callbackId`（逻辑回调幂等键）。
    pub fn event(&self, kind: EventKind) -> CallbackEvent {
        CallbackEvent {
            protocol_version: agent_sidecar_contracts::PROTOCOL_VERSION,
            kind,
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
            step_run_id: self.step_run_id.clone(),
            session_id: self.session_id.clone(),
            trace_id: self.trace_id.clone(),
            callback_id: Some(ids::callback_id()),
            text: None,
            stop_reason: None,
            engine: None,
            agent_session_id: None,
            display: None,
            status: None,
            output: None,
            tool_name: None,
            args: None,
            result: None,
            runtime_status: None,
            error: None,
            usage: None,
        }
    }

    /// 构造一条带**固定** callbackId 的事件（重送时必须复用原 id 与原请求体）。
    pub fn event_with(&self, kind: EventKind, callback_id: &str) -> CallbackEvent {
        let mut ev = self.event(kind);
        ev.callback_id = Some(callback_id.to_string());
        ev
    }
}

/// 统一错误体（契约里 `{error:{code,message}}`）。
pub fn error_body(code: &str, message: &str) -> serde_json::Value {
    serde_json::json!({ "error": { "code": code, "message": message } })
}

/// 统一错误体 + 明细。
pub fn error_body_with(code: &str, message: &str, details: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "error": { "code": code, "message": message, "details": details } })
}

/// 把内部错误转成契约错误体。
pub fn protocol_error(code: &str, message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_carries_idempotency_key() {
        let f = EventFactory::new("run_1", "att_1", Some("sr_1"), Some("ses_1"), Some("run_1"));
        let ev = f.event(EventKind::Turn);
        assert!(ev.callback_id.is_some());
        assert_eq!(ev.run_id, "run_1");
        assert_eq!(
            ev.protocol_version,
            agent_sidecar_contracts::PROTOCOL_VERSION
        );
    }

    #[test]
    fn event_with_reuses_given_callback_id() {
        let f = EventFactory::new("run_1", "att_1", None, None, None);
        let ev = f.event_with(EventKind::ToolCall, "cb_fixed");
        assert_eq!(ev.callback_id.as_deref(), Some("cb_fixed"));
    }

    #[test]
    fn optional_fields_are_omitted() {
        // 契约各分支带 additionalProperties:false——空的可选字段必须不出现
        let f = EventFactory::new("run_1", "att_1", None, None, None);
        let ev = f.event(EventKind::Heartbeat);
        let json = serde_json::to_value(&ev).unwrap();
        let obj = json.as_object().unwrap();
        for k in [
            "text",
            "stopReason",
            "toolName",
            "args",
            "result",
            "runtimeStatus",
            "usage",
            "error",
        ] {
            assert!(!obj.contains_key(k), "不该出现的字段: {k}");
        }
    }
}
