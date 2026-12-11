//! L1 运行时协议的**类型出口**。
//!
//! 契约类型由 `contracts/tools/gen-rust.py` 从 `contracts/spec/**` 生成，
//! 落在 `generated.rs`（**不要手改**——改契约后重新生成）。
//!
//! 本文件只放**手写**的部分：类型别名、构造函数、以及与生成物之间的桥。

// 生成物（契约 → Rust）
mod generated;

pub use generated::*;

// 生成物里叫 `Error`（来自 envelope 的 `$defs/Error`），与 `std::error::Error` 撞名。
// 对外统一用 `ProtocolError`。
pub use generated::Error as ProtocolError;

impl Error {
    /// 构造一个协议错误。
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
            details: None,
            retryable: None,
        }
    }

    /// 标记为「可修正」——agent 修正后可发起新的逻辑调用。
    pub fn retryable(mut self) -> Self {
        self.retryable = Some(true);
        self
    }
}

/// 事件类别（生成物里 `CallbackEventKind` 的语义别名）。
pub use generated::CallbackEventKind as EventKind;

/// 限额的默认策略。
///
/// 契约里这三个字段都是**必填**——平台必须显式下发；这里的 Default 只是 sidecar
/// 内部的兜底值，不是契约的一部分。
impl Default for Limits {
    fn default() -> Self {
        Self {
            concurrency_total: 8,
            concurrency_per_engine: 4,
            timeout_seconds: 600,
        }
    }
}

/// 统一错误响应体（契约里 `{error:{code,message}}`）。
pub fn error_body(code: &str, message: &str) -> serde_json::Value {
    serde_json::json!({ "error": { "code": code, "message": message } })
}

/// 统一错误响应体 + 明细。
pub fn error_body_with(code: &str, message: &str, details: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "error": { "code": code, "message": message, "details": details } })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_error_defaults() {
        let err = ProtocolError::new("TIMEOUT", "超时");
        assert_eq!(err.code, "TIMEOUT");
        assert_eq!(err.retryable, None);
        let retryable = ProtocolError::new("BAD", "可修正").retryable();
        assert_eq!(retryable.retryable, Some(true));
    }

    #[test]
    fn generated_types_are_reachable() {
        // 生成物确实从 crate 里出来了（不是另写一份）
        let rt: Runtime = serde_json::from_str(r#"{"engine":"pi"}"#).unwrap();
        assert_eq!(rt.engine, "pi");
        assert_eq!(rt.budget_seconds, None);
    }
}
