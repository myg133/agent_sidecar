//! 外部 agent 的 JSONL 解析器。
//!
//! 形态严格对齐真实 agent（fb_agent m6 §16.1 实测样本）：
//!
//! - `pi`   → `pi --print --mode json`：会话 id 在首条 `session.id`；
//!   文本增量是 **token 级**（`message_update` + `assistantMessageEvent.type=="text_delta"`）；
//!   结束标志是 `agent_settled`。
//! - `codex` → `codex exec --json`：会话 id 在首条 `thread.started.thread_id`；
//!   **无 token 增量**，只有 `item.completed` 的 `item.type=="agent_message"` 整段；
//!   工具调用以 `item.type=="mcp_tool_call"` 出现在 JSONL 里；结束标志是 `turn.completed`。

use agent_sidecar_core::{EngineEvent, ParseError, Parser, ToolCall};
use serde_json::Value;

fn obj<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key)
}

fn str_of<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// `pi --print --mode json` 的解析器。
#[derive(Debug, Default)]
pub struct PiParser {
    agent_session_id: Option<String>,
    output_text: Option<String>,
    tool_calls: Vec<ToolCall>,
    finished: bool,
}

impl Parser for PiParser {
    fn feed(&mut self, line: &str) -> Result<Vec<EngineEvent>, ParseError> {
        let rec: Value = serde_json::from_str(line)
            .map_err(|e| ParseError::Json(format!("pi JSONL 解析失败: {e}")))?;
        let t = rec
            .get("type")
            .and_then(Value::as_str)
            .ok_or(ParseError::MissingType)?
            .to_string();

        let mut out = Vec::new();
        match t.as_str() {
            "session" => {
                self.agent_session_id = str_of(&rec, "id").map(str::to_string);
            }
            "message_update" => {
                let ev = obj(&rec, "assistantMessageEvent");
                if let Some(ev) = ev {
                    if ev.get("type").and_then(Value::as_str) == Some("text_delta") {
                        if let Some(delta) = ev.get("delta").and_then(Value::as_str) {
                            if !delta.is_empty() {
                                out.push(EngineEvent::Text(delta.to_string()));
                            }
                        }
                    }
                }
            }
            "message_end" => {
                let msg = rec.get("message");
                if let Some(content) = msg.and_then(|m| m.get("content")).and_then(Value::as_array)
                {
                    let text: String = content
                        .iter()
                        .filter_map(|c| c.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("");
                    if !text.is_empty() {
                        self.output_text = Some(text);
                    }
                }
            }
            "agent_settled" => {
                self.finished = true;
            }
            _ => {}
        }
        Ok(out)
    }

    fn agent_session_id(&self) -> Option<&str> {
        self.agent_session_id.as_deref()
    }

    fn output_text(&self) -> Option<&str> {
        self.output_text.as_deref()
    }

    fn finished(&self) -> bool {
        self.finished
    }

    fn take_tool_calls(&mut self) -> Vec<ToolCall> {
        std::mem::take(&mut self.tool_calls)
    }
}

/// `codex exec --json` 的解析器。
#[derive(Debug, Default)]
pub struct CodexParser {
    agent_session_id: Option<String>,
    output_text: Option<String>,
    tool_calls: Vec<ToolCall>,
    finished: bool,
}

impl Parser for CodexParser {
    fn feed(&mut self, line: &str) -> Result<Vec<EngineEvent>, ParseError> {
        let rec: Value = serde_json::from_str(line)
            .map_err(|e| ParseError::Json(format!("codex JSONL 解析失败: {e}")))?;
        let t = rec
            .get("type")
            .and_then(Value::as_str)
            .ok_or(ParseError::MissingType)?
            .to_string();

        let mut out = Vec::new();
        match t.as_str() {
            "thread.started" => {
                self.agent_session_id = str_of(&rec, "thread_id").map(str::to_string);
            }
            "item.started" => {
                let item = rec.get("item");
                if let Some(item) = item {
                    if item.get("type").and_then(Value::as_str) == Some("mcp_tool_call") {
                        let tool_name = item
                            .get("tool")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let args = item
                            .get("arguments")
                            .cloned()
                            .unwrap_or(Value::Object(Default::default()));
                        self.tool_calls.push(ToolCall { tool_name, args });
                    }
                }
            }
            "item.completed" => {
                let item = rec.get("item");
                if let Some(item) = item {
                    if item.get("type").and_then(Value::as_str) == Some("agent_message") {
                        if let Some(text) = item.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                self.output_text = Some(text.to_string());
                                out.push(EngineEvent::Text(text.to_string()));
                            }
                        }
                    }
                }
            }
            "turn.completed" => {
                self.finished = true;
            }
            _ => {}
        }
        Ok(out)
    }

    fn agent_session_id(&self) -> Option<&str> {
        self.agent_session_id.as_deref()
    }

    fn output_text(&self) -> Option<&str> {
        self.output_text.as_deref()
    }

    fn finished(&self) -> bool {
        self.finished
    }

    fn take_tool_calls(&mut self) -> Vec<ToolCall> {
        std::mem::take(&mut self.tool_calls)
    }
}

/// 按名字造 parser。
pub fn by_name(name: &str) -> Option<Box<dyn Parser>> {
    match name {
        "pi" => Some(Box::new(PiParser::default())),
        "codex" => Some(Box::new(CodexParser::default())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pi_parses_session_id_and_deltas() {
        let mut p = PiParser::default();
        p.feed(r#"{"type":"session","version":3,"id":"sess-1"}"#)
            .unwrap();
        assert_eq!(p.agent_session_id(), Some("sess-1"));
        let evs = p
            .feed(r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"你好"}}"#)
            .unwrap();
        assert_eq!(evs, vec![EngineEvent::Text("你好".to_string())]);
    }

    #[test]
    fn pi_captures_output_and_finished() {
        let mut p = PiParser::default();
        p.feed(r#"{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"{\"summary\":\"ok\"}"}]}}"#)
            .unwrap();
        assert_eq!(p.output_text(), Some("{\"summary\":\"ok\"}"));
        p.feed(r#"{"type":"agent_settled","aborted":false}"#)
            .unwrap();
        assert!(p.finished());
    }

    #[test]
    fn codex_has_no_token_delta_and_captures_tool_call() {
        let mut p = CodexParser::default();
        p.feed(r#"{"type":"thread.started","thread_id":"th-1"}"#)
            .unwrap();
        assert_eq!(p.agent_session_id(), Some("th-1"));
        p.feed(r#"{"type":"item.started","item":{"id":"i1","type":"mcp_tool_call","server":"platform","tool":"read_customer","arguments":{"customerId":"c1"},"status":"in_progress"}}"#)
            .unwrap();
        let calls = p.take_tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].tool_name, "read_customer");
        assert_eq!(calls[0].args["customerId"], "c1");
    }

    #[test]
    fn codex_whole_message_only() {
        let mut p = CodexParser::default();
        let evs = p
            .feed(r#"{"type":"item.completed","item":{"id":"i2","type":"agent_message","text":"整段"}}"#)
            .unwrap();
        assert_eq!(evs, vec![EngineEvent::Text("整段".to_string())]);
    }

    #[test]
    fn bad_json_is_an_error_not_silently_dropped() {
        let mut p = PiParser::default();
        let err = p.feed("{not json").unwrap_err();
        assert!(matches!(err, ParseError::Json(_)));
    }

    #[test]
    fn missing_type_is_an_error() {
        let mut p = CodexParser::default();
        assert!(matches!(
            p.feed(r#"{"foo":1}"#),
            Err(ParseError::MissingType)
        ));
    }
}
