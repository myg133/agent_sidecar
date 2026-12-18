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

use agent_sidecar_contracts::Usage;
use agent_sidecar_core::{EngineEvent, ParseError, Parser, ToolCall};
use serde_json::Value;

fn obj<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.get(key)
}

fn str_of<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// 从引擎 JSONL 的 `usage` 对象抽取契约 `Usage`（兼容 snake_case / camelCase）。
fn usage_from_value(v: &Value) -> Option<Usage> {
    let input = v
        .get("input_tokens")
        .or_else(|| v.get("inputTokens"))
        .and_then(Value::as_u64);
    let output = v
        .get("output_tokens")
        .or_else(|| v.get("outputTokens"))
        .and_then(Value::as_u64);
    let cost = v.get("cost").and_then(Value::as_f64);
    if input.is_none() && output.is_none() && cost.is_none() {
        return None;
    }
    Some(Usage {
        input_tokens: input,
        output_tokens: output,
        cost,
    })
}

/// `pi --print --mode json` 的解析器。
#[derive(Debug, Default)]
pub struct PiParser {
    agent_session_id: Option<String>,
    output_text: Option<String>,
    tool_calls: Vec<ToolCall>,
    usage: Option<Usage>,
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
                if let Some(usage) = rec
                    .get("usage")
                    .and_then(usage_from_value)
                    .or_else(|| msg.and_then(|m| m.get("usage")).and_then(usage_from_value))
                {
                    self.usage = Some(usage);
                }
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
                    // pi 的工具调用以 content 块（`toolCall` / `tool_call` / `tool_use`）出现。
                    // 之前这里只提取 text，工具调用被静默丢弃。
                    for block in content {
                        let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
                        if matches!(kind, "toolCall" | "tool_call" | "tool_use") {
                            let tool_name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let args = block
                                .get("arguments")
                                .or_else(|| block.get("input"))
                                .cloned()
                                .unwrap_or(Value::Object(Default::default()));
                            self.tool_calls.push(ToolCall { tool_name, args });
                        }
                    }
                }
            }
            "turn_end" => {
                if let Some(usage) = rec.get("usage").and_then(usage_from_value) {
                    self.usage = Some(usage);
                }
            }
            "agent_settled" => {
                self.finished = true;
            }
            _ => {}
        }
        Ok(out)
    }

    fn usage(&self) -> Option<Usage> {
        self.usage.clone()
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
    usage: Option<Usage>,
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
                if let Some(usage) = rec.get("usage").and_then(usage_from_value) {
                    self.usage = Some(usage);
                }
                self.finished = true;
            }
            _ => {}
        }
        Ok(out)
    }

    fn usage(&self) -> Option<Usage> {
        self.usage.clone()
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

/// 通用 JSONL 解析器（面向 claude/cursor/gemini 等常见 stream-json 形态）。
///
/// 与 `pi`/`codex` 的严格专用解析器不同，`generic` 容忍未知事件类型：
/// - `assistant` / `message` / `message_end` / `text`：提取文本，收集 content 中的 tool_use/tool_call；
/// - `tool_call` / `tool_use`：收集工具调用；
/// - `result` / `completion`：作为最终结构化输出并结束；
/// - `session` / `thread.started`：记录会话 id；
/// - `agent_settled` / `turn.completed` / `turn_end` / `done`：标记结束；
/// - `error`：显式失败（不静默丢弃）；
/// - 其它已知事件忽略；非法 JSON 仍报错。
#[derive(Debug, Default)]
pub struct GenericParser {
    agent_session_id: Option<String>,
    output_text: Option<String>,
    tool_calls: Vec<ToolCall>,
    usage: Option<Usage>,
    finished: bool,
}

fn non_empty_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn content_text(content: &Value) -> Option<String> {
    if let Some(s) = content.as_str() {
        return if s.is_empty() {
            None
        } else {
            Some(s.to_string())
        };
    }
    let mut parts = Vec::new();
    if let Some(arr) = content.as_array() {
        for block in arr {
            let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
            if kind == "text" || kind == "output_text" {
                if let Some(t) = block.get("text").and_then(Value::as_str) {
                    if !t.is_empty() {
                        parts.push(t.to_string());
                    }
                }
            }
        }
    } else if let Some(t) = content.get("text").and_then(Value::as_str) {
        if !t.is_empty() {
            parts.push(t.to_string());
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(""))
    }
}

fn tool_from_value(v: &Value) -> Option<ToolCall> {
    let name = v
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| v.get("toolName").and_then(Value::as_str))
        .or_else(|| v.get("tool").and_then(Value::as_str))?
        .to_string();
    if name.is_empty() {
        return None;
    }
    let args = v
        .get("input")
        .or_else(|| v.get("arguments"))
        .or_else(|| v.get("args"))
        .cloned()
        .unwrap_or_else(|| Value::Object(Default::default()));
    Some(ToolCall {
        tool_name: name,
        args,
    })
}

fn collect_tools_from_content(content: &Value, out: &mut Vec<ToolCall>) {
    if let Some(arr) = content.as_array() {
        for block in arr {
            let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(kind, "tool_use" | "tool_call") {
                if let Some(call) = tool_from_value(block) {
                    out.push(call);
                }
            }
        }
    }
}

impl Parser for GenericParser {
    fn feed(&mut self, line: &str) -> Result<Vec<EngineEvent>, ParseError> {
        let rec: Value = serde_json::from_str(line)
            .map_err(|e| ParseError::Json(format!("generic JSONL 解析失败: {e}")))?;
        let ty = rec.get("type").and_then(Value::as_str).unwrap_or("");
        // usage 可能出现在顶层或 message 内；任何一条记录自报了用量都记下来
        if let Some(usage) = rec.get("usage").and_then(usage_from_value).or_else(|| {
            rec.get("message")
                .and_then(|m| m.get("usage"))
                .and_then(usage_from_value)
        }) {
            self.usage = Some(usage);
        }
        let mut out = Vec::new();

        if let Some(sid) = non_empty_str(&rec, "session_id")
            .or_else(|| non_empty_str(&rec, "sessionId"))
            .or_else(|| non_empty_str(&rec, "thread_id"))
            .or_else(|| non_empty_str(&rec, "threadId"))
        {
            self.agent_session_id = Some(sid.to_string());
        }

        match ty {
            "session" | "thread.started" => {
                if let Some(sid) =
                    non_empty_str(&rec, "id").or_else(|| non_empty_str(&rec, "thread_id"))
                {
                    self.agent_session_id = Some(sid.to_string());
                }
            }
            "assistant" | "message" | "text" | "message_end" | "message_update" => {
                let text = if ty == "message_update" {
                    rec.get("assistantMessageEvent")
                        .and_then(|e| e.get("delta"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            rec.get("assistantMessageEvent")
                                .and_then(|e| e.get("text"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                        })
                } else {
                    let message = rec.get("message");
                    message
                        .and_then(|m| m.get("content"))
                        .and_then(content_text)
                        .or_else(|| rec.get("content").and_then(content_text))
                        .or_else(|| {
                            rec.get("text")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                        })
                        .or_else(|| {
                            rec.get("delta")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string)
                        })
                };
                if let Some(msg) = rec.get("message") {
                    if let Some(content) = msg.get("content") {
                        collect_tools_from_content(content, &mut self.tool_calls);
                    }
                }
                if let Some(content) = rec.get("content") {
                    collect_tools_from_content(content, &mut self.tool_calls);
                }
                if let Some(text) = text {
                    self.output_text = Some(text.clone());
                    out.push(EngineEvent::Text(text));
                }
                if ty == "text" {
                    self.finished = true;
                }
            }
            "tool_use" | "tool_call" => {
                if let Some(call) = tool_from_value(&rec) {
                    self.tool_calls.push(call);
                }
            }
            "item.started" | "item.completed" => {
                if let Some(item) = rec.get("item") {
                    match item.get("type").and_then(Value::as_str) {
                        Some("agent_message") => {
                            if let Some(text) = item.get("text").and_then(Value::as_str) {
                                if !text.is_empty() {
                                    self.output_text = Some(text.to_string());
                                    out.push(EngineEvent::Text(text.to_string()));
                                }
                            }
                        }
                        Some("mcp_tool_call") | Some("tool_call") => {
                            if let Some(call) = tool_from_value(item) {
                                self.tool_calls.push(call);
                            }
                        }
                        _ => {}
                    }
                }
            }
            "result" | "completion" => {
                let text = rec
                    .get("result")
                    .or_else(|| rec.get("output"))
                    .or_else(|| rec.get("content"))
                    .or_else(|| rec.get("text"))
                    .and_then(|v| {
                        if let Some(s) = v.as_str() {
                            if s.is_empty() {
                                None
                            } else {
                                Some(s.to_string())
                            }
                        } else {
                            content_text(v)
                        }
                    });
                if let Some(text) = text {
                    self.output_text = Some(text.clone());
                    if !text.is_empty() {
                        out.push(EngineEvent::Text(text));
                    }
                }
                self.finished = true;
            }
            "agent_settled" | "turn.completed" | "turn_end" | "done" => {
                self.finished = true;
            }
            "error" => {
                let message = non_empty_str(&rec, "message")
                    .or_else(|| non_empty_str(&rec, "errorMessage"))
                    .or_else(|| rec.get("error").and_then(Value::as_str))
                    .unwrap_or("未知错误");
                return Err(ParseError::Json(format!("引擎报告错误: {message}")));
            }
            "" => {
                // 无 type 的 JSON：兼容直接返回 { "result"/"content"/"text": ... } 的简单引擎。
                if let Some(text) = rec
                    .get("result")
                    .or_else(|| rec.get("content"))
                    .or_else(|| rec.get("text"))
                    .and_then(content_text)
                {
                    self.output_text = Some(text.clone());
                    out.push(EngineEvent::Text(text));
                    self.finished = true;
                }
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

    fn usage(&self) -> Option<Usage> {
        self.usage.clone()
    }

    fn take_tool_calls(&mut self) -> Vec<ToolCall> {
        std::mem::take(&mut self.tool_calls)
    }
}

/// 纯文本输出解析器：每行一段文本，无会话 id，EOF 即正常结束。
///
/// 对应契约 `events.md` §7 的 `raw_text`（无结构化输出 → step_completed 为 `missing_output`）。
#[derive(Debug, Default)]
pub struct RawTextParser {
    output_text: Option<String>,
    lines: Vec<String>,
}

impl Parser for RawTextParser {
    fn feed(&mut self, line: &str) -> Result<Vec<EngineEvent>, ParseError> {
        let text = line.trim_end_matches('\r');
        if text.is_empty() {
            return Ok(Vec::new());
        }
        self.lines.push(text.to_string());
        self.output_text = Some(self.lines.join("\n"));
        Ok(vec![EngineEvent::Text(text.to_string())])
    }

    fn agent_session_id(&self) -> Option<&str> {
        None
    }

    fn output_text(&self) -> Option<&str> {
        self.output_text.as_deref()
    }

    fn finished(&self) -> bool {
        false
    }

    fn finished_on_eof(&self) -> bool {
        true
    }

    fn take_tool_calls(&mut self) -> Vec<ToolCall> {
        Vec::new()
    }
}

/// 按名字造 parser。
pub fn by_name(name: &str) -> Option<Box<dyn Parser>> {
    match name {
        "pi" => Some(Box::new(PiParser::default())),
        "codex" => Some(Box::new(CodexParser::default())),
        "raw_text" => Some(Box::new(RawTextParser::default())),
        "generic" | "jsonl" => Some(Box::new(GenericParser::default())),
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
    fn pi_captures_tool_call_blocks() {
        let mut p = PiParser::default();
        p.feed(r#"{"type":"message_end","message":{"role":"assistant","content":[{"type":"toolCall","name":"read_customer","arguments":{"customerId":"c1"}}]}}"#)
            .unwrap();
        let calls = p.take_tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].tool_name, "read_customer");
        assert_eq!(calls[0].args["customerId"], "c1");
    }

    #[test]
    fn codex_extracts_usage_from_turn_completed() {
        let mut p = CodexParser::default();
        p.feed(r#"{"type":"turn.completed","usage":{"input_tokens":13144,"output_tokens":5}}"#)
            .unwrap();
        let u = p.usage().expect("应抽出 usage");
        assert_eq!(u.input_tokens, Some(13144));
        assert_eq!(u.output_tokens, Some(5));
    }

    #[test]
    fn pi_and_generic_extract_usage() {
        let mut pi = PiParser::default();
        pi.feed(r#"{"type":"message_end","message":{"role":"assistant","content":[],"usage":{"inputTokens":10,"outputTokens":2}}}"#)
            .unwrap();
        assert_eq!(pi.usage().and_then(|u| u.input_tokens), Some(10));

        let mut g = GenericParser::default();
        g.feed(r#"{"type":"result","usage":{"input_tokens":7,"output_tokens":3,"cost":0.5}}"#)
            .unwrap();
        let u = g.usage().expect("应抽出 usage");
        assert_eq!(u.input_tokens, Some(7));
        assert_eq!(u.output_tokens, Some(3));
        assert_eq!(u.cost, Some(0.5));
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

#[cfg(test)]
mod generic_parser_tests {
    use super::*;

    #[test]
    fn raw_text_streams_lines_and_finishes_on_eof() {
        let mut p = RawTextParser::default();
        assert!(p.finished_on_eof(), "raw_text 无显式结束标志，EOF 即结束");
        assert_eq!(p.agent_session_id(), None);
        let evs = p.feed("第一行").unwrap();
        assert_eq!(evs, vec![EngineEvent::Text("第一行".to_string())]);
        p.feed("第二行").unwrap();
        assert_eq!(p.output_text(), Some("第一行\n第二行"));
        assert!(!p.finished());
        assert!(p.take_tool_calls().is_empty());
    }

    #[test]
    fn generic_parses_assistant_tool_and_result() {
        let mut p = GenericParser::default();
        p.feed(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"开始"},{"type":"tool_use","name":"read_file","input":{"path":"a.txt"}}]}}"#).unwrap();
        assert_eq!(p.output_text(), Some("开始"));
        let calls = p.take_tool_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].tool_name, "read_file");
        let evs = p
            .feed(r#"{"type":"result","result":"{\"ok\":true}"}"#)
            .unwrap();
        assert!(p.finished());
        assert_eq!(p.output_text(), Some("{\"ok\":true}"));
        assert_eq!(evs, vec![EngineEvent::Text("{\"ok\":true}".to_string())]);
    }

    #[test]
    fn generic_reports_bad_json_and_engine_error() {
        let mut p = GenericParser::default();
        assert!(matches!(p.feed("{not json"), Err(ParseError::Json(_))));
        assert!(matches!(
            p.feed(r#"{"type":"error","message":"boom"}"#),
            Err(ParseError::Json(_))
        ));
    }

    #[test]
    fn generic_tolerates_unknown_events() {
        let mut p = GenericParser::default();
        assert!(p
            .feed(r#"{"type":"system","message":"ready"}"#)
            .unwrap()
            .is_empty());
        assert!(!p.finished());
    }
}
