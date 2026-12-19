//! `agent-sidecar mcp-bridge` 子命令：MCP stdio server，把引擎的 MCP 工具调用桥回父 sidecar。
//!
//! 子进程由引擎（如 pi 的 `--mcp-config`）拉起，按 MCP stdio（换行分隔 JSON-RPC 2.0）通信：
//! - `tools/list` → 询问父 sidecar 当前步骤的 `tools` + 保留工具 `complete_step`
//! - `tools/call` → 普通工具：父 sidecar 发 `tool_call` 回调并等平台回执，把 result/error 回给引擎；
//!   `complete_step`：父 sidecar 发 `step_completed` 交平台裁决并记录 StepAction
//!
//! 配置来自引擎进程环境变量：`AGENT_SIDECAR_BRIDGE_URL` / `AGENT_SIDECAR_BRIDGE_TOKEN`。

use std::time::Duration;

use agent_sidecar_core::platform_client::PlatformClient;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn bridge_client(base: &str, token: &str, path: &str) -> Option<PlatformClient> {
    let mut c = PlatformClient::new(&format!("{base}{path}")).ok()?;
    // 工具执行/平台裁决可能较慢：单次长超时、不自动重试（桥请求本身不是幂等写）。
    c.timeout = Duration::from_secs(3600);
    c.attempts = 1;
    c.bearer_token = Some(token.to_string());
    Some(c)
}

/// 运行 MCP stdio 桥循环，返回进程退出码。
pub async fn run_mcp_bridge() -> i32 {
    let (Ok(url), Ok(token)) = (
        std::env::var("AGENT_SIDECAR_BRIDGE_URL"),
        std::env::var("AGENT_SIDECAR_BRIDGE_TOKEN"),
    ) else {
        eprintln!("[mcp-bridge] 缺少 AGENT_SIDECAR_BRIDGE_URL / AGENT_SIDECAR_BRIDGE_TOKEN");
        return 2;
    };
    let base = url.trim_end_matches('/').to_string();
    let Some(info_client) = bridge_client(&base, &token, "/step-info") else {
        eprintln!("[mcp-bridge] 内部 URL 非法: {base}");
        return 2;
    };
    let Some(tool_client) = bridge_client(&base, &token, "/tool-call") else {
        return 2;
    };
    let Some(complete_client) = bridge_client(&base, &token, "/complete-step") else {
        return 2;
    };

    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();
    let mut stdout = tokio::io::stdout();

    loop {
        let Ok(Some(line)) = lines.next_line().await else {
            break;
        };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(req) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let id = req.get("id").cloned();
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        // 通知（没有 id）不回复
        if method == "notifications/initialized"
            || (id.is_none() && method.starts_with("notifications/"))
        {
            continue;
        }

        let mut error_resp: Option<Value> = None;
        let result: Value = match method {
            "initialize" => json!({
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "agent-sidecar", "version": env!("CARGO_PKG_VERSION") }
            }),
            "ping" => json!({}),
            "tools/list" => match info_client.post("{}").await.and_then(|r| r.json()) {
                Some(v) => json!({ "tools": v.get("tools").cloned().unwrap_or(json!([])) }),
                None => {
                    error_resp =
                        Some(json!({"code": -32000, "message": "bridge step-info unavailable"}));
                    Value::Null
                }
            },
            "tools/call" => {
                let params = req.get("params").cloned().unwrap_or(json!({}));
                let name = params
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                if name == "complete_step" {
                    let body = json!({ "output": args }).to_string();
                    match complete_client.post(&body).await.and_then(|r| r.json()) {
                        Some(resp) => {
                            let ok = resp.get("ok").and_then(Value::as_bool).unwrap_or(false);
                            json!({
                                "content": [{
                                    "type": "text",
                                    "text": serde_json::to_string(&resp).unwrap_or_default()
                                }],
                                "isError": !ok
                            })
                        }
                        None => json!({
                            "content": [{ "type": "text", "text": "complete_step bridge unavailable" }],
                            "isError": true
                        }),
                    }
                } else {
                    let body = json!({ "toolName": name, "args": args }).to_string();
                    match tool_client.post(&body).await.and_then(|r| r.json()) {
                        Some(resp) => {
                            if resp.get("ok").and_then(Value::as_bool) == Some(true) {
                                let reply = resp.get("reply").cloned().unwrap_or(Value::Null);
                                if let Some(result) = reply.get("result") {
                                    json!({
                                        "content": [{
                                            "type": "text",
                                            "text": serde_json::to_string(result).unwrap_or_default()
                                        }],
                                        "isError": false
                                    })
                                } else if let Some(err) = reply.get("error") {
                                    json!({
                                        "content": [{
                                            "type": "text",
                                            "text": serde_json::to_string(err).unwrap_or_default()
                                        }],
                                        "isError": true
                                    })
                                } else {
                                    json!({
                                        "content": [{ "type": "text", "text": "null" }],
                                        "isError": false
                                    })
                                }
                            } else {
                                let err = resp.get("error").cloned().unwrap_or(resp);
                                json!({
                                    "content": [{
                                        "type": "text",
                                        "text": serde_json::to_string(&err).unwrap_or_default()
                                    }],
                                    "isError": true
                                })
                            }
                        }
                        None => json!({
                            "content": [{ "type": "text", "text": "tool_call bridge unavailable" }],
                            "isError": true
                        }),
                    }
                }
            }
            _ => {
                error_resp = Some(json!({
                    "code": -32601,
                    "message": format!("method not found: {method}")
                }));
                Value::Null
            }
        };

        if let Some(id) = id {
            let msg = if let Some(err) = error_resp {
                json!({ "jsonrpc": "2.0", "id": id, "error": err })
            } else {
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            };
            let mut text = msg.to_string();
            text.push('\n');
            if stdout.write_all(text.as_bytes()).await.is_err() {
                break;
            }
            let _ = stdout.flush().await;
        }
    }
    0
}
