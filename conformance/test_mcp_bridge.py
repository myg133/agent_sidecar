"""MCP 工具桥（tool_bridge=mcp）：把 step.tools 与保留工具 complete_step 经 MCP 暴露给引擎。

- sidecar 为每次 attempt 生成 mcp.json + 内部回执端点；引擎（fake_agent 模拟真实 pi）按
  `{{mcpConfig}}` 读取配置并拉起 `agent-sidecar mcp-bridge`。
- 引擎经 MCP `tools/call` 调用平台工具 → 父 sidecar 走现有 `tool_call` 回调契约 →
  平台回执（result / error）经 MCP 工具结果回到引擎 → 引擎调 `complete_step` →
  父 sidecar 发 `step_completed` 交平台裁决。
"""

from __future__ import annotations

import json
import uuid


def _step(run_id: str, tool_name: str) -> dict:
    return {
        "stageId": "demo",
        "stepId": "mcp",
        "stepRunId": f"sr_{run_id}",
        "instruction": "用 MCP 平台工具完成任务并调用 complete_step",
        "tools": [
            {
                "name": tool_name,
                "description": "平台提供测试工具",
                "scope": "platform",
                "inputSchema": {"type": "object", "properties": {}},
                "minTrust": "read",
            }
        ],
        "outputSchema": {"type": "object"},
    }


def test_mcp_bridge_exposes_tools_and_completes_step(sidecar, platform):
    platform.tool_result = {"now": "2026-01-01T00:00:00Z"}
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        tool_bridge="mcp",
        extra=[
            "--mcp-client",
            "--mcp-config", "{{mcpConfig}}",
            "--mcp-tool", "get_time",
            "--mcp-tool-args", '{"zone":"UTC"}',
        ],
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(
            run_id, f"att_{run_id}", f"ses_{run_id}", step=_step(run_id, "get_time")
        ).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=25,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "completed", settled

        calls = [m for m in msgs if m.get("kind") == "tool_call" and m.get("runId") == run_id]
        assert calls and calls[0]["toolName"] == "get_time", calls
        done = [m for m in msgs if m.get("kind") == "step_completed" and m.get("runId") == run_id]
        assert done, "缺少 step_completed"
        assert done[0]["status"] == "submitted", done[0]
        out = done[0].get("output") or {}
        assert out.get("summary") == "mcp done", out
        assert "get_time" in (out.get("mcpTools") or []), out
        assert "complete_step" in (out.get("mcpTools") or []), out
        assert out.get("mcpToolIsError") is False, out
        assert json.loads(out["mcpToolResult"]) == platform.tool_result, out
    finally:
        client.close()


def test_mcp_bridge_returns_platform_policy_error_to_model(sidecar, platform):
    platform.tool_error = {"code": "APPROVAL_REQUIRED", "message": "write_note requires approval"}
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        tool_bridge="mcp",
        extra=[
            "--mcp-client",
            "--mcp-config", "{{mcpConfig}}",
            "--mcp-tool", "write_note",
            "--mcp-tool-args", '{"title":"t","body":"b"}',
        ],
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(
            run_id, f"att_{run_id}", f"ses_{run_id}", step=_step(run_id, "write_note")
        ).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=25,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "completed", settled
        done = [m for m in msgs if m.get("kind") == "step_completed" and m.get("runId") == run_id]
        assert done
        out = done[0].get("output") or {}
        assert out.get("mcpToolIsError") is True, out
        assert "APPROVAL_REQUIRED" in (out.get("mcpToolResult") or ""), out
        calls = [m for m in msgs if m.get("kind") == "tool_call" and m.get("runId") == run_id]
        assert calls and calls[0]["toolName"] == "write_note", calls
    finally:
        client.close()
