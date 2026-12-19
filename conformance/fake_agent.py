#!/usr/bin/env python3
"""假 agent：冒充外部 agent 进程的 JSONL 输出。

**它只负责「像真 agent 一样吐 JSONL」**，不负责任何协议逻辑——协议逻辑属于被测的
sidecar 实现。一致性套件把它当作被拉起的子进程，用五种模式覆盖不同失败路径。

输出形态严格对齐真实 agent（fb_agent m6 §16.1 实测样本）：

- ``--format pi``    → ``pi --print --mode json``：会话 id 在首条 ``session.id``；
  文本增量是 **token 级**（``message_update`` + ``assistantMessageEvent.type=="text_delta"``）；
  结束标志是 ``agent_end``（消息）与 ``agent_settled``（进程收尾）。
- ``--format codex`` → ``codex exec --json``：会话 id 在首条 ``thread.started.thread_id``；
  **无 token 增量**，只有 ``item.completed`` 的 ``item.type=="agent_message"`` 整段；
  工具调用以 ``item.type=="mcp_tool_call"`` 出现在 JSONL 里。

五种模式：

======== ========================================================== 覆盖路径
normal   正常输出完整事件序列并正常结束                            happy path
slow     每个事件间隔 ``--delay`` 秒                              取消 / 超时
hang     吐一点增量后永不退出，只能靠 kill 收场                    死锁 / 孤儿回收
crash    吐一半后非零退出                                         崩溃 / 部分输出
badjson  输出非法 JSON 行                                        解析错误（不得静默丢弃）
==========

用法::

    python fake_agent.py --mode normal --format pi
    python fake_agent.py --mode hang --format codex --tool-call read_customer

额外开关：

- ``--tool-call NAME``  让引擎请求一次工具（codex 用 mcp_tool_call，pi 用 message content 的 toolCall 块）
- ``--no-complete``     不交付结构化结果 → 对应 ``step_completed.status = missing_output``
- ``--deltas N``        增量条数
- ``--text TEXT``       最终文本内容（须是合法 JSON，才能被当作步骤输出解析）
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any

MODES = ("normal", "slow", "hang", "crash", "badjson")
FORMATS = ("pi", "codex", "raw")


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(record: dict) -> None:
    sys.stdout.write(json.dumps(record, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def emit_raw(line: str) -> None:
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def parse_args(argv: list[str]) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="假 agent：输出模拟的 agent JSONL")
    ap.add_argument("--mode", choices=MODES, default="normal")
    ap.add_argument("--format", dest="fmt", choices=FORMATS, default="pi")
    ap.add_argument("--delay", type=float, default=0.05, help="slow 模式下每个事件的间隔秒")
    ap.add_argument("--resume-from", default=None, help="续跑：沿用给定的引擎会话 id（模拟恢复原会话）")
    ap.add_argument("--tool-call", default=None, help="请求一次指定工具")
    ap.add_argument("--tool-loop", action="store_true", help="发工具调用后等 sidecar 从 stdin 回注 tool_result 再继续")
    ap.add_argument("--tool-args", default=None, help="工具入参（JSON 字符串），用于越界边界用例")
    ap.add_argument("--no-complete", action="store_true", help="不交付结构化结果")
    ap.add_argument("--dirs-probe", action="store_true", help="把 cwd 与三块目录环境变量写进最终输出")
    ap.add_argument("--probe-env", default=None, help="逗号分隔环境变量名：输出其值指纹（sha256 前 12 位）或 null")
    ap.add_argument("--probe-argv", action="store_true", help="把完整 argv 写进最终输出（验证占位符渲染）")
    ap.add_argument("--mcp-client", action="store_true", help="作为 MCP 客户端：读 mcp-config，调用工具与 complete_step")
    ap.add_argument("--mcp-config", default=None, help="mcp.json 路径（由 sidecar {{mcpConfig}} 渲染）")
    ap.add_argument("--mcp-tool", default=None, help="要调用的平台工具名（经 MCP tools/call）")
    ap.add_argument("--mcp-tool-args", default=None, help="平台工具入参 JSON 字符串")
    ap.add_argument("--mcp-complete-output", default=None, help="complete_step 的基础输出 JSON")
    ap.add_argument("--deltas", type=int, default=3, help="增量条数")
    ap.add_argument("--split-deltas", action="store_true", help="把最终文本切成多份增量逐条输出（合并用例）")
    ap.add_argument("--text", default=None, help="最终文本（JSON 字符串）")
    args, _unknown = ap.parse_known_args(argv)
    try:
        args.tool_arg_obj = json.loads(args.tool_args) if args.tool_args else {}
    except Exception:
        args.tool_arg_obj = {}
    return args



def _mcp_client_roundtrip(args: argparse.Namespace) -> None:
    """模拟真实引擎的 MCP 客户端：initialize → tools/list → tools/call → complete_step。"""
    if not args.mcp_config:
        raise RuntimeError("--mcp-client 需要 --mcp-config")
    with open(args.mcp_config, encoding="utf-8") as fh:
        cfg = json.load(fh)
    entry = (cfg.get("mcpServers") or {}).get("platform") or {}
    env = os.environ.copy()
    env.update(entry.get("env") or {})
    proc = subprocess.Popen(
        [entry["command"], *list(entry.get("args") or [])],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
        bufsize=1,
    )
    counter = {"n": 0}

    def call(method: str, params: dict) -> dict:
        counter["n"] += 1
        rid = counter["n"]
        assert proc.stdin is not None and proc.stdout is not None
        proc.stdin.write(
            json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}, ensure_ascii=False)
            + "\n"
        )
        proc.stdin.flush()
        while True:
            line = proc.stdout.readline()
            if not line:
                raise RuntimeError(f"MCP bridge closed while waiting response to {method}")
            try:
                msg = json.loads(line)
            except Exception:
                continue
            if msg.get("id") == rid:
                if "error" in msg:
                    raise RuntimeError(f"MCP {method} error: {msg['error']}")
                return msg.get("result") or {}

    def notify(method: str) -> None:
        assert proc.stdin is not None
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": method}) + "\n")
        proc.stdin.flush()

    try:
        call("initialize", {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "fake-agent", "version": "0.1"},
        })
        notify("notifications/initialized")
        tools = call("tools/list", {}).get("tools") or []
        tool_names = [t.get("name") for t in tools]

        tool_text = None
        tool_is_error = False
        if args.mcp_tool:
            tool_args = json.loads(args.mcp_tool_args) if args.mcp_tool_args else {}
            res = call("tools/call", {"name": args.mcp_tool, "arguments": tool_args})
            tool_is_error = bool(res.get("isError"))
            content = res.get("content") or []
            tool_text = content[0].get("text") if content else None

        base_out = json.loads(args.mcp_complete_output) if args.mcp_complete_output else {"summary": "mcp done"}
        if not isinstance(base_out, dict):
            base_out = {"value": base_out}
        out_payload = dict(base_out)
        out_payload["mcpTools"] = tool_names
        out_payload["mcpToolResult"] = tool_text
        out_payload["mcpToolIsError"] = tool_is_error
        call("tools/call", {"name": "complete_step", "arguments": out_payload})
    finally:
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except Exception:
            pass
        try:
            proc.terminate()
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


# ── pi 形态 ──────────────────────────────────────────────────────────────


def _await_tool_result() -> Any:
    """等 sidecar 从 stdin 回注一行 tool_result JSON；读不到返回 None。"""
    try:
        line = sys.stdin.readline()
    except Exception:
        return None
    if not line:
        return None
    try:
        rec = json.loads(line)
    except Exception:
        return None
    return rec.get("result")


def run_pi(args: argparse.Namespace, sid: str, text: str) -> None:
    emit({"type": "session", "version": 3, "id": sid, "timestamp": _now(), "cwd": os.getcwd()})
    emit({"type": "agent_start"})
    emit({"type": "turn_start"})
    emit({"type": "message_start", "message": {"role": "user", "content": []}})
    emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
    if args.tool_loop and args.tool_call:
        # 先发一次工具调用并等 sidecar 把平台回执写回 stdin，再继续产出最终文本
        emit({"type": "message_end", "message": {"role": "assistant", "content": [{
            "type": "toolCall",
            "name": args.tool_call,
            "arguments": getattr(args, "tool_arg_obj", {}),
        }]}})
        result = _await_tool_result()
        if args.text is None:
            text = json.dumps({"summary": "已收到", "toolResult": result}, ensure_ascii=False)
    emit({"type": "message_update", "assistantMessageEvent": {"type": "text_start", "contentIndex": 0}})
    if args.split_deltas:
        n = max(1, args.deltas)
        size = max(1, (len(text) + n - 1) // n)
        chunks = [text[i:i + size] for i in range(0, len(text), size)] or [text]
        for i in range(n):
            delta = chunks[i] if i < len(chunks) else ""
            emit(
                {
                    "type": "message_update",
                    "assistantMessageEvent": {
                        "type": "text_delta",
                        "contentIndex": 0,
                        "delta": delta,
                    },
                }
            )
            if args.delay and args.delay > 0:
                time.sleep(args.delay)
    else:
        for i in range(max(1, args.deltas)):
            emit(
                {
                    "type": "message_update",
                    "assistantMessageEvent": {
                        "type": "text_delta",
                        "contentIndex": 0,
                        "delta": text if i == args.deltas - 1 else "",
                    },
                }
            )
    emit({"type": "message_update", "assistantMessageEvent": {"type": "text_end", "contentIndex": 0}})
    content = [] if args.no_complete else [{"type": "text", "text": text}]
    if args.tool_call and not args.tool_loop:
        # pi 形态的工具调用以 message content 块（toolCall）承载
        content = content + [{
            "type": "toolCall",
            "name": args.tool_call,
            "arguments": getattr(args, "tool_arg_obj", {}),
        }]
    emit({"type": "message_end", "message": {"role": "assistant", "content": content}})
    emit({"type": "turn_end", "message": {"role": "assistant", "content": content}, "toolResults": []})
    emit({"type": "agent_end", "messages": []})
    emit({"type": "agent_settled", "aborted": False})


# ── codex 形态 ───────────────────────────────────────────────────────────


def run_codex(args: argparse.Namespace, tid: str, text: str) -> None:
    emit({"type": "thread.started", "thread_id": tid})
    emit({"type": "turn.started"})
    emit({"type": "item.completed", "item": {"id": "item_0", "type": "reasoning", "text": "…"}})
    if args.tool_call:
        emit(
            {
                "type": "item.started",
                "item": {
                    "id": "item_1",
                    "type": "mcp_tool_call",
                    "server": "platform",
                    "tool": args.tool_call,
                    "arguments": getattr(args, "tool_arg_obj", {}),
                    "status": "in_progress",
                },
            }
        )
        if args.tool_loop:
            result = _await_tool_result()
            if args.text is None:
                text = json.dumps({"summary": "已收到", "toolResult": result}, ensure_ascii=False)
        else:
            emit(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "item_1",
                        "type": "mcp_tool_call",
                        "server": "platform",
                        "tool": args.tool_call,
                        "arguments": {},
                        "result": {"content": [{"type": "text", "text": "ok"}]},
                        "status": "completed",
                    },
                }
            )
    for i in range(max(1, args.deltas)):
        emit(
            {
                "type": "item.completed",
                "item": {
                    "id": f"item_msg_{i}",
                    "type": "agent_message",
                    "text": text if i == args.deltas - 1 else "",
                },
            }
        )
    emit({"type": "turn.completed", "usage": {"input_tokens": 13144, "output_tokens": 5}})


# ── 模式驱动 ─────────────────────────────────────────────────────────────


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.fmt == "raw":
        # 纯文本输出（raw_text parser）：每行一段文本，无 JSON、无显式结束标志
        raw = args.text if args.text is not None else "第一行\n第二行"
        for line in raw.splitlines():
            emit_raw(line)
            if args.mode == "slow":
                time.sleep(args.delay)
        if args.mode == "hang":
            while True:
                time.sleep(0.2)
        if args.mode == "crash":
            os._exit(3)
        return 0

    if args.mcp_client:
        try:
            _mcp_client_roundtrip(args)
        except Exception as exc:
            print(f"[fake_agent] mcp client failed: {exc}", file=sys.stderr)
            return 1

    sid = args.resume_from or str(uuid.uuid4())
    text = args.text or json.dumps({"summary": "已收到"}, ensure_ascii=False)
    probe: dict = {}
    if args.dirs_probe:
        probe["dirs"] = {
            "cwd": os.getcwd(),
            "codeDir": os.environ.get("AGENT_SIDECAR_CODE_DIR"),
            "artifactDir": os.environ.get("AGENT_SIDECAR_ARTIFACT_DIR"),
            "sessionDir": os.environ.get("AGENT_SIDECAR_SESSION_DIR"),
        }
    if args.probe_env:
        import hashlib

        env_probe = {}
        for name in [n.strip() for n in args.probe_env.split(",") if n.strip()]:
            value = os.environ.get(name)
            env_probe[name] = (
                None if value is None else hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
            )
        probe["env"] = env_probe
    if args.probe_argv:
        probe["argv"] = list(sys.argv)
    if probe:
        text = json.dumps({"summary": "已收到", **probe}, ensure_ascii=False)

    def emit_start() -> None:
        if args.fmt == "pi":
            run_pi(args, sid, text)
        else:
            run_codex(args, sid, text)

    if args.mode == "normal":
        emit_start()
        return 0

    if args.mode == "slow":
        # 先吐一条 session 让对端拿到会话 id，再按间隔慢速吐增量
        if args.fmt == "pi":
            emit({"type": "session", "version": 3, "id": sid, "timestamp": _now(), "cwd": os.getcwd()})
            emit({"type": "agent_start"})
            emit({"type": "turn_start"})
            emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
            for i in range(200):
                emit(
                    {
                        "type": "message_update",
                        "assistantMessageEvent": {
                            "type": "text_delta",
                            "contentIndex": 0,
                            "delta": f"chunk-{i}",
                        },
                    }
                )
                time.sleep(args.delay)
        else:
            emit({"type": "thread.started", "thread_id": sid})
            emit({"type": "turn.started"})
            for i in range(200):
                emit(
                    {
                        "type": "item.completed",
                        "item": {"id": f"item_msg_{i}", "type": "agent_message", "text": f"chunk-{i}"},
                    }
                )
                time.sleep(args.delay)
        return 0

    if args.mode == "hang":
        # 吐一点增量后永不退出——只能靠 kill 收场
        if args.fmt == "pi":
            emit({"type": "session", "version": 3, "id": sid, "timestamp": _now(), "cwd": os.getcwd()})
            emit({"type": "agent_start"})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": "…"}})
        else:
            emit({"type": "thread.started", "thread_id": sid})
            emit({"type": "item.completed", "item": {"id": "item_0", "type": "agent_message", "text": "…"}})
        sys.stdout.flush()
        while True:
            time.sleep(0.2)

    if args.mode == "crash":
        # 吐一半后非零退出
        if args.fmt == "pi":
            emit({"type": "session", "version": 3, "id": sid, "timestamp": _now(), "cwd": os.getcwd()})
            emit({"type": "agent_start"})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": "半"}})
        else:
            emit({"type": "thread.started", "thread_id": sid})
            emit({"type": "item.completed", "item": {"id": "item_0", "type": "agent_message", "text": "半"}})
        sys.stdout.flush()
        time.sleep(0.05)
        os._exit(3)  # 模拟异常退出，不走清理

    if args.mode == "badjson":
        # 合法 → 非法 → 合法：解析器必须报错，而不是静默丢弃
        if args.fmt == "pi":
            emit({"type": "session", "version": 3, "id": sid, "timestamp": _now(), "cwd": os.getcwd()})
            emit({"type": "agent_start"})
        else:
            emit({"type": "thread.started", "thread_id": sid})
        emit_raw('{"type":"item.completed","item":{"type":"agent_message","text":"ok"')
        emit_raw("this is not json at all")
        emit_raw('{"type":"turn.completed","usage":{}}')
        sys.stdout.flush()
        time.sleep(0.05)
        return 0

    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KeyboardInterrupt:
        sys.exit(130)
