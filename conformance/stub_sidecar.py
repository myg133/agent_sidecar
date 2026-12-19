#!/usr/bin/env python3
"""最小参考 sidecar（**一致性自测用**，不是生产实现）。

它只实现 L1 契约里用例需要的那部分：受理 → 拉起假 agent → 解析 JSONL → 按契约产出事件 →
回调平台。它存在的目的有两个：

1. 让一致性套件**今天就能跑通**，而不是交付一堆没被执行过的测试代码；
2. 给 S2 的 Rust 实现一个**可对照的目标**——同一套用例必须对 Rust 版同样为绿。

它刻意做得朴素：单文件、仅标准库、进程用 ``subprocess``、HTTP 用 ``http.server``。

配置（``--config``，JSON）::

    {
      "platform": { "callback_url": "http://127.0.0.1:PORT/internal/callbacks" },
      "engines": {
        "fake": {
          "command": ["python", "fake_agent.py", "--mode", "normal", "--format", "pi"],
          "parser": "pi"
        }
      }
    }

引擎配置由**平台侧下发或共享版本化配置**提供（架构方案 §3.17）——本实现从配置文件读，
对应「版本化共享配置（GitOps）」那一支。
"""

from __future__ import annotations

import argparse
import calendar
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

PROTOCOL_VERSION = 2
#: 本桩受理的协议版本。v2 引入 runtime.baseUrl 与「令牌可注入引擎进程」的语义；
#: v1 仍受理（旧平台不发那两个字段，行为与从前一致）。
SUPPORTED_PROTOCOL_VERSIONS = (1, PROTOCOL_VERSION)


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def err(code: str, message: str, details: Any = None) -> dict:
    e: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        e["details"] = details
    return {"error": e}


def _parse_deadline(raw: Any) -> float | None:
    """`YYYY-MM-DDTHH:MM:SSZ` → Unix 秒；格式不符返回 None（与 Rust 侧 time::parse_rfc3339 同语义）。"""
    if not isinstance(raw, str) or len(raw) != 20:
        return None
    try:
        return calendar.timegm(time.strptime(raw, "%Y-%m-%dT%H:%M:%SZ"))
    except Exception:
        return None


def _view_status(status: str) -> str:
    """内部状态字符串 → 契约 RunViewStatus（completed → succeeded, suspended → waiting）。"""
    return {"completed": "succeeded", "suspended": "waiting"}.get(status, status)


# ── 步骤定义校验 ─────────────────────────────────────────────────────────

_STEP_STR_FIELDS = ("stageId", "stepId", "stepRunId", "instruction")
_TOOL_SCOPES = ("platform", "agent", "local")
_TRUST_LEVELS = ("read", "act", "submit")


def _normalize_step(raw: Any) -> dict | None:
    """校验平台回执里的下一步定义。

    对齐 Rust 侧 ``StepSpec`` 的反序列化要求（``serde_json::from_value::<StepSpec>``）：
    四个标识字段必填且为字符串，``tools`` 必填且每项是合法 ``ToolSpec``，
    ``outputSchema`` 必填。**不合规则返回 None**——调用方据此显式失败，不推进。
    """
    if not isinstance(raw, dict):
        return None
    for key in _STEP_STR_FIELDS:
        if not isinstance(raw.get(key), str):
            return None
    tools = raw.get("tools")
    if not isinstance(tools, list):
        return None
    for tool in tools:
        if not isinstance(tool, dict):
            return None
        if not isinstance(tool.get("name"), str):
            return None
        if not isinstance(tool.get("description"), str):
            return None
        if tool.get("scope") not in _TOOL_SCOPES:
            return None
        if "inputSchema" not in tool:
            return None
        if tool.get("minTrust") not in _TRUST_LEVELS:
            return None
    if "outputSchema" not in raw:
        return None
    return dict(raw)


# ── 引擎解析器：把外部 agent 的 JSONL 翻译成契约事件 ──────────────────────


def _usage_from(v: Any) -> dict | None:
    """引擎 JSONL 的 usage 对象 → 契约 Usage（inputTokens/outputTokens/cost）。"""
    if not isinstance(v, dict):
        return None
    out: dict[str, Any] = {}
    raw_in = v.get("input_tokens", v.get("inputTokens"))
    raw_out = v.get("output_tokens", v.get("outputTokens"))
    if isinstance(raw_in, (int, float)) and not isinstance(raw_in, bool):
        out["inputTokens"] = int(raw_in)
    if isinstance(raw_out, (int, float)) and not isinstance(raw_out, bool):
        out["outputTokens"] = int(raw_out)
    if isinstance(v.get("cost"), (int, float)) and not isinstance(v.get("cost"), bool):
        out["cost"] = float(v["cost"])
    return out or None


class ParseError(Exception):
    pass


class PiParser:
    """``pi --print --mode json``：会话 id 在首条 session.id；token 级增量。"""

    name = "pi"

    def __init__(self) -> None:
        self.agent_session_id: str | None = None
        self.output_text: str | None = None
        self.tool_calls: list[dict] = []
        self.usage: dict | None = None
        self.finished = False

    def feed(self, line: str) -> list[dict]:
        try:
            rec = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ParseError(f"pi JSONL 解析失败: {exc}") from exc
        if not isinstance(rec, dict) or "type" not in rec:
            raise ParseError("pi JSONL 记录缺少 type 字段")
        t = rec["type"]
        out: list[dict] = []
        if t == "session":
            self.agent_session_id = rec.get("id")
        elif t == "message_update":
            ev = rec.get("assistantMessageEvent") or {}
            if ev.get("type") == "text_delta" and ev.get("delta"):
                out.append({"type": "text", "text": ev["delta"]})
        elif t == "message_end":
            msg = rec.get("message") or {}
            usage = _usage_from(rec.get("usage")) or _usage_from(msg.get("usage"))
            if usage:
                self.usage = usage
            content = msg.get("content") or []
            text = "".join(c.get("text", "") for c in content if isinstance(c, dict))
            if text:
                self.output_text = text
            # pi 的工具调用以 content 块（toolCall / tool_call / tool_use）出现
            for c in content:
                if isinstance(c, dict) and c.get("type") in ("toolCall", "tool_call", "tool_use"):
                    self.tool_calls.append({
                        "toolName": c.get("name") or "",
                        "args": c.get("arguments", c.get("input", {})) or {},
                    })
        elif t == "agent_settled":
            self.finished = True
        return out


class CodexParser:
    """``codex exec --json``：会话 id 在首条 thread.started.thread_id；无 token 增量。"""

    name = "codex"

    def __init__(self) -> None:
        self.agent_session_id: str | None = None
        self.output_text: str | None = None
        self.tool_calls: list[dict] = []
        self.usage: dict | None = None
        self.finished = False

    def feed(self, line: str) -> list[dict]:
        try:
            rec = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ParseError(f"codex JSONL 解析失败: {exc}") from exc
        if not isinstance(rec, dict) or "type" not in rec:
            raise ParseError("codex JSONL 记录缺少 type 字段")
        t = rec["type"]
        out: list[dict] = []
        if t == "thread.started":
            self.agent_session_id = rec.get("thread_id")
        elif t == "item.started":
            item = rec.get("item") or {}
            if item.get("type") == "mcp_tool_call":
                self.tool_calls.append(
                    {"toolName": item.get("tool") or "", "args": item.get("arguments") or {}}
                )
        elif t == "item.completed":
            item = rec.get("item") or {}
            if item.get("type") == "agent_message" and item.get("text"):
                self.output_text = item["text"]
                out.append({"type": "text", "text": item["text"]})
        elif t == "turn.completed":
            usage = _usage_from(rec.get("usage"))
            if usage:
                self.usage = usage
            self.finished = True
        return out


class RawTextParser:
    """纯文本输出：每行一段文本；无会话 id；EOF 即结束（无显式结束标志）。"""

    name = "raw_text"

    def __init__(self) -> None:
        self.agent_session_id: str | None = None
        self.output_text: str | None = None
        self.lines: list[str] = []
        self.tool_calls: list[dict] = []
        self.usage: dict | None = None
        self.finished = True  # EOF 即结束

    def feed(self, line: str) -> list[dict]:
        text = line.rstrip("\r")
        if not text:
            return []
        self.lines.append(text)
        self.output_text = "\n".join(self.lines)
        return [{"type": "text", "text": text}]


PARSERS = {"pi": PiParser, "codex": CodexParser, "raw_text": RawTextParser}


# ── 运行单元 ─────────────────────────────────────────────────────────────


class Run:
    def __init__(self, run_id: str, attempt_id: str, session_id: str, step: dict, runtime: dict,
                 trace_id: str | None = None) -> None:
        self.run_id = run_id
        self.attempt_id = attempt_id
        self.session_id = session_id
        self.trace_id = trace_id
        self.engine_name = runtime.get("engine")
        self.event_gate = threading.Lock()
        self.settled_emitted = False
        self.step = step
        self.runtime = runtime
        self.status = "dispatching"
        self.proc: subprocess.Popen | None = None
        self.cancel_requested = False
        self.finished = False
        self.bound_session_id: str | None = None  # 已上报给平台的 engine 会话 id
        self.timed_out = False
        self.lock = threading.Lock()
        self.last_activity = time.time()
        self.started_at = now_iso()
        self.session_dir: str | None = None
        self.run_dir: str | None = None
        self.code_dir: str | None = None
        self.artifact_dir: str | None = None
        self.session_lock_fd: int | None = None
        self.mcp_complete: dict | None = None
        self.mcp_fatal: dict | None = None
        self.mcp_config_path: str | None = None
        self.mcp_token: str | None = None
        # SSE 交付模式：事件流 + 回执等待/幂等缓存
        self.event_log: list[dict] = []
        self.event_seq = 0
        self.event_settled = False
        self.event_cond = threading.Condition()
        self.pending_receipts: dict[str, dict] = {}
        self.receipt_results: dict[str, tuple[str, dict]] = {}
        self.last_callback_id: str | None = None
        self.usage: dict | None = None


# ── sidecar 主体 ─────────────────────────────────────────────────────────


def _safe_name(value: str) -> str:
    """与 Rust lifecycle::safe_name 同语义：字母数字/_/- 保留，其余按 %XX 编码（防路径穿越）。"""
    out: list[str] = []
    for b in value.encode("utf-8"):
        if (48 <= b <= 57) or (65 <= b <= 90) or (97 <= b <= 122) or b in (0x5F, 0x2D):
            out.append(chr(b))
        else:
            out.append(f"%{b:02X}")
    return "".join(out) or "%00"


def _has_model_placeholders(cfg: dict) -> bool:
    args = list(cfg.get("command") or [])[1:] + list(cfg.get("resume_args") or [])
    return any("{{modelId}}" in str(a) or "{{baseUrl}}" in str(a) for a in args)


def _engine_model_source(cfg: dict) -> str:
    """与 Rust EngineConfig::effective_model_source 同语义：显式优先，否则按注入通道推断。"""
    explicit = cfg.get("model_source")
    if explicit in ("engine", "platform"):
        return explicit
    if cfg.get("model_env") is not None or _has_model_placeholders(cfg):
        return "platform"
    return "engine"


class Sidecar:
    def __init__(self, config: dict, work_root: str | None = None, bridge_base: str | None = None) -> None:
        self.config = config
        self.bridge_base = bridge_base
        self.work_root = Path(work_root) if work_root else Path(tempfile.gettempdir()) / "agent-sidecar-work-py"
        self.work_root.mkdir(parents=True, exist_ok=True)
        self.session_locks: set[str] = set()
        # 模型来源模式校验（与 Rust 启动期 fail-fast 对齐）
        for name, cfg in (config.get("engines") or {}).items():
            if cfg.get("model_source") not in (None, "engine", "platform"):
                raise ValueError(f"引擎 {name} model_source 非法: {cfg.get('model_source')}")
            src = _engine_model_source(cfg)
            has_channel = cfg.get("model_env") is not None or _has_model_placeholders(cfg)
            if src == "platform" and not has_channel:
                raise ValueError(f"引擎 {name} model_source=platform 需要 model_env 或模型占位符")
            if cfg.get("model_source") == "engine" and has_channel:
                raise ValueError(f"引擎 {name} model_source=engine 与 model_env/模型占位符冲突")
            tb = cfg.get("tool_bridge")
            if tb not in (None, "stdin", "mcp"):
                raise ValueError(f"引擎 {name} tool_bridge 非法: {tb}（仅支持 stdin / mcp）")
            if tb == "mcp" and not any("{{mcpConfig}}" in str(a) for a in (cfg.get("command") or [])):
                raise ValueError(f"引擎 {name} tool_bridge=mcp 需要在 command 中配置 {{{{mcpConfig}}}} 占位符")
        self.delivery = (config.get("platform", {}).get("delivery") or "callback").lower()
        if self.delivery not in ("callback", "sse"):
            raise ValueError(f"platform.delivery 非法: {self.delivery}（仅支持 callback / sse）")
        self.platform_url = config.get("platform", {}).get("callback_url", "")
        self.callback_token = config.get("platform", {}).get("callback_token")
        self.callback_ca_cert = config.get("platform", {}).get("callback_ca_cert")
        self.coalesce_ms = int(config.get("platform", {}).get("stream_coalesce_ms") or 0)
        self.coalesce_max_bytes = max(1, int(config.get("platform", {}).get("stream_coalesce_max_bytes") or 4096))
        self.engines = config.get("engines", {})
        self.runs: dict[str, Run] = {}
        self.accepted: dict[str, dict] = {}  # attemptId -> 受理回执（幂等）
        self.attempt_bodies: dict[str, str] = {}  # attemptId -> 请求体指纹
        self.limits: dict[str, int] = {"concurrencyTotal": 8, "concurrencyPerEngine": 4, "timeoutSeconds": 600}
        self.lock = threading.Lock()
        self.stats_lock = threading.Lock()
        self.metrics: dict[str, int] = {
            "settled_completed": 0,
            "settled_failed": 0,
            "settled_cancelled": 0,
            "settled_suspended": 0,
            "callbacks_delivered": 0,
            "callbacks_failed": 0,
        }

    # ── HTTP 出站（回调平台）──
    def _post(self, url: str, payload: dict, attempts: int = 4) -> dict | None:
        """回调平台。失败时**用同一条消息**（同一 callbackId）有界重试。

        重送必须沿用原 callbackId 与原请求体——这是回调幂等的前提。
        """
        import urllib.error
        import urllib.request

        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self.callback_token:
            headers["Authorization"] = f"Bearer {self.callback_token}"
        ssl_ctx = None
        if self.callback_ca_cert:
            import ssl

            ssl_ctx = ssl.create_default_context(cafile=self.callback_ca_cert)
        for i in range(attempts):
            req = urllib.request.Request(url, data=data, headers=headers)
            delay = 0.1 * (i + 1)
            try:
                with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
                    body = resp.read().decode("utf-8")
                    return json.loads(body) if body else {}
            except urllib.error.HTTPError as exc:
                # 429（限流）与 5xx（上游）在截止时间内有界退避；其余 4xx 是协议错误，不重试
                if exc.code != 429 and exc.code < 500:
                    return None
                if exc.code == 429:
                    raw = (exc.headers or {}).get("Retry-After") if exc.headers is not None else None
                    try:
                        delay = min(float(raw), 5.0) if raw is not None else delay
                    except (TypeError, ValueError):
                        pass
                last = exc
            except Exception:
                last = None
            if i < attempts - 1:
                time.sleep(delay)
        return None

    def _emit(self, run: Run, kind: str, payload: dict, settled: bool = False) -> dict | None:
        if self.delivery == "sse":
            return self._emit_sse(run, kind, payload, settled)
        # 事件顺序闸门：settled 之后不再发普通事件；普通事件不得越过在途 settled。
        with run.event_gate:
            if settled:
                if run.settled_emitted:
                    return None
                run.settled_emitted = True
            elif run.settled_emitted:
                return None
            msg = {
                "protocolVersion": PROTOCOL_VERSION,
                "kind": kind,
                "runId": run.run_id,
                "attemptId": run.attempt_id,
                "stepRunId": run.step.get("stepRunId"),
                "sessionId": run.session_id,
                "traceId": run.trace_id or run.run_id,
                "callbackId": f"cb_{uuid.uuid4().hex[:12]}",
                **payload,
            }
            run.last_callback_id = msg["callbackId"]
            reply = self._post(self.platform_url, msg)
            with self.stats_lock:
                if reply is not None:
                    self.metrics["callbacks_delivered"] += 1
                else:
                    self.metrics["callbacks_failed"] += 1
            return reply

    def _emit_sse(self, run: Run, kind: str, payload: dict, settled: bool) -> dict | None:
        """无回调交付：事件追加到 run 事件流；tool_call/step_completed 等平台端点回执。"""
        msg = {
            "protocolVersion": PROTOCOL_VERSION,
            "kind": kind,
            "runId": run.run_id,
            "attemptId": run.attempt_id,
            "stepRunId": run.step.get("stepRunId"),
            "sessionId": run.session_id,
            "traceId": run.trace_id or run.run_id,
            "callbackId": f"cb_{uuid.uuid4().hex[:12]}",
            **payload,
        }
        need_wait = (not settled) and kind in ("tool_call", "step_completed")
        cid = msg["callbackId"]
        entry: dict | None = None
        with run.event_gate:
            if settled:
                if run.settled_emitted:
                    return None
                run.settled_emitted = True
            elif run.settled_emitted:
                return None
            run.last_callback_id = cid
            with run.event_cond:
                if need_wait:
                    entry = {"kind": kind, "ready": None, "event": threading.Event()}
                    run.pending_receipts[cid] = entry
                run.event_seq += 1
                if kind == "settled":
                    run.event_settled = True
                run.event_log.append({"seq": run.event_seq, "event": msg})
                run.event_cond.notify_all()
                if settled:
                    # 唤醒并清空等待回执的 waiter（None → 已收尾）
                    for pending in run.pending_receipts.values():
                        pending["ready"] = None
                        pending["event"].set()
                    run.pending_receipts.clear()
        with self.stats_lock:
            self.metrics["callbacks_delivered"] += 1
        if not need_wait or entry is None:
            return {"ack": True}
        # 等平台回执（不持 event_gate）；周期检查 run 终态以便取消/收尾退出
        while True:
            if entry["event"].wait(timeout=0.2):
                return entry["ready"]
            if run.finished or run.settled_emitted:
                return None

    # ── 目录与会话锁 ──
    def _session_dir(self, session_id: str) -> Path:
        d = self.work_root / "sessions" / _safe_name(session_id)
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _prepare_run_dirs(self, run_id: str) -> tuple[Path, Path, Path]:
        run_dir = self.work_root / "runs" / _safe_name(run_id)
        code = run_dir / "code"
        artifacts = run_dir / "artifacts"
        code.mkdir(parents=True, exist_ok=True)
        artifacts.mkdir(parents=True, exist_ok=True)
        return run_dir, code, artifacts

    def _acquire_session_lock(self, session_id: str) -> int | None:
        lock_dir = self.work_root / ".session_locks"
        lock_dir.mkdir(parents=True, exist_ok=True)
        path = lock_dir / f"{_safe_name(session_id)}.lock"
        fd = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            import fcntl
        except ImportError:
            return fd  # 非 POSIX：退化为仅进程内互斥
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            return None
        return fd

    def _write_session_record(self, session_dir: str | None, agent_session_id: str, run: "Run") -> None:
        if not session_dir:
            return
        try:
            Path(session_dir, "session.json").write_text(
                json.dumps(
                    {
                        "agentSessionId": agent_session_id,
                        "runId": run.run_id,
                        "attemptId": run.attempt_id,
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
        except Exception:
            pass

    def _read_session_record(self, session_dir: str | None) -> dict | None:
        if not session_dir:
            return None
        try:
            return json.loads(Path(session_dir, "session.json").read_text(encoding="utf-8"))
        except Exception:
            return None

    def _rollback_accepted(self, attempt_id: str) -> None:
        self.accepted.pop(attempt_id, None)
        self.attempt_bodies.pop(attempt_id, None)

    # ── 受理 ──
    def dispatch(self, body: dict) -> tuple[int, dict]:
        if body.get("protocolVersion") not in SUPPORTED_PROTOCOL_VERSIONS:
            return 422, err("UNSUPPORTED_VERSION", f"仅支持 protocolVersion={SUPPORTED_PROTOCOL_VERSIONS}")
        attempt_id = body.get("attemptId")
        if not attempt_id or not body.get("runId") or not body.get("sessionId"):
            return 422, err("INVALID_PAYLOAD", "缺少 runId / attemptId / sessionId")
        if not body.get("step"):
            return 422, err("INVALID_PAYLOAD", "缺少 step")
        runtime = body.get("runtime") or {}
        engine_name = runtime.get("engine")
        if engine_name not in self.engines:
            return 422, err("INVALID_PAYLOAD", f"未知 engine: {engine_name}")
        tool_bridge = self.engines[engine_name].get("tool_bridge")
        if tool_bridge not in (None, "stdin", "mcp"):
            return 422, err("INVALID_PAYLOAD", f"未知 tool_bridge: {tool_bridge}（仅支持 stdin / mcp）")
        agent_session_id = runtime.get("agentSessionId")
        if agent_session_id is not None and (not isinstance(agent_session_id, str) or not agent_session_id):
            return 422, err("INVALID_PAYLOAD", "agentSessionId 不能为空")
        if runtime.get("deadlineAt") is not None and _parse_deadline(runtime.get("deadlineAt")) is None:
            return 422, err("INVALID_PAYLOAD", f"deadlineAt 不是合法 RFC3339 时间戳: {runtime.get('deadlineAt')}")

        fingerprint = json.dumps(body, sort_keys=True, ensure_ascii=False)
        receipt = {
            "protocolVersion": PROTOCOL_VERSION,
            "runId": body["runId"],
            "attemptId": attempt_id,
            "status": "accepted",
        }
        # 单锁 check-and-reserve（受理幂等，与 Rust 实现同语义）
        with self.lock:
            if attempt_id in self.accepted:
                if self.attempt_bodies.get(attempt_id) != fingerprint:
                    return 409, err("IDEMPOTENCY_CONFLICT", "attemptId 已被不同请求体占用")
                return 202, self.accepted[attempt_id]
            self.accepted[attempt_id] = receipt
            self.attempt_bodies[attempt_id] = fingerprint
            old = self.runs.get(body["runId"])

        # 同一 runId 的新 attempt 取代旧 attempt：先收掉旧进程，防止漏杀
        if old is not None and not old.finished:
            old.cancel_requested = True
            self._kill(old)
            self._settle(old, "cancelled", None)

        session_id = body["sessionId"]
        # 跨副本会话锁：同一 sessionId 同时只允许一个活跃 attempt（STALE_SESSION）
        with self.lock:
            if session_id in self.session_locks:
                conflict = True
            else:
                self.session_locks.add(session_id)
                conflict = False
        if conflict:
            self._rollback_accepted(attempt_id)
            return 409, err("STALE_SESSION", "会话锁被他人持有")
        lock_fd = self._acquire_session_lock(session_id)
        if lock_fd is None:
            with self.lock:
                self.session_locks.discard(session_id)
            self._rollback_accepted(attempt_id)
            return 409, err("STALE_SESSION", "会话锁被他人持有")

        # 目录三块分离：sessions/<session>、runs/<runId>/{code,artifacts}
        try:
            session_dir = self._session_dir(session_id)
            run_dir, code_dir, artifact_dir = self._prepare_run_dirs(body["runId"])
        except Exception as exc:
            with self.lock:
                self.session_locks.discard(session_id)
            os.close(lock_fd)
            self._rollback_accepted(attempt_id)
            return 500, err("WORKDIR_FAILED", str(exc))

        # 限额：total / per-engine 并发满 → 429 TOO_MANY_RUNS（可用 Retry-After 重试）
        with self.lock:
            active = [r for r in self.runs.values() if not r.finished]
            total = len(active)
            per_engine = sum(1 for r in active if r.engine_name == engine_name)
            if total >= self.limits["concurrencyTotal"] or per_engine >= self.limits["concurrencyPerEngine"]:
                self.session_locks.discard(session_id)
                os.close(lock_fd)
                self._rollback_accepted(attempt_id)
                return 429, err(
                    "TOO_MANY_RUNS",
                    f"并发配额已满（total={self.limits['concurrencyTotal']}, per_engine={self.limits['concurrencyPerEngine']}）",
                )
            run = Run(
                body["runId"], attempt_id, session_id, body["step"], runtime,
                trace_id=body.get("traceId"),
            )
            run.session_dir = str(session_dir)
            run.run_dir = str(run_dir)
            run.code_dir = str(code_dir)
            run.artifact_dir = str(artifact_dir)
            run.session_lock_fd = lock_fd
            self.runs[body["runId"]] = run

        threading.Thread(target=self._drive, args=(run, engine_name), daemon=True).start()
        return 202, receipt

    # ── 引擎驱动 ──
    def _drive(self, run: Run, engine_name: str) -> None:
        """引擎驱动（**attempt 级**）：多步推进时循环执行步骤。

        **多步推进**：平台在 ``step_completed`` 回执里回 ``next`` / ``retry`` 时会带回
        下一步的 ``StepSpec``；sidecar 换上新步骤继续跑——同一 ``sessionId``、同一
        ``attemptId``、新的 ``stepRunId``。预算是 attempt 级的（跨步骤累计）。
        """
        cfg = self.engines[engine_name]
        deadline = self._deadline(run)
        budget = float(run.runtime.get("budgetSeconds") or 30)
        started = time.time()

        # 续跑历史校验：平台下发了 agentSessionId 但会话目录无匹配 session.json
        # → SESSION_HISTORY_UNAVAILABLE（由平台决定是否改用全新上下文重派）
        want_sid = run.runtime.get("agentSessionId")
        if want_sid:
            rec = self._read_session_record(run.session_dir)
            if not rec or rec.get("agentSessionId") != want_sid:
                self._settle(
                    run,
                    "failed",
                    err(
                        "SESSION_HISTORY_UNAVAILABLE",
                        f"会话历史缺失或与 agentSessionId 不匹配: {want_sid}",
                    ),
                )
                return

        # 看门狗：预算与截止时间必须独立于「引擎是否还在吐字」而生效——
        # hang 模式下引擎永不输出，检查写在读行循环里就永远不会触发。
        def watchdog() -> None:
            while not run.finished:
                if run.cancel_requested:
                    return
                if time.time() > deadline or (time.time() - started) > budget:
                    run.timed_out = True
                    self._kill(run)
                    return
                time.sleep(0.05)

        threading.Thread(target=watchdog, daemon=True).start()

        # 心跳：租约由平台持有，sidecar 只能申请续租（§3.16 ①）。
        # 平台回 stop 表示该 attempt 已失效 —— 必须立刻中止本地执行。
        hb_interval = float(run.runtime.get("heartbeatIntervalSeconds") or 0)
        if hb_interval > 0:
            def heartbeat_loop() -> None:
                while not run.finished and not run.cancel_requested:
                    time.sleep(hb_interval)
                    if run.finished:
                        return
                    reply = self._emit(run, "heartbeat", {})
                    if reply and reply.get("command") == "stop":
                        run.cancel_requested = True
                        self._kill(run)
                        return

            threading.Thread(target=heartbeat_loop, daemon=True).start()

        if cfg.get("tool_bridge") == "mcp":
            token = uuid.uuid4().hex + uuid.uuid4().hex
            base = f"{self.bridge_base or 'http://127.0.0.1:0'}/internal/bridge/{run.run_id}"
            try:
                cfg_path = Path(run.run_dir or ".") / "mcp.json"
                cfg_path.write_text(
                    json.dumps(
                        {
                            "mcpServers": {
                                "platform": {
                                    "command": sys.executable,
                                    "args": [
                                        str(Path(__file__).resolve()),
                                        "mcp-bridge",
                                        "--url", base,
                                        "--token", token,
                                    ],
                                    "exposure": "direct",
                                    "timeout": 3600,
                                }
                            }
                        },
                        ensure_ascii=False,
                    ),
                    encoding="utf-8",
                )
                run.mcp_config_path = str(cfg_path)
                run.mcp_token = token
            except Exception as exc:
                self._settle(run, "failed", err("MCP_BRIDGE_FAILED", str(exc)))
                return

        while True:
            outcome = self._run_step(run, cfg, deadline, budget, started)
            kind = outcome["kind"]
            if kind == "advance":
                # 换下一步：工具边界与 stepRunId 都跟着新步骤走
                run.step = outcome["step"]
                continue
            if kind == "finish":
                self._settle(run, "completed", None)
            elif kind == "suspend":
                # 平台已登记等待条件：sidecar 清理并释放会话锁，run 保持可恢复
                self._settle(run, "suspended", None)
            elif kind == "cancelled":
                self._settle(run, "cancelled", None)
            else:
                self._settle(run, "failed", outcome.get("error"))
            return

    def _run_step(self, run: Run, cfg: dict, deadline: float, budget: float, started: float) -> dict:
        """执行**一步**：拉起进程 → 解析 JSONL → 交付结构化结果 → 由平台裁决。"""
        # 预算跨步骤累计：这一步可能已经没时间了——不得再拉起引擎
        if time.time() > deadline or (time.time() - started) > budget:
            return {"kind": "fail", "error": err("TIMEOUT", "执行超出预算或截止时间")}

        parser = PARSERS[cfg.get("parser", "pi")]()
        cmd = list(cfg["command"])
        tool_bridge_stdin = cfg.get("tool_bridge") == "stdin"
        # 模型配置两模式兼容：platform 模式才注入 runtime 模型字段（env + argv 占位符）；
        # engine 模式一律忽略（v1 行为）。令牌只进环境变量，不提供 argv 占位符。
        model_source = _engine_model_source(cfg)
        model_id_val = str(run.runtime.get("modelId") or "") if model_source == "platform" else ""
        base_url_val = str(run.runtime.get("baseUrl") or "") if model_source == "platform" else ""
        session_dir_val = run.session_dir or ""
        if cmd:
            rendered_cmd = [cmd[0]]
            for a in cmd[1:]:
                s_a = (
                    str(a).replace("{{sessionDir}}", session_dir_val)
                    .replace("{{mcpConfig}}", run.mcp_config_path or "")
                )
                if model_source == "platform":
                    s_a = s_a.replace("{{modelId}}", model_id_val).replace("{{baseUrl}}", base_url_val)
                rendered_cmd.append(s_a)
            cmd = rendered_cmd
        # 续跑：runtime.agentSessionId 存在时才追加 resume_args，并注入环境变量
        agent_sid = run.runtime.get("agentSessionId")
        env = os.environ.copy()
        if model_source == "platform":
            model_env = cfg.get("model_env") or {}
            for key, field in (("model", "modelId"), ("base_url", "baseUrl"), ("token", "modelToken")):
                var = model_env.get(key)
                val = run.runtime.get(field)
                if var and val is not None:
                    env[str(var)] = str(val)
        # 三块目录（与 Rust 实现一致的引擎环境变量）
        if run.code_dir:
            env["AGENT_SIDECAR_CODE_DIR"] = run.code_dir
        if run.artifact_dir:
            env["AGENT_SIDECAR_ARTIFACT_DIR"] = run.artifact_dir
        if run.session_dir:
            env["AGENT_SIDECAR_SESSION_DIR"] = run.session_dir
        if agent_sid:
            def _render(tpl: str) -> str:
                return (
                    tpl.replace("{{agentSessionId}}", str(agent_sid))
                    .replace("{{sessionId}}", run.session_id)
                    .replace("{{instruction}}", str((run.step or {}).get("instruction", "")))
                    .replace("{{stepRunId}}", str((run.step or {}).get("stepRunId", "")))
                    .replace("{{modelId}}", model_id_val)
                    .replace("{{baseUrl}}", base_url_val)
                    .replace("{{sessionDir}}", session_dir_val)
                    .replace("{{mcpConfig}}", run.mcp_config_path or "")
                )

            cmd += [_render(t) for t in (cfg.get("resume_args") or [])]
            env["AGENT_SIDECAR_AGENT_SESSION_ID"] = str(agent_sid)
        try:
            run.proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE if tool_bridge_stdin else None,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=env,
                cwd=run.code_dir or None,
            )
        except Exception as exc:
            return {"kind": "fail", "error": err("ENGINE_SPAWN_FAILED", str(exc))}

        run.status = "running"
        # 可选 turn 文本合并（默认关闭）：与 Rust 实现同语义，窗口内合并连续文本增量。
        pending_text = {"text": "", "since": 0.0}

        def _flush_pending() -> None:
            if pending_text["text"]:
                out_text = pending_text["text"]
                pending_text["text"] = ""
                pending_text["since"] = 0.0
                self._emit(run, "turn", {"text": out_text})

        try:
            assert run.proc.stdout is not None
            for line in run.proc.stdout:
                line = line.strip()
                if not line:
                    continue
                if run.cancel_requested:
                    break
                if run.mcp_fatal is not None:
                    fatal = run.mcp_fatal
                    run.mcp_fatal = None
                    self._kill(run)
                    return {"kind": "fail", "error": err(fatal["code"], fatal["message"])}
                if run.timed_out:
                    return {"kind": "fail", "error": err("TIMEOUT", "执行超出预算或截止时间")}
                if (
                    self.coalesce_ms > 0
                    and pending_text["text"]
                    and (time.time() - pending_text["since"]) * 1000 >= self.coalesce_ms
                ):
                    _flush_pending()
                try:
                    events = parser.feed(line)
                except ParseError as exc:
                    self._kill(run)
                    return {"kind": "fail", "error": err("AGENT_OUTPUT_INVALID", str(exc))}
                # 会话绑定：拿到 engine 会话 id 时告知平台，由平台持久化 binding
                # （多步时每步是新引擎进程 → 会话 id 会变 → 变了就重新上报）
                if parser.agent_session_id and run.bound_session_id != parser.agent_session_id:
                    _flush_pending()
                    run.bound_session_id = parser.agent_session_id
                    self._write_session_record(run.session_dir, parser.agent_session_id, run)
                    self._emit(run, "turn", {"engine": run.runtime.get("engine"), "agentSessionId": parser.agent_session_id})
                for ev in events:
                    if ev["type"] == "text":
                        if self.coalesce_ms == 0:
                            self._emit(run, "turn", {"text": ev["text"]})
                        else:
                            if not pending_text["text"]:
                                pending_text["since"] = time.time()
                            pending_text["text"] += ev["text"]
                            if len(pending_text["text"]) >= self.coalesce_max_bytes:
                                _flush_pending()
                tool_calls = parser.tool_calls
                parser.tool_calls = []
                if tool_calls:
                    _flush_pending()
                for tc in tool_calls:
                    # 工具边界：只能调用**本步**声明过的工具（换了步骤，声明也跟着换）
                    declared = {t.get("name") for t in (run.step.get("tools") or [])}
                    if declared and tc["toolName"] not in declared:
                        return {"kind": "fail", "error": err("TOOL_NOT_DECLARED", f"工具未在本步声明: {tc['toolName']}")}
                    # 工具入参不得携带执行标识或回调地址（§3.13 铁律）
                    banned = {"runId", "attemptId", "stepRunId", "sessionId", "callbackId", "callbackUrl", "traceId"}
                    if banned & set((tc["args"] or {}).keys()):
                        return {"kind": "fail", "error": err("TOOL_ARGS_FORBIDDEN", "工具入参携带了执行标识或回调地址")}
                    # tool_result 是**平台 → sidecar** 的回执，走 HTTP 响应体，不再反向发事件
                    reply = self._emit(run, "tool_call", {"toolName": tc["toolName"], "args": tc["args"]})
                    if reply is None:
                        self._kill(run)
                        return {"kind": "fail", "error": err("PLATFORM_UNREACHABLE", "平台回调失败")}
                    # 需要回注引擎时：把 tool_result 写成一行 JSON 送入引擎 stdin
                    if tool_bridge_stdin and run.proc is not None and run.proc.stdin is not None:
                        line: dict[str, Any] = {"type": "tool_result", "toolName": tc["toolName"]}
                        if run.last_callback_id:
                            line["callbackId"] = run.last_callback_id
                        if "result" in reply:
                            line["result"] = reply["result"]
                        if "error" in reply:
                            line["error"] = reply["error"]
                        try:
                            run.proc.stdin.write(json.dumps(line, ensure_ascii=False) + "\n")
                            run.proc.stdin.flush()
                        except Exception as exc:
                            self._kill(run)
                            return {
                                "kind": "fail",
                                "error": err("ENGINE_TOOL_BRIDGE_FAILED", f"向引擎 stdin 写入 tool_result 失败: {exc}"),
                            }
            # 步骤读循环结束 → flush 剩余合并文本；再关掉引擎 stdin
            _flush_pending()
            if run.proc is not None and run.proc.stdin is not None:
                try:
                    run.proc.stdin.close()
                except Exception:
                    pass
            rc = run.proc.wait(timeout=10) if run.proc else 0
            if run.cancel_requested:
                return {"kind": "cancelled"}
            if run.timed_out:
                return {"kind": "fail", "error": err("TIMEOUT", "执行超出预算或截止时间")}
            if run.mcp_fatal is not None:
                fatal = run.mcp_fatal
                run.mcp_fatal = None
                return {"kind": "fail", "error": err(fatal["code"], fatal["message"])}
            if rc != 0:
                return {"kind": "fail", "error": err("AGENT_EXIT_NONZERO", f"引擎退出码 {rc}")}
            if run.mcp_complete is not None:
                state = run.mcp_complete
                run.mcp_complete = None
                if state.get("error"):
                    e = state["error"]
                    return {
                        "kind": "fail",
                        "error": err(e.get("code", "PLATFORM_UNREACHABLE"), e.get("message", "")),
                    }
                return self._decide_action(run, state.get("action"))
            if not parser.finished:
                return {"kind": "fail", "error": err("AGENT_OUTPUT_INVALID", "引擎未给出结束标志")}
            # 引擎正常结束 → 产出 step_completed，由平台裁决 next/retry/finish/fail/suspend
            step_usage = getattr(parser, "usage", None)
            if step_usage:
                if run.usage is None:
                    run.usage = {}
                for key in ("inputTokens", "outputTokens", "cost"):
                    if key in step_usage:
                        run.usage[key] = run.usage.get(key, 0) + step_usage[key]
            return self._complete_step(run, parser, step_usage)
        except subprocess.TimeoutExpired:
            self._kill(run)
            return {"kind": "fail", "error": err("TIMEOUT", "引擎未在预期时间内结束")}
        except Exception as exc:  # pragma: no cover - 兜底
            self._kill(run)
            return {"kind": "fail", "error": err("INTERNAL", str(exc))}

    def _deadline(self, run: Run) -> float:
        raw = run.runtime.get("deadlineAt")
        if not raw:
            return time.time() + 3600
        try:
            # deadlineAt 是 UTC 字符串；time.mktime 会当本地时间解释（东八区下直接早 8 小时 → 立即超时）
            return calendar.timegm(time.strptime(raw.replace("Z", ""), "%Y-%m-%dT%H:%M:%S"))
        except Exception:
            return time.time() + 3600

    def _complete_step(self, run: Run, parser: Any, step_usage: dict | None = None) -> dict:
        """交付一步的结构化结果，交由平台裁决——这是系统流程与 agent 流程的唯一交接点。

        裁决为 ``next`` / ``retry`` 时，回执里必须带下一步的 ``StepSpec``：
        带了就继续执行下一步（换新 ``stepRunId``），没带就**显式失败**——不得谎报完成。
        """
        text = parser.output_text
        status = "missing_output"
        output: Any = None
        if text:
            try:
                output = json.loads(text)
                status = "submitted"
            except Exception:
                status = "missing_output"
        payload: dict[str, Any] = {"status": status}
        if output is not None:
            payload["output"] = output
        if step_usage:
            payload["usage"] = step_usage
        reply = self._emit(run, "step_completed", payload)
        if reply is None:
            # fail-closed：投递失败/非 2xx → 不得当作 finish 谎报完成
            return {
                "kind": "fail",
                "error": err(
                    "PLATFORM_UNREACHABLE",
                    "step_completed 回调未拿到回执（投递失败或平台返回非 2xx）",
                ),
            }
        action = reply.get("stepAction")
        return self._decide_action(run, action if isinstance(action, dict) else None)

    def _decide_action(self, run: Run, action: dict | None) -> dict:
        if not isinstance(action, dict):
            # 2xx 但平台没给 stepAction → 按 finish 收尾（v1/旧平台兼容语义）
            return {"kind": "finish"}
        act = action.get("action")
        if act in ("next", "retry"):
            retry = act == "retry"
            raw_step = action.get("step")
            if not isinstance(raw_step, dict):
                # 没带下一步定义 → 显式失败（不谎报完成）
                return {
                    "kind": "fail",
                    "error": err(
                        "STEP_RETRY_MISSING_STEP" if retry else "STEP_NEXT_UNSUPPORTED",
                        "平台要求 retry 但回执未带步骤定义（step）" if retry
                        else "平台要求 next 但回执未带下一步定义（step）",
                    ),
                }
            step = _normalize_step(raw_step)
            if step is None:
                return {"kind": "fail", "error": err("STEP_SPEC_INVALID", "平台回执里的步骤定义不合法")}
            current = run.step or {}
            if step["stepRunId"] == current.get("stepRunId"):
                return {
                    "kind": "fail",
                    "error": err(
                        "STEP_RUN_ID_REUSED",
                        "下一步的 stepRunId 必须换新（契约：下一步/业务重试/中断恢复均分配新 id）",
                    ),
                }
            return {"kind": "advance", "step": step}
        if act == "fail":
            return {"kind": "fail", "error": err("STEP_FAILED", "平台裁决该步骤失败")}
        if act == "suspend":
            return {"kind": "suspend"}
        # 未知取值按 finish 处理：契约 §9 要求消费方容忍未知枚举值
        return {"kind": "finish"}

    def _kill(self, run: Run) -> None:
        proc = run.proc
        if proc is None or proc.poll() is not None:
            return
        try:
            proc.kill()
            proc.wait(timeout=5)
        except Exception:
            pass

    def _settle(self, run: Run, status: str, error: dict | None) -> None:
        # 在 run.lock 内完成「检查 + 发送」：并发调用者必须等 settled 真正发完才返回
        with run.lock:
            if run.finished:
                return
            run.finished = True
            run.status = status
            # 契约：引擎进程与会话锁清理完成后才发 settled
            fd = run.session_lock_fd
            run.session_lock_fd = None
            if fd is not None:
                try:
                    os.close(fd)
                except Exception:
                    pass
            with self.lock:
                self.session_locks.discard(run.session_id)
            with self.stats_lock:
                key = {
                    "completed": "settled_completed",
                    "failed": "settled_failed",
                    "cancelled": "settled_cancelled",
                    "suspended": "settled_suspended",
                }.get(status, "settled_failed")
                self.metrics[key] += 1
            payload: dict[str, Any] = {"runtimeStatus": status}
            if run.usage:
                payload["usage"] = dict(run.usage)
            if error:
                # err() 返回 {"error": {...}}，取内层以符合契约的 Error 结构
                payload["error"] = error.get("error", error) if isinstance(error, dict) else error
            self._emit(run, "settled", payload, settled=True)

    # ── 平台 → sidecar ──
    def cancel(self, run_id: str) -> tuple[int, dict]:
        run = self.runs.get(run_id)
        if run is None:
            return 404, err("NOT_FOUND", run_id)
        # 已终态的 run 不能再「取消」：返回 STALE_ATTEMPT
        if run.finished:
            return 409, err("STALE_ATTEMPT", "执行已结束")
        run.cancel_requested = True
        self._kill(run)
        return 202, {"protocolVersion": PROTOCOL_VERSION, "runId": run_id, "attemptId": run.attempt_id, "status": "accepted"}

    def heartbeat(self, run_id: str, body: dict) -> tuple[int, dict]:
        run = self.runs.get(run_id)
        if run is None:
            return 404, err("NOT_FOUND", run_id)
        if run.finished:
            return 409, err("STALE_ATTEMPT", "执行已结束")
        # 租期由平台持有并按平台时钟计算；租约必须落在未来，不能给已过期的时间
        lease = int(run.runtime.get("heartbeatIntervalSeconds") or 5) * 4
        lease_until = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + lease))
        # 平台 → sidecar 的 stop 通道（SSE 模式无回调响应体，心跳/取消均可下发 stop）
        if isinstance(body, dict) and body.get("command") == "stop":
            run.cancel_requested = True
            self._kill(run)
            self._settle(run, "cancelled", None)
            return 200, {
                "protocolVersion": PROTOCOL_VERSION,
                "command": "stop",
                "leaseUntil": lease_until,
            }
        return 200, {
            "protocolVersion": PROTOCOL_VERSION,
            "command": "continue",
            "leaseUntil": lease_until,
        }

    def kill_all(self) -> int:
        """退出时杀光所有 run —— P0 不变式：收到 SIGTERM 后若只关 HTTP/gRPC 不碰 run，
        由它拉起的引擎进程会变成孤儿继续运行（白烧 token，工作目录也不释放）。"""
        leaked = 0
        for run in list(self.runs.values()):
            proc = run.proc
            if proc is not None and proc.poll() is None:
                leaked += 1
            run.cancel_requested = True
            self._kill(run)
            # 永远调 _settle（幂等）：若 drive 线程正在发 settled，会在 run.lock 上等它发完
            self._settle(run, "cancelled", None)
        return leaked

    def metrics_text(self) -> str:
        with self.lock:
            active = sum(1 for r in self.runs.values() if not r.finished)
        with self.stats_lock:
            m = dict(self.metrics)
        return (
            "# HELP sidecar_runs_active 当前活跃（已准入）的 run 数\n"
            "# TYPE sidecar_runs_active gauge\n"
            f"sidecar_runs_active {active}\n"
            "# HELP sidecar_runs_settled_total 已收敛 run 计数\n"
            "# TYPE sidecar_runs_settled_total counter\n"
            f'sidecar_runs_settled_total{{status="completed"}} {m["settled_completed"]}\n'
            f'sidecar_runs_settled_total{{status="failed"}} {m["settled_failed"]}\n'
            f'sidecar_runs_settled_total{{status="cancelled"}} {m["settled_cancelled"]}\n'
            f'sidecar_runs_settled_total{{status="suspended"}} {m["settled_suspended"]}\n'
            "# HELP sidecar_callbacks_total 回调投递计数\n"
            "# TYPE sidecar_callbacks_total counter\n"
            f'sidecar_callbacks_total{{outcome="delivered"}} {m["callbacks_delivered"]}\n'
            f'sidecar_callbacks_total{{outcome="failed"}} {m["callbacks_failed"]}\n'
        )

    def capabilities(self) -> dict:
        return {
            "protocolVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
            "engines": [
                {
                    "name": name,
                    "parser": cfg.get("parser", "pi"),
                    "available": True,
                    "supportsResume": bool(cfg.get("resume_args")),
                    "modelSource": _engine_model_source(cfg),
                }
                for name, cfg in self.engines.items()
            ],
            "schemaKeywords": [
                "type", "properties", "required", "additionalProperties", "items",
                "minItems", "maxItems", "description", "minimum", "maximum",
                "minLength", "maxLength", "enum",
            ],
            "limits": {
                "concurrencyTotal": self.limits["concurrencyTotal"],
                "concurrencyPerEngine": self.limits["concurrencyPerEngine"],
                "timeoutSeconds": self.limits["timeoutSeconds"],
            },
        }


# ── HTTP 门面 ─────────────────────────────────────────────────────────────


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def _send(self, status: int, payload: Any, headers: dict[str, str] | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, status: int, text: str, content_type: str) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self, sc: "Sidecar") -> bool:
        tokens = (sc.config.get("auth") or {}).get("bearer_tokens") or []
        if not tokens:
            return True
        auth = self.headers.get("Authorization") or ""
        if not auth.startswith("Bearer "):
            return False
        return auth[len("Bearer "):].strip() in tokens

    def _reject_unauthorized(self) -> None:
        self._send(
            401,
            err("UNAUTHORIZED", "缺少或无效的 Bearer token"),
            headers={"WWW-Authenticate": "Bearer"},
        )

    def _read_json(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:  # noqa: N802
        sc: Sidecar = self.server.sidecar  # type: ignore[attr-defined]
        if self.path.startswith("/healthz"):
            self._send(200, {"ok": True})
            return
        if not self._authorized(sc):
            self._reject_unauthorized()
            return
        if self.path.startswith("/v1/capabilities"):
            self._send(200, sc.capabilities())
        elif self.path.startswith("/metrics"):
            self._send_text(200, sc.metrics_text(), "text/plain; version=0.0.4; charset=utf-8")
        elif self.path.startswith("/v1/runs/"):
            split = urlsplit(self.path)
            parts = [p for p in split.path.split("/") if p]
            if len(parts) == 4 and parts[3] == "events":
                self._handle_sse_events(sc, parts[2], split, parse_qs(split.query))
                return
            run_id = parts[2] if len(parts) >= 3 else ""
            run = sc.runs.get(run_id)
            if run is None:
                self._send(404, err("NOT_FOUND", run_id))
                return
            want = (parse_qs(split.query).get("attemptId") or [None])[0]
            if want is not None and want != run.attempt_id:
                self._send(404, err("NOT_FOUND", f"{run_id} 的 attempt {want} 不在本实例"))
                return
            view: dict[str, Any] = {
                "runId": run.run_id, "attemptId": run.attempt_id,
                "status": _view_status(run.status),
                "sessionId": run.session_id,
                "startedAt": run.started_at,
                "pid": run.proc.pid if run.proc else None,
            }
            if run.usage:
                view["usage"] = dict(run.usage)
            self._send(200, view)
        elif self.path.startswith("/v1/admin/runs"):
            self._send(200, {"items": [
                {"runId": r.run_id, "attemptId": r.attempt_id, "sessionId": r.session_id,
                 "status": _view_status(r.status)}
                for r in sc.runs.values()
            ]})
        elif self.path.startswith("/v1/admin/engines"):
            self._send(200, {"items": [
                {"name": name, "parser": cfg.get("parser", "pi"), "available": True,
                 "supportsResume": bool(cfg.get("resume_args")),
                 "modelSource": _engine_model_source(cfg)}
                for name, cfg in sc.engines.items()
            ]})
        else:
            self._send(404, err("NOT_FOUND", self.path))

    def _handle_sse_events(self, sc: Sidecar, run_id: str, split: Any, qs: dict) -> None:
        if sc.delivery != "sse":
            self._send(404, err("NOT_FOUND", "仅 platform.delivery=sse 提供事件流"))
            return
        run = sc.runs.get(run_id)
        if run is None:
            self._send(404, err("NOT_FOUND", run_id))
            return
        after_raw = (qs.get("after") or [None])[0]
        if after_raw is None:
            after_raw = self.headers.get("Last-Event-ID")
        try:
            after = int(after_raw) if after_raw is not None else 0
        except Exception:
            after = 0
        try:
            wait_ms = min(60000, max(0, int((qs.get("wait") or ["30000"])[0])))
        except Exception:
            wait_ms = 30000
        deadline = time.time() + wait_ms / 1000.0
        with run.event_cond:
            while True:
                items = [
                    {"seq": e["seq"], "event": e["event"]}
                    for e in run.event_log
                    if e["seq"] > after
                ]
                if items or run.event_settled:
                    payload: dict[str, Any] = {
                        "protocolVersion": PROTOCOL_VERSION,
                        "runId": run.run_id,
                        "items": items,
                        "nextSeq": items[-1]["seq"] if items else after,
                        "settled": run.event_settled,
                    }
                    break
                remain = deadline - time.time()
                if remain <= 0:
                    payload = {
                        "protocolVersion": PROTOCOL_VERSION,
                        "runId": run.run_id,
                        "items": [],
                        "nextSeq": after,
                        "settled": False,
                    }
                    break
                run.event_cond.wait(timeout=min(remain, 0.2))
        self._send(200, payload)

    def _handle_sse_receipt(self, sc: Sidecar, run_id: str, op: str, body: dict) -> tuple[int, dict]:
        if sc.delivery != "sse":
            return 404, err("NOT_FOUND", "仅 platform.delivery=sse 支持事件流回执")
        run = sc.runs.get(run_id)
        if run is None:
            return 404, err("NOT_FOUND", run_id)
        if not isinstance(body, dict):
            return 422, err("INVALID_PAYLOAD", "请求体不是合法 JSON 对象")
        fp = json.dumps(body, sort_keys=True, ensure_ascii=False)
        expected_kind = "tool_call" if op == "tool-result" else "step_completed"
        if op == "tool-result":
            cb = body.get("callbackId")
            if not isinstance(cb, str) or not cb:
                return 422, err("INVALID_PAYLOAD", "缺少 callbackId")
            receipt: dict[str, Any] = {"protocolVersion": PROTOCOL_VERSION, "callbackId": cb}
            if "result" in body:
                receipt["result"] = body["result"]
            if "error" in body:
                receipt["error"] = body["error"]
        else:
            if isinstance(body.get("callbackId"), str) and body.get("callbackId"):
                cb = body["callbackId"]
                step_action = body.get("stepAction")
                if not isinstance(step_action, dict):
                    return 422, err("INVALID_PAYLOAD", "缺少 stepAction")
            else:
                # StepAction 直接给出：取唯一等待中的 step_completed
                with run.event_cond:
                    steps = [
                        cid for cid, e in run.pending_receipts.items() if e["kind"] == "step_completed"
                    ]
                if len(steps) != 1:
                    return 409, err("STALE_ATTEMPT", "没有唯一的待裁决 step_completed")
                cb = steps[0]
                step_action = body
            receipt = {
                "protocolVersion": PROTOCOL_VERSION,
                "callbackId": cb,
                "stepAction": step_action,
            }
        with run.event_cond:
            if cb in run.receipt_results:
                prev_fp, prev_ack = run.receipt_results[cb]
                if prev_fp == fp:
                    return 200, dict(prev_ack)
                return 409, err("IDEMPOTENCY_CONFLICT", "同一 callbackId 收到不同回执请求体")
            entry = run.pending_receipts.get(cb)
            if entry is None:
                return 404, err("NOT_FOUND", "没有等待该 callbackId 回执的调用")
            if entry["kind"] != expected_kind:
                return 422, err("INVALID_PAYLOAD", "callbackId 对应的等待类型不匹配")
            run.pending_receipts.pop(cb, None)
            ack = {"protocolVersion": PROTOCOL_VERSION, "callbackId": cb, "ack": True}
            run.receipt_results[cb] = (fp, ack)
            while len(run.receipt_results) > 512:
                run.receipt_results.pop(next(iter(run.receipt_results)))
            entry["ready"] = receipt
            entry["event"].set()
        return 200, ack

    def _handle_bridge(self, sc: Sidecar, run_id: str, op: str, body: dict) -> None:
        run = sc.runs.get(run_id)
        if run is None:
            self._send(404, err("NOT_FOUND", run_id))
            return
        auth = self.headers.get("Authorization") or ""
        if not run.mcp_token or auth != f"Bearer {run.mcp_token}":
            self._send(401, err("UNAUTHORIZED", "bridge token 无效"))
            return
        if op == "step-info":
            step = run.step or {}
            tools = [
                {
                    "name": t.get("name", ""),
                    "description": t.get("description", ""),
                    "inputSchema": t.get("inputSchema", {"type": "object"}),
                }
                for t in (step.get("tools") or [])
            ]
            tools.append({
                "name": "complete_step",
                "description": "交付本步的结构化结果并结束步骤：参数必须符合 outputSchema。",
                "inputSchema": step.get("outputSchema", {"type": "object"}),
            })
            self._send(200, {"tools": tools})
            return
        if op == "tool-call":
            tool_name = body.get("toolName") or ""
            args = body.get("args") if isinstance(body.get("args"), dict) else {}
            declared = [t.get("name") for t in ((run.step or {}).get("tools") or [])]
            if declared and tool_name not in declared:
                run.mcp_fatal = {"code": "TOOL_NOT_DECLARED", "message": f"工具未在本步声明: {tool_name}"}
                self._send(200, {"ok": False, "error": dict(run.mcp_fatal)})
                return
            banned = {"runId", "attemptId", "stepRunId", "sessionId", "callbackId", "callbackUrl", "traceId"}
            if isinstance(args, dict) and banned & set(args.keys()):
                run.mcp_fatal = {"code": "TOOL_ARGS_FORBIDDEN", "message": "工具入参携带了执行标识或回调地址"}
                self._send(200, {"ok": False, "error": dict(run.mcp_fatal)})
                return
            reply = sc._emit(run, "tool_call", {"toolName": tool_name, "args": args})
            if reply is None:
                run.mcp_fatal = {"code": "PLATFORM_UNREACHABLE", "message": "平台回调失败"}
                self._send(200, {"ok": False, "error": dict(run.mcp_fatal)})
                return
            self._send(200, {"ok": True, "reply": reply})
            return
        if op == "complete-step":
            if run.mcp_complete is not None:
                self._send(200, {"ok": False, "error": {"code": "STEP_ALREADY_COMPLETED", "message": "complete_step 已调用"}})
                return
            output = body.get("output")
            reply = sc._emit(run, "step_completed", {"status": "submitted", "output": output})
            if reply is None:
                msg = "step_completed 回调未拿到回执（投递失败或平台返回非 2xx）"
                run.mcp_complete = {"error": {"code": "PLATFORM_UNREACHABLE", "message": msg}}
                self._send(200, {"ok": False, "error": dict(run.mcp_complete["error"])})
                return
            action = reply.get("stepAction")
            action = action if isinstance(action, dict) else None
            run.mcp_complete = {"action": action}
            self._send(200, {"ok": True, "action": (action or {}).get("action")})
            return
        self._send(404, err("NOT_FOUND", op))

    def do_PUT(self) -> None:  # noqa: N802
        sc: Sidecar = self.server.sidecar  # type: ignore[attr-defined]
        body = self._read_json()  # 先读掉请求体，避免 keep-alive 连接错位
        if not self._authorized(sc):
            self._reject_unauthorized()
            return
        if self.path.startswith("/v1/admin/limits"):
            with sc.lock:
                for key in ("concurrencyTotal", "concurrencyPerEngine", "timeoutSeconds"):
                    if isinstance(body.get(key), int):
                        sc.limits[key] = body[key]
                limits = dict(sc.limits)
            self._send(200, limits)
        else:
            self._send(404, err("NOT_FOUND", self.path))

    def do_POST(self) -> None:  # noqa: N802
        sc: Sidecar = self.server.sidecar  # type: ignore[attr-defined]
        body = self._read_json()  # 先读掉请求体，避免 keep-alive 连接错位
        if not self._authorized(sc):
            self._reject_unauthorized()
            return
        parts = [p for p in self.path.split("/") if p]
        if parts[:2] == ["internal", "bridge"] and len(parts) == 4:
            self._handle_bridge(sc, parts[2], parts[3], body)
            return
        if parts[:2] == ["v1", "runs"] and len(parts) == 2:
            status, payload = sc.dispatch(body)
            headers = {"Retry-After": "1"} if status == 429 else None
            self._send(status, payload, headers=headers)
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] == "cancel":
            status, payload = sc.cancel(parts[2])
            self._send(status, payload)
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] == "heartbeat":
            status, payload = sc.heartbeat(parts[2], body)
            self._send(status, payload)
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] in ("tool-result", "step-action"):
            status, payload = self._handle_sse_receipt(sc, parts[2], parts[3], body)
            self._send(status, payload)
        elif parts[:3] == ["v1", "admin", "runs"] and len(parts) == 4 and parts[3] == "kill":
            run = sc.runs.get(parts[2])
            if run is None:
                self._send(404, {"error": {"code": "NOT_FOUND", "message": parts[2]}})
            elif run.finished:
                self._send(409, err("STALE_ATTEMPT", "执行已结束"))
            else:
                run.cancel_requested = True
                sc._kill(run)
                sc._settle(run, "cancelled", None)
                self._send(202, {"protocolVersion": PROTOCOL_VERSION, "runId": run.run_id, "attemptId": run.attempt_id, "status": "accepted"})
        elif parts[:3] == ["v1", "admin", "runs"] and len(parts) == 3:
            self._send(200, {"items": [
                {"runId": r.run_id, "attemptId": r.attempt_id, "sessionId": r.session_id,
                 "status": _view_status(r.status)}
                for r in sc.runs.values()
            ]})
        else:
            self._send(404, err("NOT_FOUND", self.path))


def _mcp_bridge_post(base: str, token: str, path: str, payload: dict) -> dict | None:
    import urllib.error
    import urllib.request

    req = urllib.request.Request(
        base + path,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=3600) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except Exception:
        return None


def _run_mcp_bridge(argv: list[str]) -> int:
    """MCP stdio server：把引擎的 MCP 工具调用桥回父 sidecar 的内部端点。"""
    ap = argparse.ArgumentParser(description="agent-sidecar MCP stdio bridge")
    ap.add_argument("--url", required=True)
    ap.add_argument("--token", required=True)
    args = ap.parse_args(argv)
    base = args.url.rstrip("/")

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue
        rid = req.get("id")
        method = req.get("method") or ""
        if method == "notifications/initialized" or (rid is None and method.startswith("notifications/")):
            continue
        error_obj = None
        params = req.get("params") or {}
        if method == "initialize":
            result: Any = {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "agent-sidecar", "version": "0.1.0"},
            }
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            resp = _mcp_bridge_post(base, args.token, "/step-info", {})
            if resp is None:
                error_obj = {"code": -32000, "message": "bridge step-info unavailable"}
                result = None
            else:
                result = {"tools": resp.get("tools") or []}
        elif method == "tools/call":
            name = params.get("name") or ""
            arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
            if name == "complete_step":
                resp = _mcp_bridge_post(base, args.token, "/complete-step", {"output": arguments})
                text = json.dumps(resp, ensure_ascii=False) if resp is not None else "complete_step bridge unavailable"
                result = {
                    "content": [{"type": "text", "text": text}],
                    "isError": resp is None or not bool(resp.get("ok")),
                }
            else:
                resp = _mcp_bridge_post(base, args.token, "/tool-call", {"toolName": name, "args": arguments})
                if resp is None:
                    result = {"content": [{"type": "text", "text": "tool_call bridge unavailable"}], "isError": True}
                elif resp.get("ok"):
                    reply = resp.get("reply") or {}
                    if "result" in reply:
                        result = {"content": [{"type": "text", "text": json.dumps(reply["result"], ensure_ascii=False)}], "isError": False}
                    elif "error" in reply:
                        result = {"content": [{"type": "text", "text": json.dumps(reply["error"], ensure_ascii=False)}], "isError": True}
                    else:
                        result = {"content": [{"type": "text", "text": "null"}], "isError": False}
                else:
                    result = {"content": [{"type": "text", "text": json.dumps(resp.get("error", resp), ensure_ascii=False)}], "isError": True}
        else:
            error_obj = {"code": -32601, "message": f"method not found: {method}"}
            result = None
        if rid is not None:
            msg = (
                {"jsonrpc": "2.0", "id": rid, "error": error_obj}
                if error_obj is not None
                else {"jsonrpc": "2.0", "id": rid, "result": result}
            )
            sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
            sys.stdout.flush()
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] in (["mcp-bridge"], ["--mcp-bridge"]):
        return _run_mcp_bridge(argv[1:])
    ap = argparse.ArgumentParser(description="最小参考 sidecar（一致性自测用）")
    ap.add_argument("--config", required=True, help="引擎与平台配置 JSON")
    ap.add_argument("--host", default="127.0.0.1", help="监听地址（容器内用 0.0.0.0）")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--work-root", default=None, help="工作目录根（与 Rust 实现 CLI 对齐）")
    args = ap.parse_args(argv)

    with open(args.config, encoding="utf-8") as fh:
        config = json.load(fh)

    server = ThreadingHTTPServer((args.host, args.port), _Handler)
    host, port = server.server_address[:2]
    sc = Sidecar(config, work_root=args.work_root, bridge_base=f"http://127.0.0.1:{port}")
    server.sidecar = sc  # type: ignore[attr-defined]
    print(f"sidecar listening on http://{host}:{port}", flush=True)

    def _on_signal(signum, _frame):
        leaked = sc.kill_all()
        if leaked:
            print(f"some engine processes did not exit in time: {leaked}", flush=True)
        os._exit(0)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _on_signal)
        except (ValueError, OSError):
            pass

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        sc.kill_all()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))





