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
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

PROTOCOL_VERSION = 1


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def err(code: str, message: str, details: Any = None) -> dict:
    e: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        e["details"] = details
    return {"error": e}


# ── 引擎解析器：把外部 agent 的 JSONL 翻译成契约事件 ──────────────────────


class ParseError(Exception):
    pass


class PiParser:
    """``pi --print --mode json``：会话 id 在首条 session.id；token 级增量。"""

    name = "pi"

    def __init__(self) -> None:
        self.agent_session_id: str | None = None
        self.output_text: str | None = None
        self.tool_calls: list[dict] = []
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
            content = msg.get("content") or []
            text = "".join(c.get("text", "") for c in content if isinstance(c, dict))
            if text:
                self.output_text = text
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
            self.finished = True
        return out


PARSERS = {"pi": PiParser, "codex": CodexParser}


# ── 运行单元 ─────────────────────────────────────────────────────────────


class Run:
    def __init__(self, run_id: str, attempt_id: str, session_id: str, step: dict, runtime: dict) -> None:
        self.run_id = run_id
        self.attempt_id = attempt_id
        self.session_id = session_id
        self.step = step
        self.runtime = runtime
        self.status = "dispatching"
        self.proc: subprocess.Popen | None = None
        self.cancel_requested = False
        self.finished = False
        self.binding_sent = False
        self.timed_out = False
        self.lock = threading.Lock()
        self.pending: dict[str, threading.Event] = {}
        self.replies: dict[str, dict] = {}
        self.last_activity = time.time()

    def await_reply(self, callback_id: str, timeout: float) -> dict | None:
        ev = threading.Event()
        with self.lock:
            self.pending[callback_id] = ev
            if callback_id in self.replies:
                ev.set()
        ok = ev.wait(timeout)
        with self.lock:
            self.pending.pop(callback_id, None)
            return self.replies.get(callback_id) if ok else None

    def deliver(self, callback_id: str, reply: dict) -> None:
        with self.lock:
            self.replies[callback_id] = reply
            ev = self.pending.get(callback_id)
        if ev:
            ev.set()


# ── sidecar 主体 ─────────────────────────────────────────────────────────


class Sidecar:
    def __init__(self, config: dict) -> None:
        self.config = config
        self.platform_url = config.get("platform", {}).get("callback_url", "")
        self.engines = config.get("engines", {})
        self.runs: dict[str, Run] = {}
        self.accepted: dict[str, dict] = {}  # attemptId -> 受理回执（幂等）
        self.attempt_bodies: dict[str, str] = {}  # attemptId -> 请求体指纹
        self.lock = threading.Lock()

    # ── HTTP 出站（回调平台）──
    def _post(self, url: str, payload: dict, attempts: int = 3) -> dict | None:
        """回调平台。失败时**用同一条消息**（同一 callbackId）有界重试。

        重送必须沿用原 callbackId 与原请求体——这是回调幂等的前提。
        """
        import urllib.error
        import urllib.request

        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        for i in range(attempts):
            req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    body = resp.read().decode("utf-8")
                    return json.loads(body) if body else {}
            except urllib.error.HTTPError as exc:
                if exc.code < 500:
                    return None  # 4xx 是协议错误，重试没有意义
                last = exc
            except Exception:
                last = None
            if i < attempts - 1:
                time.sleep(0.05 * (i + 1))
        return None

    def _emit(self, run: Run, kind: str, payload: dict) -> dict | None:
        msg = {
            "protocolVersion": PROTOCOL_VERSION,
            "kind": kind,
            "runId": run.run_id,
            "attemptId": run.attempt_id,
            "stepRunId": run.step.get("stepRunId"),
            "sessionId": run.session_id,
            "traceId": run.run_id,
            "callbackId": f"cb_{uuid.uuid4().hex[:12]}",
            **payload,
        }
        return self._post(self.platform_url, msg)

    # ── 受理 ──
    def dispatch(self, body: dict) -> tuple[int, dict]:
        if body.get("protocolVersion") != PROTOCOL_VERSION:
            return 422, err("UNSUPPORTED_VERSION", f"仅支持 protocolVersion={PROTOCOL_VERSION}")
        attempt_id = body.get("attemptId")
        if not attempt_id or not body.get("runId") or not body.get("sessionId"):
            return 422, err("INVALID_PAYLOAD", "缺少 runId / attemptId / sessionId")
        if not body.get("step"):
            return 422, err("INVALID_PAYLOAD", "缺少 step")
        runtime = body.get("runtime") or {}
        engine_name = runtime.get("engine")
        if engine_name not in self.engines:
            return 422, err("INVALID_PAYLOAD", f"未知 engine: {engine_name}")

        fingerprint = json.dumps(body, sort_keys=True, ensure_ascii=False)
        with self.lock:
            if attempt_id in self.accepted:
                if self.attempt_bodies.get(attempt_id) != fingerprint:
                    return 409, err("IDEMPOTENCY_CONFLICT", "attemptId 已被不同请求体占用")
                return 202, self.accepted[attempt_id]
            receipt = {
                "protocolVersion": PROTOCOL_VERSION,
                "runId": body["runId"],
                "attemptId": attempt_id,
                "status": "accepted",
            }
            self.accepted[attempt_id] = receipt
            self.attempt_bodies[attempt_id] = fingerprint
            run = Run(body["runId"], attempt_id, body["sessionId"], body["step"], runtime)
            self.runs[body["runId"]] = run

        threading.Thread(target=self._drive, args=(run, engine_name), daemon=True).start()
        return 202, receipt

    # ── 引擎驱动 ──
    def _drive(self, run: Run, engine_name: str) -> None:
        cfg = self.engines[engine_name]
        parser = PARSERS[cfg.get("parser", "pi")]()
        cmd = list(cfg["command"])
        try:
            run.proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
        except Exception as exc:
            self._settle(run, "failed", err("ENGINE_SPAWN_FAILED", str(exc)))
            return

        run.status = "running"
        deadline = self._deadline(run)
        budget = float(run.runtime.get("budgetSeconds") or 30)
        started = time.time()
        tool_queue: list[dict] = []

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

        try:
            assert run.proc.stdout is not None
            for line in run.proc.stdout:
                line = line.strip()
                if not line:
                    continue
                if run.cancel_requested:
                    break
                if run.timed_out:
                    self._settle(run, "failed", err("TIMEOUT", "执行超出预算或截止时间"))
                    return
                try:
                    events = parser.feed(line)
                except ParseError as exc:
                    self._kill(run)
                    self._settle(run, "failed", err("AGENT_OUTPUT_INVALID", str(exc)))
                    return
                # 会话绑定：首次拿到 engine 会话 id 时告知平台，由平台持久化 binding
                if parser.agent_session_id and not run.binding_sent:
                    run.binding_sent = True
                    self._emit(run, "turn", {"engine": engine_name, "agentSessionId": parser.agent_session_id})
                for ev in events:
                    if ev["type"] == "text":
                        self._emit(run, "turn", {"text": ev["text"]})
                for tc in parser.tool_calls:
                    tool_queue.append(tc)
                    parser.tool_calls = []
                    # 工具边界：只能调用本步声明过的工具
                    declared = {t.get("name") for t in (run.step.get("tools") or [])}
                    if declared and tc["toolName"] not in declared:
                        self._settle(run, "failed", err("TOOL_NOT_DECLARED", f"工具未在本步声明: {tc['toolName']}"))
                        return
                    # 工具入参不得携带执行标识或回调地址（§3.13 铁律）
                    banned = {"runId", "attemptId", "stepRunId", "sessionId", "callbackId", "callbackUrl", "traceId"}
                    if banned & set((tc["args"] or {}).keys()):
                        self._settle(run, "failed", err("TOOL_ARGS_FORBIDDEN", "工具入参携带了执行标识或回调地址"))
                        return
                    # tool_result 是**平台 → sidecar** 的回执，走 HTTP 响应体，不再反向发事件
                    reply = self._emit(run, "tool_call", {"toolName": tc["toolName"], "args": tc["args"]})
                    if reply is None:
                        self._kill(run)
                        self._settle(run, "failed", err("PLATFORM_UNREACHABLE", "平台回调失败"))
                        return
            rc = run.proc.wait(timeout=10) if run.proc else 0
            if run.cancel_requested:
                self._settle(run, "cancelled", None)
                return
            if run.timed_out:
                self._settle(run, "failed", err("TIMEOUT", "执行超出预算或截止时间"))
                return
            if rc != 0:
                self._settle(run, "failed", err("AGENT_EXIT_NONZERO", f"引擎退出码 {rc}"))
                return
            if not parser.finished:
                self._settle(run, "failed", err("AGENT_OUTPUT_INVALID", "引擎未给出结束标志"))
                return
            # 引擎正常结束 → 产出 step_completed，由平台裁决 next/retry/finish/fail/suspend
            self._complete_step(run, parser)
        except subprocess.TimeoutExpired:
            self._kill(run)
            self._settle(run, "failed", err("TIMEOUT", "引擎未在预期时间内结束"))
        except Exception as exc:  # pragma: no cover - 兜底
            self._kill(run)
            self._settle(run, "failed", err("INTERNAL", str(exc)))

    def _deadline(self, run: Run) -> float:
        raw = run.runtime.get("deadlineAt")
        if not raw:
            return time.time() + 3600
        try:
            # deadlineAt 是 UTC 字符串；time.mktime 会当本地时间解释（东八区下直接早 8 小时 → 立即超时）
            return calendar.timegm(time.strptime(raw.replace("Z", ""), "%Y-%m-%dT%H:%M:%S"))
        except Exception:
            return time.time() + 3600

    def _complete_step(self, run: Run, parser: Any) -> None:
        """交付一步的结构化结果，交由平台裁决——这是系统流程与 agent 流程的唯一交接点。"""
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
        reply = self._emit(run, "step_completed", payload)
        action = (reply or {}).get("stepAction") or {}
        act = action.get("action", "finish")
        if act == "fail":
            self._settle(run, "failed", err("STEP_FAILED", "平台裁决该步骤失败"))
        elif act == "retry":
            self._settle(run, "failed", err("STEP_RETRY_REQUESTED", "平台要求重试（参考实现未实现多步重试）"))
        elif act == "suspend":
            # 平台已登记等待条件：sidecar 清理并释放会话锁，run 保持可恢复
            self._settle(run, "suspended", None)
        elif act == "next":
            # 平台要继续下一步；参考实现只做单步——**不得静默当成完成**
            self._settle(run, "failed", err("STEP_NEXT_UNSUPPORTED", "参考实现未实现多步推进"))
        else:
            self._settle(run, "completed", None)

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
        with run.lock:
            if run.finished:
                return
            run.finished = True
        run.status = status
        payload: dict[str, Any] = {"runtimeStatus": status}
        if error:
            # err() 返回 {"error": {...}}，取内层以符合契约的 Error 结构
            payload["error"] = error.get("error", error) if isinstance(error, dict) else error
        self._emit(run, "settled", payload)

    # ── 平台 → sidecar ──
    def deliver_reply(self, run_id: str, body: dict) -> None:
        run = self.runs.get(run_id)
        if run is None:
            return
        cb = body.get("callbackId")
        if cb:
            run.deliver(cb, body)

    def cancel(self, run_id: str) -> tuple[int, dict]:
        run = self.runs.get(run_id)
        if run is None:
            return 404, err("NOT_FOUND", run_id)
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
        return 200, {
            "protocolVersion": PROTOCOL_VERSION,
            "command": "continue",
            "leaseUntil": (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + lease))),
        }

    def kill_all(self) -> int:
        """退出时杀光所有 run —— P0 不变式：收到 SIGTERM 后若只关 HTTP/gRPC 不碰 run，
        由它拉起的引擎进程会变成孤儿继续运行（白烧 token，工作目录也不释放）。"""
        leaked = 0
        for run in list(self.runs.values()):
            proc = run.proc
            if proc is not None and proc.poll() is None:
                leaked += 1
            self._kill(run)
        return leaked

    def capabilities(self) -> dict:
        return {
            "protocolVersions": [PROTOCOL_VERSION],
            "engines": [
                {"name": name, "parser": cfg.get("parser", "pi"), "available": True}
                for name, cfg in self.engines.items()
            ],
            "schemaKeywords": [
                "type", "properties", "required", "additionalProperties", "items",
                "minItems", "maxItems", "description", "minimum", "maximum",
                "minLength", "maxLength", "enum",
            ],
            "limits": {"concurrencyTotal": 8, "concurrencyPerEngine": 4, "timeoutSeconds": 600},
        }


# ── HTTP 门面 ─────────────────────────────────────────────────────────────


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def _send(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:  # noqa: N802
        sc: Sidecar = self.server.sidecar  # type: ignore[attr-defined]
        if self.path.startswith("/v1/capabilities"):
            self._send(200, sc.capabilities())
        elif self.path.startswith("/v1/runs/"):
            run_id = self.path.rsplit("/", 1)[-1]
            run = sc.runs.get(run_id)
            if run is None:
                self._send(404, err("NOT_FOUND", run_id))
            else:
                self._send(200, {
                    "runId": run.run_id, "attemptId": run.attempt_id, "status": run.status,
                    "sessionId": run.session_id,
                    "pid": run.proc.pid if run.proc else None,
                })
        elif self.path.startswith("/healthz"):
            self._send(200, {"ok": True})
        else:
            self._send(404, err("NOT_FOUND", self.path))

    def do_POST(self) -> None:  # noqa: N802
        sc: Sidecar = self.server.sidecar  # type: ignore[attr-defined]
        parts = [p for p in self.path.split("/") if p]
        body = self._read_json()
        if parts[:2] == ["v1", "runs"] and len(parts) == 2:
            status, payload = sc.dispatch(body)
            self._send(status, payload)
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] == "callbacks":
            sc.deliver_reply(parts[2], body)
            self._send(200, {"protocolVersion": PROTOCOL_VERSION, "callbackId": body.get("callbackId"), "ack": True})
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] == "cancel":
            status, payload = sc.cancel(parts[2])
            self._send(status, payload)
        elif parts[:2] == ["v1", "runs"] and len(parts) == 4 and parts[3] == "heartbeat":
            status, payload = sc.heartbeat(parts[2], body)
            self._send(status, payload)
        elif parts[:3] == ["v1", "admin", "runs"] and len(parts) == 4 and parts[3] == "kill":
            run = sc.runs.get(parts[2])
            if run is None:
                self._send(404, {"error": {"code": "NOT_FOUND", "message": parts[2]}})
            else:
                run.cancel_requested = True
                sc._kill(run)
                sc._settle(run, "cancelled", None)
                self._send(202, {"protocolVersion": 1, "runId": run.run_id, "attemptId": run.attempt_id, "status": "accepted"})
        elif parts[:3] == ["v1", "admin", "runs"] and len(parts) == 3:
            self._send(200, {"items": [
                {"runId": r.run_id, "attemptId": r.attempt_id, "sessionId": r.session_id, "status": r.status}
                for r in sc.runs.values()
            ]})
        else:
            self._send(404, err("NOT_FOUND", self.path))


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="最小参考 sidecar（一致性自测用）")
    ap.add_argument("--config", required=True, help="引擎与平台配置 JSON")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--work-root", default=None, help="工作目录根（与 Rust 实现 CLI 对齐）")
    args = ap.parse_args(argv)

    with open(args.config, encoding="utf-8") as fh:
        config = json.load(fh)

    sc = Sidecar(config)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), _Handler)
    server.sidecar = sc  # type: ignore[attr-defined]
    host, port = server.server_address[:2]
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





