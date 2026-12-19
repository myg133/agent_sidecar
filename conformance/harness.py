#!/usr/bin/env python3
"""L1 契约一致性测试骨架。

**它同时扮演两个角色**，这是协议「工具在平台侧执行」的直接后果：

1. **平台侧客户端**（`ContractClient`）—— 调用被测 sidecar 的控制面：受理、取消、能力发现。
2. **平台侧服务端**（`PlatformStub`）—— 接收被测 sidecar 的回调：``tool_call`` / ``step_completed`` /
   ``heartbeat`` / ``settled``，并按契约回执。

因此套件是**黑盒**的：只通过 HTTP 与被测 sidecar 交互，不碰它的内部 API。
任何语言的 sidecar 实现（Rust / Go / Python）都能跑同一套用例——
这正是「可平替」的验收标准（架构方案 §8.3）。

用法::

    from harness import PlatformStub, ContractClient, wait_for, assert_event
"""

from __future__ import annotations

import copy
import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

import httpx
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC_DIR = os.path.join(os.path.dirname(HERE), "contracts", "spec")


# ── 契约加载与校验 ───────────────────────────────────────────────────────


def load_spec() -> dict[str, dict]:
    out: dict[str, dict] = {}
    for name in os.listdir(SPEC_DIR):
        if name.endswith(".schema.json"):
            with open(os.path.join(SPEC_DIR, name), encoding="utf-8") as fh:
                out[name] = json.load(fh)
    return out


class ContractValidator:
    """按契约 schema 校验消息。

    **跨文件 $ref 用 referencing 的 registry 按 `$id` 解析**，不做手工内联——
    手工内联需要用全局 `seen` 集合做循环保护，那会把同一个 `$ref` 的第二、三次出现
    塌成空 schema（= 接受一切），悄悄削弱校验强度。registry 走的是标准解析路径，
    每一次引用都真正落到目标 schema 上。
    """

    def __init__(self) -> None:
        self.docs = load_spec()
        registry = Registry()
        for name, doc in self.docs.items():
            resource = Resource.from_contents(doc, default_specification=DRAFT202012)
            # 按 $id 注册；契约里各文件的 $id 让相对引用能解析到彼此
            uri = doc.get("$id")
            if uri:
                registry = registry.with_resource(uri=uri, resource=resource)
            # 同时按裸文件名注册，兼容不带 $id 的外部引用
            registry = registry.with_resource(uri=name, resource=resource)
        self._registry = registry
        # format 是「注解」还是「断言」取决于工具链与额外依赖（如 rfc3339-validator）。
        # 这里挂上 FormatChecker 能查的额外查，查不了的由契约里的 pattern 兜底。
        self._format_checker = FormatChecker()
        self._validators: dict[str, Any] = {
            name: Draft202012Validator(doc, registry=registry, format_checker=self._format_checker)
            for name, doc in self.docs.items()
        }

    def validate(self, message: Any, schema_name: str = "events.schema.json") -> None:
        """校验一条消息。

        `schema_name` 可以是 ``"events.schema.json"``（整个文档）或
        ``"events.schema.json#/$defs/HeartbeatReceipt"``（指定子 schema）。

        子 schema **不能**直接抽出来单独校验——它内部的 ``$ref: "#/$defs/X"``
        会失去基准 URI（``/$defs/X does not exist within <子 schema>``）。
        正确做法是构造一条指向原文档的引用 ``{"$ref": "<$id>#/<pointer>"}``，
        让解析器在原文档的资源上下文里定位。
        """
        file_name, _, pointer = schema_name.partition("#")
        if pointer:
            uri = self.docs[file_name].get("$id") or file_name
            target: Any = {"$ref": f"{uri}#{pointer}"}
        else:
            target = self.docs[file_name]
        validator = Draft202012Validator(
            target, registry=self._registry, format_checker=self._format_checker
        )
        errors = sorted(validator.iter_errors(message), key=lambda e: list(e.path))
        if errors:
            detail = "\n".join(
                f"    · {'/'.join(str(p) for p in e.path) or '<root>'}: {e.message}" for e in errors[:8]
            )
            raise AssertionError(
                f"消息不符合 {schema_name}:\n{detail}\n  消息：{json.dumps(message, ensure_ascii=False)[:600]}"
            )


_VALIDATOR: ContractValidator | None = None


def validator() -> ContractValidator:
    global _VALIDATOR
    if _VALIDATOR is None:
        _VALIDATOR = ContractValidator()
    return _VALIDATOR


def assert_event(message: Any, schema_name: str = "events.schema.json") -> None:
    """断言一条 sidecar → 平台 的消息符合契约。"""
    validator().validate(message, schema_name)


# ── 平台侧服务端（接收 sidecar 回调） ─────────────────────────────────────


class _Canned:
    """注入一个指定 HTTP 状态的响应（用于验证 4xx 不得被当作投递成功）。"""

    def __init__(self, status: int, body: dict) -> None:
        self.status = status
        self.body = body


class _CallbackHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):  # 静音
        pass

    def _read_json(self) -> Any:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {"__unparseable__": raw.decode("utf-8", "replace")}

    def _send(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802
        stub: PlatformStub = self.server.stub  # type: ignore[attr-defined]
        if self.path.startswith("/internal/callbacks"):
            msg = self._read_json()
            if stub.require_bearer is not None:
                auth = self.headers.get("Authorization") or ""
                if auth != f"Bearer {stub.require_bearer}":
                    stub.auth_failures += 1
                    self._send(401, {"error": {"code": "UNAUTHORIZED", "message": "缺少或无效的 Bearer token"}})
                    return
            receipt = stub.handle_callback(msg)
            if isinstance(receipt, _Canned):
                self._send(receipt.status, receipt.body)
            elif receipt is None:
                self._send(500, {"error": {"code": "INJECTED_FAILURE", "message": "注入的失败"}})
            else:
                self._send(200, receipt)
        elif self.path.startswith("/internal/fail"):
            self._send(400, {"error": {"code": "BAD_REQUEST", "message": "forced failure"}})
        else:
            self._send(404, {"error": {"code": "NOT_FOUND", "message": self.path}})

    def do_GET(self) -> None:  # noqa: N802
        stub: PlatformStub = self.server.stub  # type: ignore[attr-defined]
        if self.path.startswith("/internal/messages"):
            self._send(200, {"items": stub.messages})
        elif self.path.startswith("/healthz"):
            self._send(200, {"ok": True})
        else:
            self._send(404, {"error": {"code": "NOT_FOUND", "message": self.path}})


class PlatformStub:
    """扮演平台：接收 sidecar 回调并按契约回执。"""

    def __init__(
        self,
        tool_result: Any = None,
        step_action: str = "finish",
        heartbeat_command: str = "continue",
        lease_seconds: int = 20,
        fail_first_n: int = 0,
        fail_kind: str | None = None,
        client_error_status: int = 422,
        client_error_kind: str | None = None,
        client_error_remaining: int = 0,
        require_bearer: str | None = None,
        omit_step_action: bool = False,
        tool_error: Any = None,
    ) -> None:
        self.messages: list[dict] = []
        self.receipts: dict[str, dict] = {}
        self.issued: list[dict] = []  # 平台已发出的回执（tool_result / StepAction / 心跳）
        self.tool_result = tool_result if tool_result is not None else {"ok": True}
        self.step_action = step_action
        # 逐步裁决队列（多步推进用）：按顺序回给连续的 step_completed；出队后回落到 step_action
        self.step_actions: list[dict] = []
        self.heartbeat_command = heartbeat_command
        self.lease_seconds = lease_seconds
        self.fail_first_n = fail_first_n  # 前 N 次回调返回 500，用于验「重送同 callbackId」
        self.fail_kind = fail_kind        # 限定只对某一类消息注入失败（None = 全部）
        # 注入 N 次指定 4xx（默认 422）：验证 sidecar 不把 4xx 当成投递成功、也不无限重试
        self.client_error_status = client_error_status
        self.client_error_kind = client_error_kind
        self.client_error_remaining = client_error_remaining
        # 若设置，回调必须带 Authorization: Bearer <require_bearer>，否则回 401
        self.require_bearer = require_bearer
        self.auth_failures = 0
        # 2xx 回执但不带 stepAction（验证旧平台兼容的 Finish 语义）
        self.omit_step_action = omit_step_action
        # 若设置，tool_call 回执返回 error 而不是 result（平台策略拒绝场景）
        self.tool_error = tool_error
        self._lock = threading.Lock()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _CallbackHandler)
        self._server.stub = self  # type: ignore[attr-defined]
        # poll_interval 默认 0.5s：每个用例 teardown 的 shutdown() 都会白等最多 0.5s。
        # 调小到 0.02s，76 条用例整体快一个数量级（纯测试桩开销，不影响协议语义）。
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )

    # ── 生命周期 ──
    def start(self) -> "PlatformStub":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def callback_url(self) -> str:
        return self.url + "/internal/callbacks"

    # ── 回调处理 ──
    def handle_callback(self, msg: dict) -> dict:
        kind = msg.get("kind")
        callback_id = msg.get("callbackId") or f"cb_{uuid.uuid4().hex[:8]}"
        with self._lock:
            self.messages.append(msg)  # 记录每一次尝试（含失败重送）
            if self.fail_first_n > 0 and (self.fail_kind is None or kind == self.fail_kind):
                self.fail_first_n -= 1
                return None  # 注入失败：不给回执，逼对端重送
            if self.client_error_remaining > 0 and (
                self.client_error_kind is None or kind == self.client_error_kind
            ):
                self.client_error_remaining -= 1
                return _Canned(
                    self.client_error_status,
                    {"error": {"code": "INJECTED_CLIENT_ERROR", "message": "注入的 4xx"}},
                )
            # 幂等：同一 callbackId 重放原回执
            if callback_id in self.receipts:
                return self.receipts[callback_id]
            receipt = self._make_receipt(kind, callback_id, msg)
            self.receipts[callback_id] = receipt
            self.issued.append(receipt)
            return receipt

    def _make_receipt(self, kind: str, callback_id: str, msg: dict) -> dict:
        base = {"protocolVersion": 2, "callbackId": callback_id}
        if kind == "tool_call":
            if self.tool_error is not None:
                return {**base, "error": self.tool_error}
            return {**base, "result": self.tool_result}
        if kind == "step_completed":
            if self.omit_step_action:
                return {**base, "ack": True}
            # 逐步裁决队列（多步推进）：先出队，队列空了才回落到单一 action。
            # **调用方持有 self._lock**——这里不能再加锁（threading.Lock 不可重入）。
            action = (
                self.step_actions.pop(0)
                if self.step_actions
                else {"action": self.step_action, "result": {}}
            )
            return {**base, "stepAction": action}
        if kind == "heartbeat":
            until = time.time() + self.lease_seconds
            return {**base, "command": self.heartbeat_command, "leaseUntil": _iso(until)}
        return {**base, "ack": True}

    # ── 裁决编排（多步推进）──
    def queue_step_actions(self, *actions: dict) -> None:
        """排队逐步裁决：按顺序回给连续的 ``step_completed``。

        每个 action 是契约里的 ``StepAction``（``{"action": ..., "step": ...}``）。
        """
        with self._lock:
            self.step_actions.extend(actions)

    # ── 查询 ──
    def of_kind(self, kind: str, run_id: str | None = None) -> list[dict]:
        with self._lock:
            return [
                m
                for m in self.messages
                if m.get("kind") == kind and (run_id is None or m.get("runId") == run_id)
            ]

    def wait_for(self, predicate: Callable[[list[dict]], bool], timeout: float = 15.0, interval: float = 0.02) -> list[dict]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                snapshot = list(self.messages)
            if predicate(snapshot):
                return snapshot
            time.sleep(interval)
        with self._lock:
            snapshot = list(self.messages)
        raise AssertionError(f"等待超时（{timeout}s）。已收到 {len(snapshot)} 条消息："
                             f"{[m.get('kind') for m in snapshot]}")


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


# ── 平台侧客户端（调用 sidecar 控制面） ───────────────────────────────────


class ContractClient:
    """平台侧调用 sidecar 的 HTTP 客户端。"""

    def __init__(self, base_url: str, timeout: float = 15.0, token: str | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        headers = {"Authorization": f"Bearer {token}"} if token else None
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout, headers=headers)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "ContractClient":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def dispatch_run(self, body: dict) -> httpx.Response:
        return self._client.post("/v1/runs", json=body)

    def cancel(self, run_id: str) -> httpx.Response:
        return self._client.post(f"/v1/runs/{run_id}/cancel")

    def heartbeat(self, run_id: str, body: dict | None = None) -> httpx.Response:
        return self._client.post(f"/v1/runs/{run_id}/heartbeat", json=body or {})

    def capabilities(self) -> httpx.Response:
        return self._client.get("/v1/capabilities")

    def get_run(self, run_id: str, attempt_id: str | None = None) -> httpx.Response:
        params = {"attemptId": attempt_id} if attempt_id else None
        return self._client.get(f"/v1/runs/{run_id}", params=params)

    def metrics(self) -> httpx.Response:
        return self._client.get("/metrics")

    def events(
        self,
        run_id: str,
        after: int | None = 0,
        wait_ms: int = 0,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        params: dict[str, Any] = {}
        if after is not None:
            params["after"] = after
        if wait_ms:
            params["wait"] = wait_ms
        return self._client.get(f"/v1/runs/{run_id}/events", params=params, headers=headers)

    def tool_result(self, run_id: str, body: dict) -> httpx.Response:
        return self._client.post(f"/v1/runs/{run_id}/tool-result", json=body)

    def step_action(self, run_id: str, body: dict) -> httpx.Response:
        return self._client.post(f"/v1/runs/{run_id}/step-action", json=body)

    def set_limits(self, **limits: int) -> httpx.Response:
        return self._client.put("/v1/admin/limits", json=limits)

    # ── 高层封装 ──
    def dispatch(
        self,
        run_id: str,
        attempt_id: str,
        session_id: str,
        engine: str = "fake",
        protocol_version: int = 2,
        step: dict | None = None,
        runtime: dict | None = None,
        trace_id: str | None = None,
    ) -> httpx.Response:
        body = {
            "protocolVersion": protocol_version,
            "runId": run_id,
            "attemptId": attempt_id,
            "sessionId": session_id,
            "traceId": trace_id or run_id,
            "runtime": runtime
            or {
                "engine": engine,
                "budgetSeconds": 30,
                "heartbeatIntervalSeconds": 5,
                "deadlineAt": _iso(time.time() + 30),
            },
            "step": step
            or {
                "stageId": "demo",
                "stepId": "hello",
                "stepRunId": f"sr_{run_id}",
                "instruction": "打个招呼",
                "tools": [],
                "outputSchema": {"type": "object", "properties": {"summary": {"type": "string"}}},
            },
        }
        return self.dispatch_run(body)


# ── 等待与断言小工具 ─────────────────────────────────────────────────────


def wait_for(predicate: Callable[[], bool], timeout: float = 15.0, interval: float = 0.02, what: str = "条件") -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"等待超时（{timeout}s）：{what}")

