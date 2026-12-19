"""无回调交付模式（`platform.delivery: "sse"`）：

不提供 callback_url：sidecar 不再向平台 POST 回调，事件按 seq 存入 run 事件流，
平台经 `GET /v1/runs/{runId}/events?after=<seq>`（支持 `Last-Event-ID`）拉取；
`tool_call` / `step_completed` 的裁决经 `POST /v1/runs/{runId}/tool-result` /
`POST /v1/runs/{runId}/step-action` 按 `callbackId` 幂等回执；心跳 stop 经
`POST /v1/runs/{runId}/heartbeat`（body `{"command":"stop"}`）下发。
"""

from __future__ import annotations

import time
import uuid

from harness import assert_event, _iso


def _collect(client, run_id, after=0, timeout=15, pred=None):
    """轮询事件流直到 pred(items, data) 为真（缺省 pred：看到 settled），返回 (items, 新 seq, 最后 data)。"""
    deadline = time.time() + timeout
    seq = after
    items_all: list[dict] = []
    last_data: dict = {}
    while time.time() < deadline:
        resp = client.events(run_id, after=seq, wait_ms=0)
        assert resp.status_code == 200, resp.text
        data = resp.json()
        last_data = data
        for it in data.get("items") or []:
            items_all.append(it)
            seq = max(seq, int(it["seq"]))
        if pred is not None:
            if pred(items_all, data):
                return items_all, seq, data
        elif data.get("settled"):
            return items_all, seq, data
        time.sleep(0.02)
    raise AssertionError(f"等待事件流超时（{timeout}s）：已收 {len(items_all)} 条，最后 data={last_data}")


def test_sse_mode_streams_events_and_step_action_idempotent(sidecar, platform):
    client = sidecar.start(mode="normal", fmt="pi", delivery="sse", callback_url="")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        items, seq, _ = _collect(
            client,
            run_id,
            pred=lambda its, _d: any(i["event"].get("kind") == "step_completed" for i in its),
        )
        for it in items:
            assert_event(it["event"])
        done = [i for i in items if i["event"].get("kind") == "step_completed"][0]["event"]
        assert done["status"] == "submitted"
        cb = done["callbackId"]
        assert platform.messages == [], "sse 模式不应向平台发起任何回调"

        # CallbackReceipt 形态的 step-action 回执；同体重放幂等、异体 409
        body = {"protocolVersion": 2, "callbackId": cb, "stepAction": {"action": "finish"}}
        r1 = client.step_action(run_id, body)
        assert r1.status_code == 200, r1.text
        ack = r1.json()
        assert ack["ack"] is True and ack["callbackId"] == cb
        r2 = client.step_action(run_id, body)
        assert r2.status_code == 200 and r2.json() == ack, "同 callbackId 同体应重放原回执"
        r3 = client.step_action(
            run_id, {"protocolVersion": 2, "callbackId": cb, "stepAction": {"action": "fail"}}
        )
        assert r3.status_code == 409, r3.text
        assert r3.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"

        items2, seq2, data2 = _collect(client, run_id, after=seq, pred=None)
        for it in items2:
            assert_event(it["event"])
        settled = [i for i in items2 if i["event"].get("kind") == "settled"]
        assert settled and settled[0]["event"]["runtimeStatus"] == "completed"
        assert data2.get("settled") is True
        assert platform.messages == []

        # 断线续传：after 游标 + Last-Event-ID 都不重复返回旧事件
        after_resp = client.events(run_id, after=seq2, wait_ms=0)
        assert after_resp.status_code == 200
        assert after_resp.json().get("items") == []
        lid = client.events(run_id, after=None, wait_ms=0, headers={"Last-Event-ID": str(seq2)})
        assert lid.status_code == 200 and lid.json().get("items") == []
    finally:
        client.close()


def test_sse_mode_tool_call_receipt_and_direct_step_action(sidecar, platform):
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"], delivery="sse", callback_url="")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        items, seq, _ = _collect(
            client,
            run_id,
            pred=lambda its, _d: any(i["event"].get("kind") == "tool_call" for i in its),
        )
        call = [i for i in items if i["event"].get("kind") == "tool_call"][0]["event"]
        assert call["toolName"] == "read_customer"
        cb = call["callbackId"]

        rs_body = {
            "protocolVersion": 2,
            "kind": "tool_result",
            "runId": run_id,
            "attemptId": f"att_{run_id}",
            "callbackId": cb,
            "result": {"ok": True, "customer": "c1"},
        }
        r1 = client.tool_result(run_id, rs_body)
        assert r1.status_code == 200, r1.text
        assert r1.json()["ack"] is True
        r2 = client.tool_result(run_id, rs_body)
        assert r2.status_code == 200 and r2.json() == r1.json()
        conflict = client.tool_result(
            run_id, {**rs_body, "result": {"ok": False}}
        )
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"

        items2, seq2, _ = _collect(
            client,
            run_id,
            after=seq,
            pred=lambda its, _d: any(i["event"].get("kind") == "step_completed" for i in its),
        )
        done = [i for i in items2 if i["event"].get("kind") == "step_completed"][0]["event"]
        assert done["status"] == "submitted"

        # StepAction 直接形态（无 callbackId）：解析唯一等待中的 step_completed
        r3 = client.step_action(run_id, {"action": "finish", "result": {}})
        assert r3.status_code == 200, r3.text
        assert r3.json()["ack"] is True and r3.json()["callbackId"] == done["callbackId"]

        items3, _, data3 = _collect(client, run_id, after=seq2, pred=None)
        settled = [i for i in items3 if i["event"].get("kind") == "settled"]
        assert settled and settled[0]["event"]["runtimeStatus"] == "completed"
        assert data3.get("settled") is True
        assert platform.messages == []
    finally:
        client.close()


def test_sse_mode_heartbeat_stop_cancels_run(sidecar, platform):
    client = sidecar.start(mode="hang", fmt="pi", delivery="sse", callback_url="")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 1,
            "deadlineAt": _iso(time.time() + 30),
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        # 等到引擎开始产生事件（确认 run 已进入执行）
        _collect(client, run_id, pred=lambda its, _d: len(its) > 0)

        hb = client.heartbeat(run_id, {"command": "stop"})
        assert hb.status_code == 200, hb.text
        assert hb.json().get("command") == "stop"

        items, _, data = _collect(client, run_id, timeout=15, pred=None)
        settled = [i for i in items if i["event"].get("kind") == "settled"]
        assert settled, f"stop 后应产生 settled 事件: {items}"
        assert settled[0]["event"]["runtimeStatus"] == "cancelled"
        assert data.get("settled") is True
        assert platform.messages == [], "sse 模式不应向平台发起任何回调"
    finally:
        client.close()
