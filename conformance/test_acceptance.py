"""L1 控制面：受理、幂等、版本协商、取消、能力发现。"""

from __future__ import annotations

import uuid

from conftest import run_view
from harness import assert_event, wait_for


def test_dispatch_accepted(client):
    """受理返回 202 与 AcceptReceipt。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}")
    assert resp.status_code == 202, resp.text
    receipt = resp.json()
    assert receipt["protocolVersion"] == 2
    assert receipt["runId"] == run_id
    assert receipt["attemptId"] == f"att_{run_id}"
    assert receipt["status"] == "accepted"


def test_idempotent_same_body(client):
    """同 attemptId 同体重送 → 返回原受理回执，不产生第二次执行。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    attempt = f"att_{run_id}"
    first = client.dispatch(run_id, attempt, f"ses_{run_id}")
    second = client.dispatch(run_id, attempt, f"ses_{run_id}")
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json() == second.json()


def test_idempotency_conflict(client):
    """同 attemptId 不同请求体 → 409 IDEMPOTENCY_CONFLICT。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    attempt = f"att_{run_id}"
    assert client.dispatch(run_id, attempt, f"ses_{run_id}").status_code == 202
    other = client.dispatch(run_id, attempt, f"ses_{run_id}_other")
    assert other.status_code == 409, other.text
    assert other.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"


def test_unsupported_version_rejected(client):
    """不支持的协议版本 → 422 UNSUPPORTED_VERSION（无状态多副本下必须逐次协商）。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", protocol_version=99)
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "UNSUPPORTED_VERSION"


def test_invalid_payload_rejected(client):
    """缺 step → 422 INVALID_PAYLOAD。"""
    resp = client.dispatch_run({"protocolVersion": 2, "runId": "r1", "attemptId": "a1", "sessionId": "s1"})
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "INVALID_PAYLOAD"


def test_capabilities_self_describe(client):
    """能力自描述：协议版本、可用引擎、schema 关键字子集。"""
    resp = client.capabilities()
    assert resp.status_code == 200, resp.text
    caps = resp.json()
    # v2（当前）与 v1（旧平台）都要受理——灰度期间两边可能并存
    assert 2 in caps["protocolVersions"]
    assert 1 in caps["protocolVersions"]
    assert any(e["name"] == "fake" for e in caps["engines"])
    # schema 子集白名单必须被声明，平台据此在发布期拒绝越界 schema
    assert "additionalProperties" in caps["schemaKeywords"]
    assert "enum" in caps["schemaKeywords"]


def test_cancel_results_in_settled_cancelled(sidecar, platform):
    """取消 → settled{cancelled}；引擎进程必须被回收，不能留孤儿。"""
    client = sidecar.start(mode="slow", fmt="pi", extra=["--delay", "0.2"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        wait_for(lambda: run_view(client, run_id)["status"] != "dispatching", timeout=10, what="引擎进入 running")
        pid = run_view(client, run_id).get("pid")

        resp = client.cancel(run_id)
        assert resp.status_code == 202, resp.text

        settled = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=15,
        )
        evt = [m for m in settled if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert_event(evt)
        assert evt["runtimeStatus"] == "cancelled"

        wait_for(lambda: not __import__("conftest").pid_alive(pid), timeout=10, what="引擎进程被回收")
    finally:
        client.close()

