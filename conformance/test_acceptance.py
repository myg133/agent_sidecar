"""L1 控制面：受理、幂等、版本协商、取消、能力发现。"""

from __future__ import annotations

import uuid

from conftest import run_view
from harness import ContractClient, assert_event, wait_for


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
    # supportsResume 必须诚实上报：未配置 resume_args 的引擎为 false
    assert all(e.get("supportsResume") is False for e in caps["engines"]), caps["engines"]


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



def test_v1_platform_still_accepted(client):
    """旧平台（protocolVersion=1）仍受理：无状态多副本灰度期间两边可能并存。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", protocol_version=1)
    assert resp.status_code == 202, resp.text


def test_invalid_deadline_rejected(client):
    """非法 deadlineAt → 422 INVALID_PAYLOAD（不得静默当成「无截止」）。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    runtime = {
        "engine": "fake",
        "budgetSeconds": 30,
        "deadlineAt": "not-a-date",
    }
    resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime)
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "INVALID_PAYLOAD"


def test_trace_id_from_platform_is_propagated(sidecar, platform):
    """平台传入的 traceId 必须贯穿 sidecar 产出的全部事件；缺省才回落 runId。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        trace_id = f"tr_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(
            run_id, f"att_{run_id}", f"ses_{run_id}", trace_id=trace_id
        ).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        for m in msgs:
            if m.get("runId") == run_id:
                assert m.get("traceId") == trace_id, f"事件未沿用平台 traceId: {m.get('traceId')}"
    finally:
        client.close()


def test_cancel_finished_run_returns_stale_attempt(sidecar, platform):
    """已终态的 run 不能再「取消」：返回 409 STALE_ATTEMPT。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        assert any(m.get("kind") == "settled" and m.get("runId") == run_id for m in msgs)
        resp = client.cancel(run_id)
        assert resp.status_code == 409, resp.text
        assert resp.json()["error"]["code"] == "STALE_ATTEMPT"
    finally:
        client.close()


def test_outbound_callback_carries_configured_bearer_token(sidecar, platform):
    """配置 platform.callback_token 后，全部出站回调必须带 Authorization: Bearer。"""
    platform.require_bearer = "sidecar-secret"
    client = sidecar.start(mode="normal", fmt="pi", callback_token="sidecar-secret")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        assert platform.auth_failures == 0, "出站回调未携带配置的 Bearer token"
    finally:
        client.close()


def test_get_run_attempt_id_query(sidecar, platform):
    """GET /v1/runs/{id}?attemptId=：匹配当前 attempt → 200；不匹配 → 404。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        attempt = f"att_{run_id}"
        assert client.dispatch(run_id, attempt, f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        ok = client.get_run(run_id, attempt_id=attempt)
        assert ok.status_code == 200, ok.text
        assert ok.json()["attemptId"] == attempt
        assert ok.json().get("startedAt"), "startedAt 应当被填充（RFC3339）"
        wrong = client.get_run(run_id, attempt_id="att_other_attempt")
        assert wrong.status_code == 404, wrong.text
    finally:
        client.close()


def test_metrics_exposes_runs_and_callbacks(sidecar, platform):
    """/metrics：Prometheus 文本格式，暴露活跃 run、settled 计数与回调投递计数。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        resp = client.metrics()
        assert resp.status_code == 200, resp.text
        assert "text/plain" in resp.headers.get("content-type", "")
        text = resp.text
        assert "sidecar_runs_active 0" in text, text
        assert 'sidecar_runs_settled_total{status="completed"} 1' in text, text
        assert 'sidecar_callbacks_total{outcome="delivered"}' in text, text
        assert 'sidecar_callbacks_total{outcome="failed"} 0' in text, text
    finally:
        client.close()


def test_inbound_bearer_auth(sidecar, platform):
    """配置 auth.bearer_tokens：/v1/*（含 admin、/metrics）要 Bearer，/healthz 公开。"""
    client = sidecar.start(mode="normal", fmt="pi", auth_tokens=["s3cret"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        unauth = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}")
        assert unauth.status_code == 401, unauth.text
        assert unauth.json()["error"]["code"] == "UNAUTHORIZED"
        assert client.capabilities().status_code == 401
        assert client.metrics().status_code == 401
        # /healthz 永远公开
        assert client._client.get("/healthz").status_code == 200

        authed = ContractClient(client.base_url, token="s3cret")
        try:
            assert authed.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
            platform.wait_for(
                lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
                timeout=20,
            )
            assert authed.capabilities().status_code == 200
            assert authed.metrics().status_code == 200
        finally:
            authed.close()
    finally:
        client.close()
