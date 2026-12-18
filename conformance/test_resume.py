"""L1 断点续跑：平台持久化的引擎会话绑定在下一次 attempt 下发并注入引擎。

恢复语义（契约 §6）：会话映射存平台侧；sidecar 无状态，平台重派**新 attempt**
（可同 sessionId）时把原 `agentSessionId` 作为 `runtime.agentSessionId` 下发，
sidecar 按引擎配置的 `resume_args` / 环境变量把它交给引擎，由引擎自己恢复到原会话。
"""

from __future__ import annotations

import time
import uuid

from harness import wait_for


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def test_engine_session_resumed_via_runtime_agent_session_id(sidecar, platform):
    """首次执行上报 agentSessionId；新 attempt 带 runtime.agentSessionId 时引擎沿用同一会话。"""
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        resume_args=["--resume-from", "{{agentSessionId}}"],
    )
    try:
        caps = client.capabilities().json()
        eng = [e for e in caps["engines"] if e["name"] == "fake"][0]
        assert eng.get("supportsResume") is True, "配置了 resume_args 的引擎应上报 supportsResume=true"
        session_id = f"ses_{uuid.uuid4().hex[:8]}"
        run1 = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run1, f"att_{run1}", session_id).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run1 for m in ms),
            timeout=20,
        )
        turns1 = [
            m for m in msgs
            if m.get("kind") == "turn" and m.get("runId") == run1 and m.get("agentSessionId")
        ]
        assert turns1, "首次执行未上报 agentSessionId（会话绑定应由平台持久化）"
        sid1 = turns1[0]["agentSessionId"]

        # 平台重派新 attempt：同 sessionId，带上持久化的 agentSessionId
        run2 = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": _iso(time.time() + 30),
            "agentSessionId": sid1,
        }
        assert client.dispatch(run2, f"att_{run2}", session_id, runtime=runtime).status_code == 202
        msgs2 = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run2 for m in ms),
            timeout=20,
        )
        settled2 = [m for m in msgs2 if m.get("kind") == "settled" and m.get("runId") == run2][0]
        assert settled2["runtimeStatus"] == "completed"
        turns2 = [
            m for m in msgs2
            if m.get("kind") == "turn" and m.get("runId") == run2 and m.get("agentSessionId")
        ]
        assert turns2, "续跑执行未上报 agentSessionId"
        assert turns2[0]["agentSessionId"] == sid1, (
            "resume_args 未把平台下发的 agentSessionId 注入引擎（引擎开了新会话而不是恢复原会话）"
        )
    finally:
        client.close()


def test_empty_agent_session_id_rejected(client):
    """runtime.agentSessionId 为空串 → 422 INVALID_PAYLOAD。"""
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    runtime = {"engine": "fake", "budgetSeconds": 30, "agentSessionId": ""}
    resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime)
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "INVALID_PAYLOAD"


def test_resume_with_missing_history_reports_session_history_unavailable(sidecar, platform):
    """平台下发 agentSessionId 但会话目录没有匹配历史 → failed{SESSION_HISTORY_UNAVAILABLE}。

    由平台据此决定是否改用全新上下文重派（events.md §6 session 级恢复）。
    """
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        resume_args=["--resume-from", "{{agentSessionId}}"],
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        session_id = f"ses_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": _iso(time.time() + 30),
            "agentSessionId": "as_never_seen",
        }
        assert client.dispatch(run_id, f"att_{run_id}", session_id, runtime=runtime).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "failed", settled
        assert settled.get("error", {}).get("code") == "SESSION_HISTORY_UNAVAILABLE", settled
    finally:
        client.close()


def test_suspended_run_resumes_with_same_engine_session(sidecar, platform):
    """suspend → settled{suspended}（锁释放、会话历史保留）→ 新 attempt 带 agentSessionId 恢复成功。"""
    platform.step_action = "suspend"
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        resume_args=["--resume-from", "{{agentSessionId}}"],
    )
    try:
        session_id = f"ses_{uuid.uuid4().hex[:8]}"
        run1 = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run1, f"att_{run1}", session_id).status_code == 202
        msgs1 = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run1 for m in ms),
            timeout=20,
        )
        settled1 = [m for m in msgs1 if m.get("kind") == "settled" and m.get("runId") == run1][0]
        assert settled1["runtimeStatus"] == "suspended", settled1
        turns1 = [
            m for m in msgs1
            if m.get("kind") == "turn" and m.get("runId") == run1 and m.get("agentSessionId")
        ]
        assert turns1, "suspend 前应已上报 agentSessionId 绑定"
        sid1 = turns1[0]["agentSessionId"]

        # 平台登记恢复：新 attempt（新 runId/attemptId，同 sessionId）带持久化的 agentSessionId
        platform.step_action = "finish"
        run2 = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": _iso(time.time() + 30),
            "agentSessionId": sid1,
        }
        assert client.dispatch(run2, f"att_{run2}", session_id, runtime=runtime).status_code == 202
        msgs2 = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run2 for m in ms),
            timeout=20,
        )
        settled2 = [m for m in msgs2 if m.get("kind") == "settled" and m.get("runId") == run2][0]
        assert settled2["runtimeStatus"] == "completed", settled2
        turns2 = [
            m for m in msgs2
            if m.get("kind") == "turn" and m.get("runId") == run2 and m.get("agentSessionId")
        ]
        assert turns2 and turns2[0]["agentSessionId"] == sid1, "恢复后的 attempt 应沿用同一引擎会话"
    finally:
        client.close()
