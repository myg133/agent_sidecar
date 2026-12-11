"""L1 多步推进：平台回 ``next`` / ``retry`` 时 sidecar 必须继续执行下一步。

契约（``contracts/spec/step.schema.json`` 的 ``StepAction``）：

- ``next``  —— 业务的下一步：平台回执里带新的 ``StepSpec``，sidecar 换新 ``stepRunId`` 继续跑；
- ``retry`` —— 同一步的重试：回执里带同一步的 ``StepSpec``（新的 ``stepRunId``）；
- 两者**都必须带** ``step``：没带就**显式失败**——不得谎报完成。

多步之间共享同一 ``sessionId``；``attemptId`` 不变，``stepRunId`` 每步换新。
预算是 **attempt 级**的（契约 ``Runtime.budgetSeconds``：「整个 attempt 的执行预算，
跨步骤累计」），所以多步共用同一份预算与截止时间。

**套件是黑盒的**：这里只通过 HTTP 与被测实现交互，Rust 与 Python 两个参考实现都必须为绿。
"""

from __future__ import annotations

import uuid

from harness import assert_event, validator


# ── 步骤定义（严格对齐契约 StepSpec）──


def _tool(name: str) -> dict:
    return {
        "name": name,
        "description": f"{name} 工具",
        "scope": "platform",
        "inputSchema": {"type": "object"},
        "minTrust": "read",
    }


def _step(step_id: str, step_run_id: str, instruction: str = "干活", tools: list | None = None) -> dict:
    """构造一步，并**先按契约校验**——测试数据自己必须合法。"""
    step = {
        "stageId": "demo",
        "stepId": step_id,
        "stepRunId": step_run_id,
        "instruction": instruction,
        "tools": tools or [],
        "outputSchema": {"type": "object", "properties": {"summary": {"type": "string"}}},
    }
    validator().validate(step, "step.schema.json#/$defs/StepSpec")
    return step


def _events(platform, run_id, kind):
    return [
        m
        for m in platform.messages
        if m.get("kind") == kind and m.get("runId") == run_id
    ]


def _settled(platform, run_id, timeout=30):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
    assert_event(evt)
    return evt


# ── 用例 ──


def test_next_step_continues_to_completion(sidecar, platform):
    """平台回 next（带新 StepSpec）→ sidecar 继续执行下一步 → 终态 settled{completed}。"""
    first = _step("hello", "sr_first", "第一步")
    second = _step("world", "sr_second", "第二步")
    platform.queue_step_actions(
        {"action": "next", "step": second},
        {"action": "finish", "result": {}},
    )
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        attempt = f"att_{run_id}"
        session = f"ses_{run_id}"
        resp = client.dispatch(run_id, attempt, session, step=first)
        assert resp.status_code == 202, resp.text

        settled = _settled(platform, run_id)
        assert settled["runtimeStatus"] == "completed", settled

        steps = _events(platform, run_id, "step_completed")
        assert len(steps) == 2, f"应当执行两步，实际 {len(steps)} 步"
        assert steps[0]["stepRunId"] == "sr_first"
        assert steps[1]["stepRunId"] == "sr_second"
        # 多步共享同一 attempt 与 session，只有 stepRunId 换新
        for m in steps:
            assert m["attemptId"] == attempt
            assert m["sessionId"] == session
        # 每一条消息都要符合契约
        for m in platform.messages:
            if m.get("runId") == run_id:
                assert_event(m)
    finally:
        client.close()


def test_step_action_next_without_step_is_not_silently_completed(sidecar, platform):
    """平台回 next 但**不带** step → 显式失败（不谎报完成），且不得继续跑下一步。"""
    platform.queue_step_actions({"action": "next"})
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        settled = _settled(platform, run_id)
        assert settled["runtimeStatus"] != "completed", "平台要 next 却被静默当成完成"
        assert settled["runtimeStatus"] == "failed"
        assert settled.get("error", {}).get("code") == "STEP_NEXT_UNSUPPORTED"
        # 没有下一步定义 → 只能停在第一步
        assert len(_events(platform, run_id, "step_completed")) == 1
    finally:
        client.close()


def test_retry_reruns_same_step_with_new_step_run_id(sidecar, platform):
    """平台回 retry → 用同样的步骤重跑（新的 stepRunId），而不是换业务步骤。"""
    first = _step("hello", "sr_first", "打个招呼")
    retried = _step("hello", "sr_retry", "再打个招呼")
    platform.queue_step_actions(
        {"action": "retry", "step": retried},
        {"action": "finish", "result": {}},
    )
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", step=first)
        assert resp.status_code == 202, resp.text

        settled = _settled(platform, run_id)
        assert settled["runtimeStatus"] == "completed", settled

        steps = _events(platform, run_id, "step_completed")
        assert len(steps) == 2, f"retry 应当重跑一次，实际 {len(steps)} 步"
        assert steps[0]["stepRunId"] == "sr_first"
        assert steps[1]["stepRunId"] == "sr_retry"
        for m in steps:
            assert_event(m)
    finally:
        client.close()


def test_next_step_must_use_new_step_run_id(sidecar, platform):
    """下一步必须换新 stepRunId —— 平台复用了旧 id 时必须显式失败（不能当成同一步继续跑）。"""
    first = _step("hello", "sr_first", "第一步")
    platform.queue_step_actions({"action": "next", "step": _step("world", "sr_first", "第二步")})
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", step=first)
        assert resp.status_code == 202, resp.text

        settled = _settled(platform, run_id)
        assert settled["runtimeStatus"] == "failed", settled
        assert settled.get("error", {}).get("code") == "STEP_RUN_ID_REUSED"
        # stepRunId 没换新 → 只能停在第一步
        assert len(_events(platform, run_id, "step_completed")) == 1
    finally:
        client.close()


def test_next_step_tool_boundary_follows_new_step(sidecar, platform):
    """工具边界按**当前步骤**的声明判定：换步骤后，上一步声明过的工具也不再可用。"""
    first = _step("hello", "sr_first", tools=[_tool("read_customer")])
    second = _step("world", "sr_second", tools=[_tool("write_customer")])
    platform.queue_step_actions(
        {"action": "next", "step": second},
        {"action": "finish", "result": {}},
    )
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", step=first)
        assert resp.status_code == 202, resp.text

        settled = _settled(platform, run_id)
        # 第一步的工具在第一步里声明过 → 放行；第二步没声明 → 拦下
        assert settled["runtimeStatus"] == "failed", settled
        assert settled.get("error", {}).get("code") == "TOOL_NOT_DECLARED"
        steps = _events(platform, run_id, "step_completed")
        assert [s["stepRunId"] for s in steps] == ["sr_first"]
    finally:
        client.close()
