"""L1 流式与工具回路：事件形状、绑定、tool_call 往返、结构化交付。"""

from __future__ import annotations

import json
import time
import uuid

import pytest

from conftest import pid_alive, run_view
from harness import _iso, assert_event, wait_for


def _events_of(platform, run_id, kind):
    return [m for m in platform.messages if m.get("kind") == kind and m.get("runId") == run_id]


def test_normal_stream_shapes(sidecar, platform):
    """happy path：所有消息符合契约；收到 turn / step_completed / settled。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        msgs = [m for m in platform.messages if m.get("runId") == run_id]
        assert msgs, "平台未收到任何消息"
        for m in msgs:
            assert_event(m)  # 每条都必须符合 events.schema.json

        kinds = [m.get("kind") for m in msgs]
        assert "turn" in kinds
        assert "step_completed" in kinds
        assert "settled" in kinds

        settled = [m for m in msgs if m["kind"] == "settled"][0]
        assert settled["runtimeStatus"] == "completed"
    finally:
        client.close()


def test_agent_session_binding_emitted(sidecar, platform):
    """会话映射由平台侧持有 → sidecar 必须把 engine 会话 id 告知平台。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        bound = [m for m in platform.messages if m.get("runId") == run_id and m.get("agentSessionId")]
        assert bound, "未上报 agentSessionId，平台无法持久化会话映射"
        assert_event(bound[0])
    finally:
        client.close()


def test_tool_call_roundtrip(sidecar, platform):
    """工具在平台侧执行：sidecar 发 tool_call → 平台回 tool_result → 引擎继续走到 step_completed。"""
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202

        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        calls = _events_of(platform, run_id, "tool_call")
        assert calls, "未观察到 tool_call"
        assert_event(calls[0])
        assert calls[0]["toolName"] == "read_customer"
        assert calls[0]["callbackId"], "tool_call 必须带逻辑回调幂等键"

        # tool_result 是平台 → sidecar 的回执（走 tool_call 的 HTTP 响应体，不是事件）
        receipts = [r for r in platform.issued if "result" in r]
        assert receipts, "平台未发出 tool_result 回执"
        # **平台不得再收到一条 tool_result 事件**——回执只走响应体，
        # 反向再发一次会让同一份结果被记两遍（这是两个实现曾经行为不一致的地方）
        assert not _events_of(platform, run_id, "tool_result"), "sidecar 把 tool_result 反向发回了平台"
        # sidecar 消费回执后必须继续执行到步骤完成
        assert _events_of(platform, run_id, "step_completed"), "sidecar 未消费回执继续执行"
    finally:
        client.close()


def test_structured_output_submitted(sidecar, platform):
    """结构化交付：step_completed.status=submitted 且 output 符合 outputSchema。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "step_completed" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        done = _events_of(platform, run_id, "step_completed")[0]
        assert_event(done)
        assert done["status"] == "submitted"
        assert isinstance(done.get("output"), dict)
        assert "summary" in done["output"]
    finally:
        client.close()


def test_missing_output_reported(sidecar, platform):
    """引擎没交付结构化结果 → status=missing_output，由平台裁决，不得静默当作成功。"""
    client = sidecar.start(mode="normal", fmt="pi", extra=["--no-complete"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "step_completed" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        done = _events_of(platform, run_id, "step_completed")[0]
        assert_event(done)
        assert done["status"] == "missing_output"
    finally:
        client.close()


def test_all_events_conform_to_contract(sidecar, platform):
    """回归护栏：happy path 上收到的每一条消息都通过契约校验。"""
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        for m in platform.messages:
            if m.get("runId") == run_id:
                assert_event(m)
    finally:
        client.close()


# ── 工具边界：运行时规则（平台侧拦截，不是契约层形状问题）──


def _step_with_tools(*names: str) -> dict:
    return {
        "stageId": "demo",
        "stepId": "hello",
        "stepRunId": "sr_x",
        "instruction": "打个招呼",
        "tools": [
            {
                "name": n,
                "description": f"{n} 工具",
                "scope": "platform",
                "inputSchema": {"type": "object"},
                "minTrust": "read",
            }
            for n in names
        ],
        "outputSchema": {"type": "object", "properties": {"summary": {"type": "string"}}},
    }


def test_tool_not_declared_is_rejected(sidecar, platform):
    """只能调用本步声明过的工具 —— 越界必须被拦下并给出明确错误码。"""
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "delete_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        resp = client.dispatch(
            run_id, f"att_{run_id}", f"ses_{run_id}", step=_step_with_tools("read_customer")
        )
        assert resp.status_code == 202, resp.text
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m["kind"] == "settled" and m["runId"] == run_id][0]
        assert settled["runtimeStatus"] == "failed"
        assert settled.get("error", {}).get("code") == "TOOL_NOT_DECLARED"
    finally:
        client.close()


def test_tool_args_carrying_identifiers_is_rejected(sidecar, platform):
    """工具入参不得携带执行标识或回调地址（§3.13 铁律）。"""
    client = sidecar.start(
        mode="normal", fmt="codex", extra=["--tool-call", "read_customer", "--tool-args", '{"runId":"forged"}']
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        resp = client.dispatch(
            run_id, f"att_{run_id}", f"ses_{run_id}", step=_step_with_tools("read_customer")
        )
        assert resp.status_code == 202, resp.text
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m["kind"] == "settled" and m["runId"] == run_id][0]
        assert settled["runtimeStatus"] == "failed"
        assert settled.get("error", {}).get("code") == "TOOL_ARGS_FORBIDDEN"
    finally:
        client.close()


# ── 心跳与租约：§3.16 ① 称其为协议基石 ──


def test_heartbeat_renews_lease_in_the_future(sidecar, platform):
    """sidecar 必须发心跳；平台回执的租约必须落在未来（不能给已过期的时间）。"""
    client = sidecar.start(mode="slow", fmt="pi", extra=["--delay", "0.2"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 60,
            "heartbeatIntervalSeconds": 1,
            "deadlineAt": "2099-01-01T00:00:00Z",
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "heartbeat" and m.get("runId") == run_id for m in ms),
            timeout=15,
        )
        hb = [m for m in platform.messages if m.get("kind") == "heartbeat" and m.get("runId") == run_id][0]
        assert_event(hb)

        receipts = [r for r in platform.issued if r.get("command") in ("continue", "stop")]
        assert receipts, "平台未回心跳租约回执"
        lease = receipts[-1].get("leaseUntil")
        assert lease, "心跳回执缺少 leaseUntil"
        # 租约必须落在未来
        import datetime as _dt

        when = _dt.datetime.strptime(lease, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_dt.timezone.utc)
        assert when > _dt.datetime.now(_dt.timezone.utc), f"租约已过期: {lease}"

        # 收尾也要断言：取消必须真的生效，引擎进程不能泄漏
        assert client.cancel(run_id).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=15,
        )
        settled = [m for m in msgs if m["kind"] == "settled" and m["runId"] == run_id][0]
        assert settled["runtimeStatus"] == "cancelled"
        pid = run_view(client, run_id).get("pid")
        wait_for(lambda: not pid_alive(pid), timeout=10, what="引擎进程被回收")
    finally:
        client.close()


# ── 平台裁决的分支：suspend / fail 不得被静默当成完成 ──
# （`next` / `retry` 的多步推进用例在 test_multistep.py）


def test_step_action_suspend_yields_suspended(sidecar, platform):
    """平台回 suspend → settled{suspended}（run 保持可恢复），不能报 completed。"""
    platform.step_action = "suspend"
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m["kind"] == "settled" and m["runId"] == run_id][0]
        assert settled["runtimeStatus"] == "suspended"
    finally:
        client.close()


def test_step_action_fail_yields_failed(sidecar, platform):
    """平台回 fail → settled{failed}。"""
    platform.step_action = "fail"
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m["kind"] == "settled" and m["runId"] == run_id][0]
        assert settled["runtimeStatus"] == "failed"
        assert settled.get("error", {}).get("code") == "STEP_FAILED"
    finally:
        client.close()


# ── 回调重送：平台失败一次，sidecar 必须用同一 callbackId 重送 ──


def test_callback_resend_uses_same_callback_id(sidecar, platform):
    """平台对 tool_call 注入一次 500 → sidecar 必须**用同一 callbackId**重送，
    平台侧只应产生一条逻辑回执（不重复副作用）。"""
    platform.fail_first_n = 1
    platform.fail_kind = "tool_call"
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=25,
        )
        calls = [m for m in platform.messages if m.get("kind") == "tool_call" and m.get("runId") == run_id]
        assert len(calls) >= 2, "平台注入失败后，sidecar 没有重送"
        ids = {m["callbackId"] for m in calls}
        assert len(ids) == 1, f"重送必须沿用同一 callbackId，实际出现 {len(ids)} 个"
        # 重送的请求体必须完全一致（不能换 payload 换 id）
        bodies = {json.dumps(m, sort_keys=True, ensure_ascii=False) for m in calls}
        assert len(bodies) == 1, "重送的请求体与首次不一致"
        # 平台侧只应有一份逻辑回执
        assert len([r for r in platform.issued if "result" in r]) == 1, "重送产生了重复回执"
    finally:
        client.close()


def test_pi_tool_call_is_emitted(sidecar, platform):
    """pi 形态的工具调用（message content 的 toolCall 块）必须被解析并产出 tool_call 事件。"""
    client = sidecar.start(mode="normal", fmt="pi", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        calls = _events_of(platform, run_id, "tool_call")
        assert calls, "pi 引擎的 toolCall 块被静默丢弃了"
        assert_event(calls[0])
        assert calls[0]["toolName"] == "read_customer"
    finally:
        client.close()


def test_tool_call_platform_4xx_is_delivery_failure(sidecar, platform):
    """平台对 tool_call 回 4xx：不得被当成投递成功；应立刻判 PLATFORM_UNREACHABLE 收敛。"""
    platform.client_error_status = 422
    platform.client_error_kind = "tool_call"
    platform.client_error_remaining = 1
    client = sidecar.start(mode="normal", fmt="codex", extra=["--tool-call", "read_customer"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "failed"
        assert settled.get("error", {}).get("code") == "PLATFORM_UNREACHABLE"
        # 4xx 是协议错误，不重试：tool_call 只应尝试一次
        calls = [
            m for m in platform.messages
            if m.get("kind") == "tool_call" and m.get("runId") == run_id
        ]
        assert len(calls) == 1, f"4xx 不应触发重试，实际尝试 {len(calls)} 次"
    finally:
        client.close()

@pytest.mark.parametrize("fmt", ["pi", "codex"])
def test_tool_result_delivered_to_engine_via_stdin_bridge(sidecar, platform, fmt):
    """tool_bridge=stdin：tool_call 回执必须真正回注引擎，引擎据此完成最终输出。

    这条用例证明「工具调用回路」是闭环的——平台回什么工具结果，引擎最终交付的
    结构化输出里就能看到什么（fake_agent 把回注的 result 写进 summary.toolResult）。
    """
    platform.tool_result = {"ok": True, "customer": {"id": "c1", "name": "张三"}}
    client = sidecar.start(
        mode="normal",
        fmt=fmt,
        extra=["--tool-call", "read_customer", "--tool-loop"],
        tool_bridge="stdin",
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "completed", settled

        calls = _events_of(platform, run_id, "tool_call")
        assert calls, "未观察到 tool_call"
        assert calls[0]["toolName"] == "read_customer"

        done = _events_of(platform, run_id, "step_completed")
        assert done, "引擎收到回注结果后未继续交付 step_completed"
        assert done[0]["status"] == "submitted"
        assert done[0]["output"].get("toolResult") == platform.tool_result, (
            f"回注给引擎的 tool_result 没有体现在最终输出里: {done[0].get('output')}"
        )
    finally:
        client.close()


def test_engine_usage_reported_in_step_settled_and_runview(sidecar, platform):
    """引擎 JSONL 里的 usage 必须被抽出：step_completed.usage、settled.usage、RunView.usage。"""
    client = sidecar.start(mode="normal", fmt="codex")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        expected = {"inputTokens": 13144, "outputTokens": 5}
        done = _events_of(platform, run_id, "step_completed")
        assert done and done[0].get("usage") == expected, done
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled.get("usage") == expected, settled
        wait_for(lambda: run_view(client, run_id).get("usage") == expected, timeout=5, what="RunView.usage")
    finally:
        client.close()


def test_heartbeat_stop_command_cancels_run(sidecar, platform):
    """平台在心跳回执里回 command=stop：sidecar 立即中止并收敛 settled{cancelled}。"""
    platform.heartbeat_command = "stop"
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 1,
            "deadlineAt": _iso(time.time() + 30),
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=15,
        )
        evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert evt["runtimeStatus"] == "cancelled", evt
        # 已结束的 run：平台→sidecar 心跳端点应返回 409 STALE_ATTEMPT
        hb = client.heartbeat(run_id, {})
        assert hb.status_code == 409, hb.text
        assert hb.json()["error"]["code"] == "STALE_ATTEMPT"
    finally:
        client.close()


def test_step_completed_callback_failure_fails_closed(sidecar, platform):
    """step_completed 回调 4xx/投递失败：必须 failed{PLATFORM_UNREACHABLE}，不得谎报 completed。"""
    platform.client_error_status = 422
    platform.client_error_kind = "step_completed"
    platform.client_error_remaining = 1
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "failed", settled
        assert settled.get("error", {}).get("code") == "PLATFORM_UNREACHABLE", settled
        assert not any(
            m.get("kind") == "settled" and m.get("runId") == run_id
            and m.get("runtimeStatus") == "completed"
            for m in platform.messages
        ), "回调失败时不得出现 settled{completed}"
    finally:
        client.close()


def test_step_completed_2xx_without_step_action_still_finishes(sidecar, platform):
    """旧平台兼容：step_completed 回 2xx 但没有 stepAction → 仍按 finish 收尾 completed。"""
    platform.omit_step_action = True
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "completed", settled
    finally:
        client.close()


def test_stream_coalesce_merges_turn_text_deltas(sidecar, platform):
    """platform.stream_coalesce_ms>0：连续 turn 文本增量被合并，内容不丢不重、顺序不变。"""
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        extra=["--deltas", "20", "--split-deltas", "--delay", "0"],
        stream_coalesce_ms=50,
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        settled = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert settled["runtimeStatus"] == "completed", settled
        texts = [
            m.get("text") for m in msgs
            if m.get("kind") == "turn" and m.get("runId") == run_id and m.get("text")
        ]
        assert texts, "没有任何 turn 文本事件"
        expected = json.dumps({"summary": "已收到"}, ensure_ascii=False)
        assert "".join(texts) == expected, f"合并后文本不完整/顺序错乱: {texts}"
        assert len(texts) < 20, f"未发生合并（仍收到 {len(texts)} 条 turn）"
    finally:
        client.close()
