"""门禁自身的严格性：证明 `assert_event` 真的会**拒绝**坏消息。

一个只会通过的校验器等于没有校验器。本文件用负例把这一点钉死：
每条负例都必须抛 `AssertionError`。

**边界说明**：本文件只覆盖**契约层**能表达的约束（形状、类型、枚举、必填、
未声明字段）。「工具名是否在本步声明内」「工具入参是否携带执行标识」属于
**运行时规则**，由平台在派发/执行前比对 step 声明拦截——那部分在
`test_streaming.py` 里以行为级用例验证（stub 必须拒绝并给出对应错误码）。

同时补上两条之前没有覆盖的契约条款：

- **心跳与租约**（架构方案 §3.16 ① 称其为协议基石）：租约必须落在未来，
  `command` 只能是 `continue` / `stop`
"""

from __future__ import annotations

import copy

import pytest

from harness import assert_event, validator

GOOD_SETTLED = {
    "protocolVersion": 2,
    "kind": "settled",
    "runId": "run_1",
    "attemptId": "att_1",
    "stepRunId": "sr_1",
    "sessionId": "ses_1",
    "traceId": "run_1",
    "callbackId": "cb_1",
    "runtimeStatus": "completed",
}

GOOD_TOOL_CALL = {
    "protocolVersion": 2,
    "kind": "tool_call",
    "runId": "run_1",
    "attemptId": "att_1",
    "stepRunId": "sr_1",
    "sessionId": "ses_1",
    "traceId": "run_1",
    "callbackId": "cb_1",
    "toolName": "read_customer",
    "args": {"customerId": "c_1"},
}


def _mutate(base: dict, **changes) -> dict:
    out = copy.deepcopy(base)
    out.update(changes)
    return out


# ── 正例：必须通过（防止负例写得太狠，把对的也拒了）──


def test_positive_cases_pass():
    assert_event(GOOD_SETTLED)
    assert_event(GOOD_TOOL_CALL)


# ── 负例：每条都必须被拒绝 ──


@pytest.mark.parametrize(
    "message,why",
    [
        (_mutate(GOOD_SETTLED, callbackId=123), "callbackId 类型错误"),
        (_mutate(GOOD_SETTLED, runtimeStatus="unknown"), "runtimeStatus 枚举外"),
        (_mutate(GOOD_SETTLED, kind="bogus"), "kind 枚举外"),
        (_mutate(GOOD_SETTLED, protocolVersion=99), "protocolVersion 不匹配"),
        (_mutate(GOOD_SETTLED, extraField="x"), "未声明的额外字段"),
        (_mutate(GOOD_SETTLED, runtimeStatus=None), "必填字段为 null"),
        (_mutate(GOOD_SETTLED, attemptId=None), "必填字段缺失（值为 null）"),
        (_mutate(GOOD_SETTLED, usage={"inputTokens": -1}), "嵌套字段取值非法"),
    ],
)
def test_bad_settled_messages_are_rejected(message, why):
    with pytest.raises(AssertionError):
        assert_event(message)


@pytest.mark.parametrize(
    "message,why",
    [
        (_mutate(GOOD_TOOL_CALL, kind="tool_result"), "kind 与分支不匹配"),
        (_mutate(GOOD_TOOL_CALL, toolName=None), "必填字段为 null"),
        (_mutate(GOOD_TOOL_CALL, args="not-an-object"), "args 类型错误"),
        (_mutate(GOOD_TOOL_CALL, unexpected="x"), "未声明的额外字段"),
    ],
)
def test_bad_tool_call_messages_are_rejected(message, why):
    with pytest.raises(AssertionError):
        assert_event(message)


def test_tool_call_missing_required_args_is_rejected():
    bad = copy.deepcopy(GOOD_TOOL_CALL)
    del bad["args"]
    with pytest.raises(AssertionError):
        assert_event(bad)


def test_heartbeat_receipt_shape():
    """心跳回执：command 只能是 continue / stop；leaseUntil 必须是合法时间串。"""
    ok = {"protocolVersion": 2, "command": "continue", "leaseUntil": "2026-12-11T13:00:00Z"}
    validator().validate(ok, "events.schema.json#/$defs/HeartbeatReceipt")
    for bad in (
        {"protocolVersion": 2, "command": "maybe"},
        {"protocolVersion": 2, "command": "continue", "leaseUntil": "not-a-time"},
        {"protocolVersion": 2},
    ):
        with pytest.raises(AssertionError):
            validator().validate(bad, "events.schema.json#/$defs/HeartbeatReceipt")


def test_tool_spec_shape():
    """AI 面工具契约：必填 name/description/scope/inputSchema/minTrust；信任等级是枚举。"""
    spec = {
        "name": "read_customer",
        "description": "读取客户档案",
        "scope": "platform",
        "inputSchema": {"type": "object", "properties": {"customerId": {"type": "string"}}},
        "minTrust": "read",
    }
    validator().validate(spec, "tool.schema.json#/$defs/ToolSpec")
    for bad in (
        {**spec, "minTrust": "yolo"},
        {**spec, "scope": "whatever"},
        {k: v for k, v in spec.items() if k != "minTrust"},
        {**spec, "extra": 1},
    ):
        with pytest.raises(AssertionError):
            validator().validate(bad, "tool.schema.json#/$defs/ToolSpec")
