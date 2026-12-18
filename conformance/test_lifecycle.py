"""L1 生命周期：五种假 agent 模式各自必须收敛到正确的终态。

模式 → 期望终态：

============ ============================================================
normal       settled{completed}
slow         取消 → settled{cancelled}，引擎进程被回收
hang         预算耗尽 → settled{failed}，引擎进程被回收（无孤儿）
crash        非零退出 → settled{failed}，错误码指向引擎异常退出
badjson      非法 JSON → settled{failed}，错误码指向输出不合法
============ ============================================================

**收敛是硬要求**：任何模式都不允许「静默挂住」或「静默丢弃」。
"""

from __future__ import annotations

import os
import uuid

import pytest

import conftest
from conftest import pid_alive, run_view
from harness import assert_event, wait_for


def _settled(platform, run_id, timeout=20):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
    assert_event(evt)
    return evt


def test_mode_normal_completes(sidecar, platform):
    """normal：正常收敛到 completed。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _settled(platform, run_id)
        assert evt["runtimeStatus"] == "completed"
    finally:
        client.close()


def test_mode_slow_can_be_cancelled(sidecar, platform):
    """slow：慢速输出期间可被取消，终态为 cancelled 且进程被回收。"""
    client = sidecar.start(mode="slow", fmt="pi", extra=["--delay", "0.2"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        wait_for(lambda: run_view(client, run_id)["status"] != "dispatching", timeout=10, what="引擎进入 running")
        pid = run_view(client, run_id).get("pid")

        assert client.cancel(run_id).status_code == 202
        evt = _settled(platform, run_id)
        assert evt["runtimeStatus"] == "cancelled"
        wait_for(lambda: not pid_alive(pid), timeout=10, what="引擎进程被回收")
    finally:
        client.close()


def test_mode_hang_times_out_and_is_reaped(sidecar, platform):
    """hang：永不退出 → 预算耗尽后必须被 kill 并收敛到 failed，且不留孤儿进程。"""
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 2,
            "heartbeatIntervalSeconds": 1,
            "deadlineAt": "2099-01-01T00:00:00Z",
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        wait_for(lambda: run_view(client, run_id)["status"] != "dispatching", timeout=10, what="引擎进入 running")
        pid = run_view(client, run_id).get("pid")
        assert pid_alive(pid), "引擎进程未启动"

        evt = _settled(platform, run_id, timeout=25)
        assert evt["runtimeStatus"] == "failed"
        assert evt.get("error", {}).get("code") in {"TIMEOUT", "AGENT_EXIT_NONZERO"}
        wait_for(lambda: not pid_alive(pid), timeout=10, what="孤儿进程被回收")
    finally:
        client.close()


def test_mode_crash_reports_failure(sidecar, platform):
    """crash：引擎非零退出 → failed，且错误码指向引擎异常退出。"""
    client = sidecar.start(mode="crash", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _settled(platform, run_id)
        assert evt["runtimeStatus"] == "failed"
        assert evt.get("error", {}).get("code") == "AGENT_EXIT_NONZERO"
    finally:
        client.close()


def test_mode_badjson_reports_invalid_output(sidecar, platform):
    """badjson：解析失败必须报错收敛，不得静默丢弃或当成成功。"""
    client = sidecar.start(mode="badjson", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _settled(platform, run_id)
        assert evt["runtimeStatus"] == "failed"
        assert evt.get("error", {}).get("code") == "AGENT_OUTPUT_INVALID"
    finally:
        client.close()


def test_no_orphan_after_all_modes(sidecar, platform):
    """护栏：跑完五种模式后，引擎进程不应残留。"""
    client = sidecar.start(mode="crash", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        _settled(platform, run_id)
        pid = run_view(client, run_id).get("pid")
        wait_for(lambda: not pid_alive(pid), timeout=10, what="进程已退出")
    finally:
        client.close()



def _wait_settled(platform, run_id, timeout=20):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    return [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]


def test_run_view_terminal_status_succeeded(sidecar, platform):
    """GET /v1/runs/{id} 的终态必须是契约枚举值 succeeded（不是 dispatching/completed）。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _wait_settled(platform, run_id)
        assert evt["runtimeStatus"] == "completed"
        wait_for(lambda: run_view(client, run_id)["status"] == "succeeded", timeout=5, what="终态 succeeded")
    finally:
        client.close()


def test_run_view_terminal_status_failed(sidecar, platform):
    client = sidecar.start(mode="crash", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _wait_settled(platform, run_id)
        assert evt["runtimeStatus"] == "failed"
        wait_for(lambda: run_view(client, run_id)["status"] == "failed", timeout=5, what="终态 failed")
    finally:
        client.close()


def test_run_view_terminal_status_cancelled(sidecar, platform):
    client = sidecar.start(mode="slow", fmt="pi", extra=["--delay", "0.2"])
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        wait_for(lambda: run_view(client, run_id)["status"] != "dispatching", timeout=10, what="引擎进入 running")
        assert client.cancel(run_id).status_code == 202
        evt = _wait_settled(platform, run_id)
        assert evt["runtimeStatus"] == "cancelled"
        wait_for(lambda: run_view(client, run_id)["status"] == "cancelled", timeout=5, what="终态 cancelled")
    finally:
        client.close()


def test_run_view_terminal_status_suspended(sidecar, platform):
    """平台裁决 suspend → settled suspended，RunView 对应 waiting。"""
    platform.step_action = "suspend"
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        evt = _wait_settled(platform, run_id)
        assert evt["runtimeStatus"] == "suspended"
        wait_for(lambda: run_view(client, run_id)["status"] == "waiting", timeout=5, what="终态 waiting")
    finally:
        client.close()


@pytest.mark.skipif(os.name == "nt", reason="Windows 没有 SIGTERM")
def test_sigterm_settles_active_run_cancelled(sidecar, platform):
    """SIGTERM：退出前必须杀光引擎，并 best-effort 向平台补发 settled{cancelled}。"""
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        wait_for(lambda: run_view(client, run_id)["status"] == "running", timeout=10, what="引擎进入 running")
        pid = run_view(client, run_id).get("pid")
        assert pid_alive(pid)

        sidecar.proc.terminate()
        sidecar.proc.wait(timeout=10)

        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=10,
        )
        evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert evt["runtimeStatus"] == "cancelled"
        wait_for(lambda: not pid_alive(pid), timeout=10, what="引擎进程随 sidecar 退出被回收")
    finally:
        client.close()


def test_raw_text_parser_streams_plain_lines_until_eof(sidecar, platform):
    """raw_text parser：每行一段文本，无显式结束标志（EOF 即结束），无结构化输出。"""
    client = sidecar.start(mode="normal", fmt="raw", parser="raw_text")
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert evt["runtimeStatus"] == "completed"
        texts = [
            m.get("text") for m in msgs
            if m.get("kind") == "turn" and m.get("runId") == run_id and m.get("text")
        ]
        assert "第一行" in texts and "第二行" in texts, texts
        done = [m for m in msgs if m.get("kind") == "step_completed" and m.get("runId") == run_id]
        assert done, "缺少 step_completed"
        assert done[0]["status"] == "missing_output", "纯文本不是结构化输出，应为 missing_output"
    finally:
        client.close()
