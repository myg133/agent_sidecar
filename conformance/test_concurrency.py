"""L1 并发与终态：并发多 run、幂等竞态、限额 429、同 runId 重派取代。

这些用例覆盖旧的 46 条里**完全没有**的维度：
- N 个 run 同时在一个 sidecar 实例上执行；
- 并发同 attemptId 重送（受理幂等不能是「读一次锁再写一次锁」）；
- 限额真正参与调度（429 + Retry-After，释放后可再派）；
- 同一 runId 新 attempt 必须主动收掉旧 attempt（不能覆盖 handle 漏杀进程）。
"""

from __future__ import annotations

import threading
import time
import uuid

from conftest import pid_alive, run_view
from harness import wait_for


def _new_id(prefix: str = "run") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def test_concurrent_runs_complete_independently(sidecar, platform):
    """N 个不同 run 同时派发：各自完成，事件按 runId/attemptId 不串线。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_ids = [_new_id() for _ in range(3)]
        codes: list[int] = []
        lock = threading.Lock()

        def go(run_id: str) -> None:
            resp = client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}")
            with lock:
                codes.append(resp.status_code)

        threads = [threading.Thread(target=go, args=(r,)) for r in run_ids]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert codes == [202, 202, 202], f"并发受理应全部 202，实际 {codes}"
        msgs = platform.wait_for(
            lambda ms: all(
                any(m.get("kind") == "settled" and m.get("runId") == r for m in ms)
                for r in run_ids
            ),
            timeout=25,
        )
        for run_id in run_ids:
            evts = [m for m in msgs if m.get("runId") == run_id]
            assert sum(1 for m in evts if m.get("kind") == "settled") == 1, "一个 run 只应有 1 条 settled"
            assert all(m.get("attemptId") == f"att_{run_id}" for m in evts), "事件串了 attemptId"
    finally:
        client.close()


def test_concurrent_duplicate_dispatch_single_execution(sidecar, platform):
    """并发同 attemptId 同体重送：都拿 202 + 同一回执，但只允许一个执行。"""
    client = sidecar.start(mode="normal", fmt="pi")
    try:
        run_id = _new_id()
        attempt = f"att_{run_id}"
        barrier = threading.Barrier(2)
        out: list[tuple[int, dict]] = []
        lock = threading.Lock()

        def go() -> None:
            barrier.wait()
            resp = client.dispatch(run_id, attempt, f"ses_{run_id}")
            with lock:
                out.append((resp.status_code, resp.json()))

        threads = [threading.Thread(target=go) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert all(code == 202 for code, _ in out), f"并发重送应都返回 202：{out}"
        assert out[0][1] == out[1][1], "并发重送应返回同一受理回执"
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=20,
        )
        # 若幂等检查存在 TOCTOU 竞态，两个任务会各起一个引擎 → 两条 settled
        time.sleep(0.5)
        settled = platform.of_kind("settled", run_id)
        assert len(settled) == 1, f"并发同 attemptId 导致重复执行：{len(settled)} 条 settled"
    finally:
        client.close()


def test_concurrency_limit_returns_429_and_releases(sidecar, platform):
    """限额真正参与调度：满额 → 429 TOO_MANY_RUNS + Retry-After；释放后可再派。"""
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        resp = client.set_limits(concurrencyTotal=1)
        assert resp.status_code == 200, resp.text
        assert resp.json()["concurrencyTotal"] == 1

        run1 = _new_id()
        assert client.dispatch(run1, f"att_{run1}", f"ses_{run1}").status_code == 202
        wait_for(lambda: run_view(client, run1)["status"] == "running", timeout=10, what="run1 进入 running")

        run2 = _new_id()
        limited = client.dispatch(run2, f"att_{run2}", f"ses_{run2}")
        assert limited.status_code == 429, limited.text
        assert limited.json()["error"]["code"] == "TOO_MANY_RUNS"
        assert limited.headers.get("Retry-After") == "1", "429 必须带 Retry-After"

        assert client.cancel(run1).status_code == 202
        platform.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run1 for m in ms),
            timeout=15,
        )
        # 释放后的同一 attemptId 可以重试成功（受理失败路径必须回滚占位）
        wait_for(
            lambda: client.dispatch(run2, f"att_{run2}", f"ses_{run2}").status_code == 202,
            timeout=15,
            what="配额释放后 run2 可再派",
        )
    finally:
        client.close()


def test_same_run_id_new_attempt_supersedes_old(sidecar, platform):
    """同一 runId 重派新 attempt：旧 attempt 必须被显式收掉（settled cancelled + 进程回收），
    不能只覆盖 handle 让旧进程变成摸不到的孤儿。"""
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        run_id = _new_id()
        att1 = f"att_{run_id}_1"
        att2 = f"att_{run_id}_2"
        assert client.dispatch(run_id, att1, f"ses_{run_id}").status_code == 202
        wait_for(lambda: run_view(client, run_id)["status"] == "running", timeout=10, what="旧 attempt running")
        pid1 = run_view(client, run_id).get("pid")
        assert pid_alive(pid1), "旧引擎未启动"

        assert client.dispatch(run_id, att2, f"ses_{run_id}").status_code == 202

        msgs = platform.wait_for(
            lambda ms: any(
                m.get("kind") == "settled" and m.get("runId") == run_id and m.get("attemptId") == att1
                for m in ms
            ),
            timeout=10,
        )
        settled_old = [
            m for m in msgs
            if m.get("kind") == "settled" and m.get("runId") == run_id and m.get("attemptId") == att1
        ][0]
        assert settled_old["runtimeStatus"] == "cancelled", "被取代的旧 attempt 应收敛到 cancelled"

        wait_for(lambda: not pid_alive(pid1), timeout=10, what="旧引擎进程被回收")
        wait_for(lambda: run_view(client, run_id)["status"] == "running", timeout=10, what="新 attempt running")
        view = run_view(client, run_id)
        assert view["attemptId"] == att2, "GET run 应指向最新 attempt"
        pid2 = view.get("pid")
        assert pid2 and pid2 != pid1, "新 attempt 应是新进程"
    finally:
        client.close()
