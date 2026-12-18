"""跨副本会话锁：同一 sessionId 同时只允许一个活跃 attempt（STALE_SESSION）。

锁实现在共享 work_root 的 `.session_locks/`（OS 文件锁 flock/LockFileEx）：
- 持有期间其它 attempt（同实例或另一 sidecar 进程）→ 409 STALE_SESSION；
- 终态收敛（含 suspended/cancelled）先释放锁再发 settled；崩溃时 OS 自动释放。
"""

from __future__ import annotations

import uuid

from conftest import run_view
from harness import wait_for


def _settled(platform, run_id, timeout=15):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    return [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]


def test_same_session_locked_within_instance(sidecar, platform):
    """同实例：同一 session 第二个活跃 attempt → 409 STALE_SESSION；取消后锁释放可再派。"""
    client = sidecar.start(mode="hang", fmt="pi")
    try:
        session = f"ses_{uuid.uuid4().hex[:8]}"
        r1 = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(r1, f"att_{r1}", session).status_code == 202
        wait_for(lambda: run_view(client, r1)["status"] == "running", timeout=10, what="run1 running")

        r2 = f"run_{uuid.uuid4().hex[:8]}"
        locked = client.dispatch(r2, f"att_{r2}", session)
        assert locked.status_code == 409, locked.text
        assert locked.json()["error"]["code"] == "STALE_SESSION"

        assert client.cancel(r1).status_code == 202
        evt = _settled(platform, r1)
        assert evt["runtimeStatus"] == "cancelled"
        wait_for(
            lambda: client.dispatch(r2, f"att_{r2}", session).status_code == 202,
            timeout=10,
            what="锁释放后同一会话可再派",
        )
    finally:
        client.close()


def test_same_session_locked_across_replicas(sidecar, platform):
    """跨副本：两个 sidecar 进程共享同一 work_root，文件锁同样互斥。"""
    c1 = sidecar.start(mode="hang", fmt="pi")
    c2 = sidecar.start(mode="hang", fmt="pi")
    try:
        assert c1.base_url != c2.base_url, "应为两个独立 sidecar 进程"
        session = f"ses_{uuid.uuid4().hex[:8]}"
        r1 = f"run_{uuid.uuid4().hex[:8]}"
        assert c1.dispatch(r1, f"att_{r1}", session).status_code == 202
        wait_for(lambda: run_view(c1, r1)["status"] == "running", timeout=10, what="run1 running")

        r2 = f"run_{uuid.uuid4().hex[:8]}"
        locked = c2.dispatch(r2, f"att_{r2}", session)
        assert locked.status_code == 409, locked.text
        assert locked.json()["error"]["code"] == "STALE_SESSION"

        assert c1.cancel(r1).status_code == 202
        evt = _settled(platform, r1)
        assert evt["runtimeStatus"] == "cancelled"
        wait_for(
            lambda: c2.dispatch(r2, f"att_{r2}", session).status_code == 202,
            timeout=10,
            what="跨副本锁释放后同一会话可再派",
        )
    finally:
        c1.close()
        c2.close()
