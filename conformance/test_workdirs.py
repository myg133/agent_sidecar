"""目录三块分离：sessions/（会话）与 runs/<runId>/{code,artifacts}（code / 产物）。

引擎 cwd 必须指向 code 目录；三个目录通过环境变量暴露：
AGENT_SIDECAR_CODE_DIR / AGENT_SIDECAR_ARTIFACT_DIR / AGENT_SIDECAR_SESSION_DIR。
同 session 跨 run 复用 session 目录；code / artifacts 按 run 隔离。
"""

from __future__ import annotations

import os
import uuid


def _output(platform, run_id, timeout=20):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    done = [m for m in msgs if m.get("kind") == "step_completed" and m.get("runId") == run_id]
    assert done, "缺少 step_completed"
    return done[0].get("output") or {}


def test_dirs_are_separated_and_session_shared_across_runs(sidecar, platform):
    client = sidecar.start(mode="normal", fmt="pi", extra=["--dirs-probe"])
    try:
        session = f"ses_{uuid.uuid4().hex[:8]}"
        r1 = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(r1, f"att_{r1}", session).status_code == 202
        d1 = _output(platform, r1).get("dirs") or {}
        assert d1.get("codeDir") and d1.get("artifactDir") and d1.get("sessionDir"), d1
        assert d1["cwd"] == d1["codeDir"], f"引擎 cwd 必须指向 code 目录：{d1}"
        assert d1["codeDir"] != d1["artifactDir"]
        assert d1["codeDir"] != d1["sessionDir"]
        assert d1["artifactDir"] != d1["sessionDir"]
        for key in ("codeDir", "artifactDir", "sessionDir"):
            assert os.path.isdir(d1[key]), f"{key} 不存在: {d1[key]}"

        r2 = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(r2, f"att_{r2}", session).status_code == 202
        d2 = _output(platform, r2).get("dirs") or {}
        assert d2["sessionDir"] == d1["sessionDir"], "同会话跨 run 应复用同一会话目录"
        assert d2["codeDir"] != d1["codeDir"], "code 目录应按 run 隔离"
        assert d2["artifactDir"] != d1["artifactDir"], "产物目录应按 run 隔离"
    finally:
        client.close()
