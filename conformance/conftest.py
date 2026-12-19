"""一致性套件的 pytest 装置。

每个用例都会拿到：

- ``platform`` —— 扮演平台的 HTTP 桩（接收 sidecar 回调）
- ``sidecar``  —— 被测 sidecar（**默认是 Rust 参考实现**；换实现用 ``FDE_SIDECAR_BIN`` 或改下面的 ``_sidecar_cmd()``）
- ``client``   —— 平台侧客户端

**换实现只改一个地方**：``_sidecar_cmd()``（或直接设 ``FDE_SIDECAR_BIN``）。套件本身不感知被测实现的语言与内部结构——
它只通过 HTTP 与被测实现交互。

环境变量：

- ``FDE_SIDECAR=python`` 退回 Python 参考实现（``stub_sidecar.py``）
- ``FDE_SIDECAR_BIN=<path>`` 指定别的可执行文件
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from typing import Any, Callable

import httpx
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from harness import ContractClient, PlatformStub  # noqa: E402

FAKE_AGENT = os.path.join(HERE, "fake_agent.py")
STUB_SIDECAR = os.path.join(HERE, "stub_sidecar.py")
RUST_ROOT = os.path.dirname(HERE)
RUST_BIN = os.path.join(
    RUST_ROOT, "target", "release", "agent-sidecar.exe" if os.name == "nt" else "agent-sidecar"
)


def _sidecar_cmd() -> list[str]:
    """被测 sidecar 的启动命令。

    默认用 **Rust 参考实现**（S2 的验收对象）；``FDE_SIDECAR=python`` 可退回 Python 参考实现，
    用来对比两者行为差异。
    """
    mode = os.environ.get("FDE_SIDECAR", "rust").lower()
    if mode == "python":
        return [sys.executable, STUB_SIDECAR]
    bin_path = os.environ.get("FDE_SIDECAR_BIN", RUST_BIN)
    if not os.path.exists(bin_path):
        pytest.fail(
            f"找不到 Rust sidecar 二进制：{bin_path}\n"
            f"请先构建：cargo build --release --manifest-path {os.path.join(RUST_ROOT, 'Cargo.toml')}\n"
            "（或设 FDE_SIDECAR=python 用 Python 参考实现跑）",
            pytrace=False,
        )
    return [bin_path]


@pytest.fixture
def platform():
    stub = PlatformStub().start()
    try:
        yield stub
    finally:
        stub.stop()


@pytest.fixture
def sidecar(platform, tmp_path):
    """起一个被测 sidecar；用例通过 ``sidecar.start(mode=..., fmt=...)`` 拿到客户端。"""

    class Launcher:
        def __init__(self) -> None:
            self.proc: subprocess.Popen | None = None
            self.base_url: str | None = None
            # 同一测试里可能起多个 sidecar（如跨副本会话锁用例），全部登记以便收尾
            self.procs: list[tuple[subprocess.Popen, str | None]] = []

        def start(
            self,
            mode: str = "normal",
            fmt: str = "pi",
            extra: list[str] | None = None,
            callback_token: str | None = None,
            tool_bridge: str | None = None,
            resume_args: list[str] | None = None,
            parser: str | None = None,
            auth_tokens: list[str] | None = None,
            callback_url: str | None = None,
            callback_ca_cert: str | None = None,
            skip_if_no_tls: bool = False,
            model_env: dict[str, str] | None = None,
            model_source: str | None = None,
            stream_coalesce_ms: int | None = None,
            stream_coalesce_max_bytes: int | None = None,
            delivery: str | None = None,
        ) -> ContractClient:
            args = [sys.executable, FAKE_AGENT, "--mode", mode, "--format", fmt] + (extra or [])
            platform_cfg: dict[str, Any] = {
                "callback_url": callback_url if callback_url is not None else platform.callback_url
            }
            if delivery is not None:
                platform_cfg["delivery"] = delivery
            if callback_token is not None:
                platform_cfg["callback_token"] = callback_token
            if callback_ca_cert is not None:
                platform_cfg["callback_ca_cert"] = callback_ca_cert
            if stream_coalesce_ms is not None:
                platform_cfg["stream_coalesce_ms"] = stream_coalesce_ms
            if stream_coalesce_max_bytes is not None:
                platform_cfg["stream_coalesce_max_bytes"] = stream_coalesce_max_bytes
            engine_cfg: dict[str, Any] = {"command": args, "parser": parser or fmt}
            if tool_bridge is not None:
                engine_cfg["tool_bridge"] = tool_bridge
            if resume_args is not None:
                engine_cfg["resume_args"] = resume_args
            if model_env is not None:
                engine_cfg["model_env"] = model_env
            if model_source is not None:
                engine_cfg["model_source"] = model_source
            cfg = {
                "platform": platform_cfg,
                "engines": {"fake": engine_cfg},
            }
            if auth_tokens is not None:
                cfg["auth"] = {"bearer_tokens": auth_tokens}
            cfg_path = tmp_path / f"engine-{mode}-{fmt}.json"
            cfg_path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")

            work_root = tmp_path / f"work-{mode}-{fmt}"
            work_root.mkdir(parents=True, exist_ok=True)

            cmd = _sidecar_cmd() + ["--config", str(cfg_path), "--work-root", str(work_root)]
            self.proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            # 从 stdout 读出监听地址
            assert self.proc.stdout is not None
            deadline = time.time() + 20
            url = ""
            while time.time() < deadline:
                line = self.proc.stdout.readline()
                if not line:
                    break
                if "listening on" in line:
                    url = line.split("listening on", 1)[1].strip()
                    break
            if not url and skip_if_no_tls:
                err = ""
                try:
                    if self.proc.stderr is not None:
                        err = self.proc.stderr.read() or ""
                except Exception:
                    pass
                pytest.skip(f"被测 sidecar 未启用 tls feature（启动失败）: {err.strip()[:200]}")
            assert url, "sidecar 未在 20s 内报告监听地址"
            self.base_url = url
            self.procs.append((self.proc, url))
            return ContractClient(url)

        def stop(self) -> None:
            for proc, base_url in self.procs:
                # 先用管理面优雅收掉还在跑的引擎，再结束 sidecar 本身
                if base_url:
                    try:
                        with httpx.Client(base_url=base_url, timeout=3) as c:
                            runs = c.get("/v1/admin/runs")
                            for item in runs.json().get("items", []):
                                run_id = item.get("runId")
                                if run_id:
                                    c.post(f"/v1/admin/runs/{run_id}/kill")
                    except Exception:
                        pass
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except Exception:
                        proc.kill()
            self.procs.clear()
            self.proc = None

    launcher = Launcher()
    try:
        yield launcher
    finally:
        launcher.stop()


@pytest.fixture
def client(sidecar):
    c = sidecar.start()
    try:
        yield c
    finally:
        c.close()


def pid_alive(pid: int | None) -> bool:
    """跨平台判断进程是否存活。

    **Windows 上不能用 ``os.kill(pid, 0)``**：CPython 在 Windows 上把除
    ``CTRL_C_EVENT`` / ``CTRL_BREAK_EVENT`` 外的任何信号都当作
    ``TerminateProcess`` 的退出码——也就是说 ``os.kill(pid, 0)`` 会**真的杀掉进程**
    并返回成功。必须走 Win32 API（fb_agent 在 Go 上踩过同一个坑）。
    """
    if not pid:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == STILL_ACTIVE
            return False
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError):
        return False
    except OSError:
        return False
    return True


def run_view(client: ContractClient, run_id: str) -> dict[str, Any]:
    resp = client.get_run(run_id)
    assert resp.status_code == 200, resp.text
    return resp.json()
