"""HTTPS 回调：启用 tls feature + `platform.callback_ca_cert`（私有 CA）时真实 TLS 回调可用。

需要：
- 被测 sidecar 启用 tls（Rust：`cargo build --release --features tls`；Python 参考实现内置 ssl 支持）；
- `openssl` 生成一次性测试 CA 与服务器证书（SAN=IP:127.0.0.1）。
不满足时自动 skip。
"""

from __future__ import annotations

import shutil
import ssl
import subprocess
import uuid

import pytest

from harness import PlatformStub


def _run(cmd: list[str]) -> None:
    subprocess.run(cmd, check=True, capture_output=True)


@pytest.fixture
def tls_platform(tmp_path):
    openssl = shutil.which("openssl")
    if not openssl:
        pytest.skip("需要 openssl 生成测试证书")
    ca_key = tmp_path / "ca.key"
    ca_crt = tmp_path / "ca.crt"
    srv_key = tmp_path / "srv.key"
    srv_csr = tmp_path / "srv.csr"
    srv_crt = tmp_path / "srv.crt"
    ext = tmp_path / "ext.cnf"
    _run([
        openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(ca_key), "-out", str(ca_crt), "-days", "2",
        "-subj", "/CN=sidecar-test-ca",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-addext", "subjectKeyIdentifier=hash",
    ])
    _run([
        openssl, "req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(srv_key), "-out", str(srv_csr), "-subj", "/CN=127.0.0.1",
    ])
    ext.write_text(
        "subjectAltName=IP:127.0.0.1\n"
        "basicConstraints=CA:FALSE\n"
        "keyUsage=digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectKeyIdentifier=hash\n"
        "authorityKeyIdentifier=keyid,issuer\n",
        encoding="utf-8",
    )
    _run([
        openssl, "x509", "-req", "-in", str(srv_csr), "-CA", str(ca_crt),
        "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(srv_crt),
        "-days", "2", "-extfile", str(ext),
    ])
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(srv_crt), str(srv_key))
    stub = PlatformStub()
    stub._server.socket = ctx.wrap_socket(stub._server.socket, server_side=True)
    stub.start()
    try:
        yield stub, str(ca_crt)
    finally:
        stub.stop()


def test_https_callback_with_private_ca(sidecar, tls_platform):
    """HTTPS 回调：配置私有 CA 后，全部事件经真实 TLS 送达并拿到回执。"""
    stub, ca_cert = tls_platform
    https_url = stub.callback_url.replace("http://", "https://", 1)
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        callback_url=https_url,
        callback_ca_cert=ca_cert,
        skip_if_no_tls=True,
    )
    try:
        run_id = f"run_{uuid.uuid4().hex[:8]}"
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}").status_code == 202
        msgs = stub.wait_for(
            lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
            timeout=25,
        )
        evt = [m for m in msgs if m.get("kind") == "settled" and m.get("runId") == run_id][0]
        assert evt["runtimeStatus"] == "completed"
        assert stub.of_kind("step_completed", run_id), "HTTPS 回调未送达 step_completed"
        assert stub.of_kind("tool_call", run_id) == []  # 正常 pi 流程无工具调用
    finally:
        client.close()
