"""模型配置两种来源模式的兼容性：

- `platform`：企业集中管理，平台在 `runtime.modelId/baseUrl/modelToken` 实时下发，
  sidecar 按引擎 `model_env` 或 `{{modelId}}`/`{{baseUrl}}` 占位符注入引擎；
  令牌只进环境变量（不提供 argv 占位符、不进日志/回调负载）。
- `engine`：引擎 CLI 自带模型配置，sidecar 不注入任何 runtime 模型字段（v1 行为）。

能力面 `Capabilities.engines[].modelSource` 如实自描述当前模式。
"""

from __future__ import annotations

import hashlib
import json
import uuid

from harness import wait_for


def _out(platform, run_id, timeout=20):
    msgs = platform.wait_for(
        lambda ms: any(m.get("kind") == "settled" and m.get("runId") == run_id for m in ms),
        timeout=timeout,
    )
    done = [m for m in msgs if m.get("kind") == "step_completed" and m.get("runId") == run_id]
    assert done, "缺少 step_completed"
    return done[0].get("output") or {}


def _fp(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]


def test_platform_model_source_injects_env_and_token_stays_secret(sidecar, platform):
    """platform 模式：runtime 模型字段按 model_env 注入引擎环境；令牌不落事件/视图，只以指纹验证。"""
    token = f"tok_{uuid.uuid4().hex}"
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        extra=["--probe-env", "M_MODEL,M_BASE_URL,M_API_KEY"],
        model_env={"model": "M_MODEL", "base_url": "M_BASE_URL", "token": "M_API_KEY"},
    )
    try:
        caps = client.capabilities().json()
        eng = [e for e in caps["engines"] if e["name"] == "fake"][0]
        assert eng.get("modelSource") == "platform", eng

        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": "2099-01-01T00:00:00Z",
            "modelId": "gpt-x",
            "baseUrl": "https://gw.example/v1",
            "modelToken": token,
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        env = (_out(platform, run_id).get("env")) or {}
        assert env.get("M_MODEL") == _fp("gpt-x"), env
        assert env.get("M_BASE_URL") == _fp("https://gw.example/v1"), env
        assert env.get("M_API_KEY") == _fp(token), "modelToken 必须注入引擎环境（指纹匹配）"

        # 令牌不得出现在回调负载与 RunView
        messages_dump = json.dumps(platform.messages, ensure_ascii=False)
        assert token not in messages_dump, "modelToken 泄漏进回调事件"
        assert token not in client.get_run(run_id).text, "modelToken 泄漏进 RunView"
    finally:
        client.close()


def test_engine_model_source_ignores_runtime_model_fields(sidecar, platform):
    """engine 模式（未配 model_env/占位符）：平台即使下发模型字段也不注入，引擎用自配模型。"""
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        extra=["--probe-env", "M_MODEL,M_BASE_URL,M_API_KEY"],
    )
    try:
        caps = client.capabilities().json()
        eng = [e for e in caps["engines"] if e["name"] == "fake"][0]
        assert eng.get("modelSource") == "engine", eng

        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": "2099-01-01T00:00:00Z",
            "modelId": "gpt-x",
            "baseUrl": "https://gw.example/v1",
            "modelToken": "tok_should_be_ignored",
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        env = (_out(platform, run_id).get("env")) or {}
        assert env == {"M_MODEL": None, "M_BASE_URL": None, "M_API_KEY": None}, (
            f"engine 自配模式不应注入平台模型字段: {env}"
        )
    finally:
        client.close()


def test_model_argv_placeholders_in_platform_mode(sidecar, platform):
    """命令里出现 {{modelId}}/{{baseUrl}} 即推断为 platform 模式并渲染到 argv。"""
    client = sidecar.start(
        mode="normal",
        fmt="pi",
        extra=["--probe-argv", "--model", "{{modelId}}", "--base-url", "{{baseUrl}}"],
    )
    try:
        caps = client.capabilities().json()
        eng = [e for e in caps["engines"] if e["name"] == "fake"][0]
        assert eng.get("modelSource") == "platform", eng

        run_id = f"run_{uuid.uuid4().hex[:8]}"
        runtime = {
            "engine": "fake",
            "budgetSeconds": 30,
            "heartbeatIntervalSeconds": 5,
            "deadlineAt": "2099-01-01T00:00:00Z",
            "modelId": "gpt-x",
            "baseUrl": "https://gw.example/v1",
        }
        assert client.dispatch(run_id, f"att_{run_id}", f"ses_{run_id}", runtime=runtime).status_code == 202
        argv = (_out(platform, run_id).get("argv")) or []
        assert "gpt-x" in argv and "https://gw.example/v1" in argv, argv
        assert not any("{{modelId}}" in a or "{{baseUrl}}" in a for a in argv), argv
    finally:
        client.close()
