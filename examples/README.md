# 示例配置

- `config.multi-engine.json`：多引擎 + `{{instruction}}` 占位符 + `generic` parser 的最小配置。
  - 占位符：`{{instruction}}`、`{{input}}`、`{{stepRunId}}`、`{{sessionId}}`；
  - 如果不想用占位符，可加 `"instruction_arg": true` 把 instruction 追加为最后一个 argv（适合 `codex exec --json <prompt>` 这类引擎）；
  - 引擎还可用环境变量 `AGENT_SIDECAR_INSTRUCTION`、`AGENT_SIDECAR_INPUT`、`AGENT_SIDECAR_STEP_ID`、`AGENT_SIDECAR_STAGE_ID`、`AGENT_SIDECAR_SESSION_ID` 读取当前步骤上下文；
  - 默认 `stdin` 为 `null`（避免 `pi -p` 等待 stdin EOF 挂起）。
- `config.auth.json`：可选控制面鉴权（Bearer token）；配置后除 `/healthz` 外 `/v1/*` 需要
  `Authorization: Bearer <token>`，请限制配置文件权限（0600）并不会把 token 写入日志。
- HTTPS 回调：默认构建只支持 `http://`；需要生产 HTTPS 时使用
  `cargo build --release --features tls`（启用 `ureq` + `rustls` 可选依赖）。
