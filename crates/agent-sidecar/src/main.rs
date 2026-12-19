//! agent-sidecar 二进制入口。
//!
//! ```text
//! agent-sidecar --config <path> [--host 127.0.0.1] [--port 0] [--work-root <dir>]
//! ```
//!
//! 启动时打印 `sidecar listening on http://host:port`（与一致性套件的启动器约定一致）。
//!
//! **无状态**：业务状态在平台侧；sidecar 只持有执行中的进程与易失租约。
//! 退出时先杀光所有 run（不变式），再关闭 HTTP。

use std::sync::Arc;

use agent_sidecar_server::{router, Sidecar, SidecarOptions};
use tokio::net::TcpListener;

#[derive(Debug)]
struct Args {
    config: String,
    host: String,
    port: u16,
    work_root: String,
    gc_older_than_hours: Option<u64>,
}

fn parse_args() -> Result<Args, String> {
    let mut config = None;
    let mut host = String::from("127.0.0.1");
    let mut port: u16 = 0;
    let mut work_root = None;
    let mut gc_older_than_hours: Option<u64> = None;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" => config = Some(it.next().ok_or("--config 缺参数")?),
            "--host" => host = it.next().ok_or("--host 缺参数")?,
            "--port" => {
                port = it
                    .next()
                    .ok_or("--port 缺参数")?
                    .parse()
                    .map_err(|_| "--port 非法")?
            }
            "--work-root" => work_root = Some(it.next().ok_or("--work-root 缺参数")?),
            "--gc-older-than-hours" => {
                gc_older_than_hours = Some(
                    it.next()
                        .ok_or("--gc-older-than-hours 缺参数")?
                        .parse()
                        .map_err(|_| "--gc-older-than-hours 非法")?,
                )
            }
            other => return Err(format!("未知参数: {other}")),
        }
    }
    Ok(Args {
        config: config.ok_or("必须提供 --config")?,
        host,
        port,
        work_root: work_root.unwrap_or_else(|| {
            std::env::temp_dir()
                .join("agent-sidecar-work")
                .to_string_lossy()
                .into_owned()
        }),
        gc_older_than_hours,
    })
}

#[tokio::main]
async fn main() {
    // 隐藏子命令：作为引擎的 MCP stdio server 运行（由 tool_bridge=mcp 生成的 mcp.json 拉起）
    if std::env::args().nth(1).as_deref() == Some("mcp-bridge") {
        let code = agent_sidecar_server::mcp_bridge::run_mcp_bridge().await;
        std::process::exit(code);
    }
    // 结构化日志：默认只输出本 sidecar 的 info+（写 stderr）；可用 RUST_LOG 覆盖。
    // 不记录事件正文 / 令牌 / instruction，避免泄漏模型输出与凭据。
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new("agent_sidecar_server=info,agent_sidecar=info,warn")
    });
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("[agent-sidecar] 参数错误: {e}");
            std::process::exit(2);
        }
    };

    let options = SidecarOptions {
        config_path: args.config.clone(),
        port: args.port,
        work_root: std::path::PathBuf::from(&args.work_root),
    };
    let sidecar = match Sidecar::new(&options) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("[agent-sidecar] 启动失败: {e}");
            std::process::exit(2);
        }
    };

    // 崩溃后遗留的孤儿进程：启动时扫描回收
    let reaped = sidecar.work_root.reap_orphans();
    if !reaped.is_empty() {
        eprintln!("[agent-sidecar] 回收上次崩溃遗留的孤儿进程: {reaped:?}");
    }
    // 可选：启动时清理超过阈值的工作目录（默认关闭，避免误删会话历史）
    if let Some(hours) = args.gc_older_than_hours {
        let removed = sidecar
            .work_root
            .gc_older_than(std::time::Duration::from_secs(hours.saturating_mul(3600)));
        if !removed.is_empty() {
            eprintln!(
                "[agent-sidecar] 清理过期工作目录 {} 个: {removed:?}",
                removed.len()
            );
        }
    }

    let app = router(sidecar.clone());
    // 默认只绑本机；容器 / K8s 部署用 `--host 0.0.0.0`。
    let listener = match TcpListener::bind((args.host.as_str(), options.port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[agent-sidecar] 监听失败: {e}");
            std::process::exit(2);
        }
    };
    let addr = listener.local_addr().unwrap();
    println!("sidecar listening on http://{}", addr);
    use std::io::Write;
    let _ = std::io::stdout().flush();

    let server = axum::serve(listener, app);

    // 退出时杀光所有 run —— P0 不变式。
    //
    // Linux 上停止进程的标准方式是 SIGTERM，而它的**默认动作是立刻终止进程**：
    // `axum::serve` 永远不会返回，下面的 kill_all 也就永远不会执行——
    // 由 sidecar 拉起的 agent 进程会变成孤儿继续运行（白烧 token，工作目录也不释放）。
    // 所以必须显式接住信号，走同一条「先杀光 run、再退出」的路径。
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("注册 SIGTERM 处理器失败");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                eprintln!("[agent-sidecar] 收到 Ctrl+C：杀光所有 run 后退出");
            }
            _ = sigterm.recv() => {
                eprintln!("[agent-sidecar] 收到 SIGTERM：杀光所有 run 后退出");
            }
            res = server => {
                res.expect("HTTP 服务异常退出");
            }
        }
    }

    #[cfg(not(unix))]
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                eprintln!("[agent-sidecar] 收到 Ctrl+C：杀光所有 run 后退出");
            }
            res = server => {
                res.expect("HTTP 服务异常退出");
            }
        }
    }

    // 所有退出路径（正常结束 / Ctrl+C / SIGTERM）统一杀光所有 run
    sidecar.kill_all().await;
}

/// 供集成测试使用：暴露内部符号，避免 dead_code 警告。
#[allow(dead_code)]
fn _unused(_: &agent_sidecar_contracts::ProtocolError) {}
