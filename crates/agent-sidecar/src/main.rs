//! agent-sidecar 二进制入口。
//!
//! ```text
//! agent-sidecar --config <path> [--port 0] [--work-root <dir>]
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
    port: u16,
    work_root: String,
}

fn parse_args() -> Result<Args, String> {
    let mut config = None;
    let mut port: u16 = 0;
    let mut work_root = None;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" => config = Some(it.next().ok_or("--config 缺参数")?),
            "--port" => {
                port = it
                    .next()
                    .ok_or("--port 缺参数")?
                    .parse()
                    .map_err(|_| "--port 非法")?
            }
            "--work-root" => work_root = Some(it.next().ok_or("--work-root 缺参数")?),
            other => return Err(format!("未知参数: {other}")),
        }
    }
    Ok(Args {
        config: config.ok_or("必须提供 --config")?,
        port,
        work_root: work_root.unwrap_or_else(|| {
            std::env::temp_dir()
                .join("agent-sidecar-work")
                .to_string_lossy()
                .into_owned()
        }),
    })
}

#[tokio::main]
async fn main() {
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

    let app = router(sidecar.clone());
    let listener = match TcpListener::bind(("127.0.0.1", options.port)).await {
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

    axum::serve(listener, app).await.expect("HTTP 服务异常退出");

    // 正常退出路径：杀光所有 run
    sidecar.kill_all().await;
}

/// 供集成测试使用：暴露内部符号，避免 dead_code 警告。
#[allow(dead_code)]
fn _unused(_: &agent_sidecar_contracts::ProtocolError) {}
