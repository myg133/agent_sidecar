//! 进程生命周期：工作目录隔离、优雅退出时杀光所有 run、崩溃后的孤儿回收。
//!
//! 三条不变式（源自 fb_agent 生产化清单 P0/P1）：
//!
//! 1. **退出时杀光所有 run** —— 收到 SIGTERM 后若只关 HTTP 不碰 run，由 sidecar 拉起的
//!    agent 进程会变成孤儿继续运行（白烧 token，工作目录也不释放）。
//! 2. **崩溃后清理孤儿** —— SIGKILL / OOM / 断电时 shutdown 不执行；靠 run 目录里的
//!    `run.json` 在下次启动时扫描回收。
//! 3. **宁可多杀一个已退出的 PID，不可漏掉真孤儿**。

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// 落在 run 工作目录里的存活记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub pid: u32,
    pub run_id: String,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub engine: Option<String>,
}

/// 工作目录根：每个 run 一个独立子目录。
#[derive(Debug, Clone)]
pub struct WorkRoot {
    root: PathBuf,
}

impl WorkRoot {
    pub fn new(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// 为一次执行准备隔离的工作目录。
    pub fn prepare(&self, run_id: &str) -> std::io::Result<PathBuf> {
        let dir = self.root.join(run_id);
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    /// 写入存活记录。
    pub fn write_record(&self, dir: &Path, record: &RunRecord) -> std::io::Result<()> {
        fs::write(dir.join("run.json"), serde_json::to_vec_pretty(record)?)
    }

    /// 删除存活记录（正常退出）。
    pub fn clear_record(&self, dir: &Path) {
        let _ = fs::remove_file(dir.join("run.json"));
    }

    /// 扫描并回收孤儿：返回被回收的 PID 列表。
    ///
    /// **安全原则**：宁可多杀一个已退出的 PID（无副作用），不可漏掉真正在跑的孤儿。
    pub fn reap_orphans(&self) -> Vec<u32> {
        let mut reaped = Vec::new();
        let Ok(entries) = fs::read_dir(&self.root) else {
            return reaped;
        };
        for entry in entries.flatten() {
            let path = entry.path().join("run.json");
            let Ok(raw) = fs::read(&path) else { continue };
            let Ok(record) = serde_json::from_slice::<RunRecord>(&raw) else {
                // 记录损坏：宁可删掉也不要留着
                let _ = fs::remove_file(&path);
                continue;
            };
            if process_alive(record.pid) {
                terminate(record.pid);
                reaped.push(record.pid);
            }
            let _ = fs::remove_file(&path);
        }
        reaped
    }
}

/// 进程是否存活。
///
/// **Windows 上不能用 `kill(pid, 0)` 之类的信号探测**——必须走 Win32 API
/// （`OpenProcess` + `GetExitCodeProcess`）。这是 fb_agent 在 Go 上踩过的同一个坑。
pub fn process_alive(pid: u32) -> bool {
    // pid 0 不是真实进程。Unix 上 `kill(0, sig)` 是**进程组操作**（0 = 调用方所在
    // 进程组）：拿它做探测会把「自己还活着」误判成 true；拿它做终止会**误杀整个
    // 进程组**（连 sidecar 自己一起）。这里直接挡在平台分支之前。
    if pid == 0 {
        return false;
    }
    #[cfg(windows)]
    {
        const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
        const STILL_ACTIVE: u32 = 259;
        #[link(name = "kernel32")]
        extern "system" {
            fn OpenProcess(access: u32, inherit: i32, pid: u32) -> isize;
            fn GetExitCodeProcess(handle: isize, code: *mut u32) -> i32;
            fn CloseHandle(handle: isize) -> i32;
        }
        unsafe {
            let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if handle == 0 {
                return false;
            }
            let mut code: u32 = 0;
            let ok = GetExitCodeProcess(handle, &mut code) != 0;
            CloseHandle(handle);
            ok && code == STILL_ACTIVE
        }
    }
    #[cfg(unix)]
    {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        // signal 0 只做存在性检查；EPERM 说明进程存在但无权限 → 视为存活
        unsafe {
            kill(pid as i32, 0) == 0 || std::io::Error::last_os_error().raw_os_error() == Some(1)
        }
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = pid;
        false
    }
}

/// 终止进程。
pub fn terminate(pid: u32) {
    // 同 process_alive：pid 0 是进程组语义，绝不能发信号过去。
    if pid == 0 {
        return;
    }
    #[cfg(windows)]
    {
        const PROCESS_TERMINATE: u32 = 0x0001;
        #[link(name = "kernel32")]
        extern "system" {
            fn OpenProcess(access: u32, inherit: i32, pid: u32) -> isize;
            fn TerminateProcess(handle: isize, code: u32) -> i32;
            fn CloseHandle(handle: isize) -> i32;
        }
        unsafe {
            let handle = OpenProcess(PROCESS_TERMINATE, 0, pid);
            if handle == 0 {
                return;
            }
            TerminateProcess(handle, 1);
            CloseHandle(handle);
        }
    }
    #[cfg(unix)]
    {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        const SIGTERM: i32 = 15;
        const SIGKILL: i32 = 9;
        unsafe {
            kill(pid as i32, SIGTERM);
            kill(pid as i32, SIGKILL);
        }
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = pid;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_root_isolates_runs() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let a = root.prepare("run_a").unwrap();
        let b = root.prepare("run_b").unwrap();
        assert_ne!(a, b);
        assert!(a.is_dir() && b.is_dir());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn record_roundtrip_and_clear() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-rec-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_x").unwrap();
        let rec = RunRecord {
            pid: 1234,
            run_id: "run_x".into(),
            session_id: None,
            engine: None,
        };
        root.write_record(&dir, &rec).unwrap();
        let raw = fs::read(dir.join("run.json")).unwrap();
        let back: RunRecord = serde_json::from_slice(&raw).unwrap();
        assert_eq!(back.pid, 1234);
        root.clear_record(&dir);
        assert!(!dir.join("run.json").exists());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn dead_pid_is_not_alive() {
        assert!(!process_alive(0));
    }

    #[test]
    fn reap_kills_a_live_orphan() {
        // 起一个真实的长驻进程，模拟「sidecar 崩了但引擎还活着」
        #[cfg(windows)]
        let mut child = std::process::Command::new("cmd")
            .args(["/C", "ping -n 60 127.0.0.1 > NUL"])
            .spawn()
            .expect("spawn");
        #[cfg(unix)]
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("spawn");
        let pid = child.id();
        assert!(process_alive(pid), "子进程应存活");

        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-live-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_orphan").unwrap();
        root.write_record(
            &dir,
            &RunRecord {
                pid,
                run_id: "run_orphan".into(),
                session_id: None,
                engine: None,
            },
        )
        .unwrap();

        let reaped = root.reap_orphans();
        assert_eq!(reaped, vec![pid], "应回收该孤儿进程");
        // 回收后进程不再存活。**Unix 上必须先 wait() 回收僵尸**——没被 wait 的
        // 僵尸仍在进程表里，kill(pid, 0) 依然返回成功，直接轮询会误判「还活着」。
        let _ = child.wait();
        let mut gone = false;
        for _ in 0..50 {
            if !process_alive(pid) {
                gone = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(gone, "孤儿进程未被终止");
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn reap_skips_dead_pids() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-reap-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_dead").unwrap();
        root.write_record(
            &dir,
            &RunRecord {
                pid: 0,
                run_id: "run_dead".into(),
                session_id: None,
                engine: None,
            },
        )
        .unwrap();
        assert!(root.reap_orphans().is_empty());
        let _ = fs::remove_dir_all(&tmp);
    }
}
