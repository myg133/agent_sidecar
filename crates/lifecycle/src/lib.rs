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
    /// 进程启动标记（Linux: /proc/<pid>/stat 的 starttime）：用于防 PID 复用误杀。
    #[serde(default)]
    pub start_marker: Option<u64>,
}

/// 进程启动标记：同 PID 不同次启动取值不同。
///
/// Linux 从 `/proc/<pid>/stat` 的第 22 个字段（starttime，单位 clock tick）读取；
/// 其它平台返回 None（退化为只按 PID 判断——见 `reap_orphans` 的说明）。
pub fn process_start_marker(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // comm 字段可能含空格/括号：从最后一个 ')' 之后开始数；之后第一个字段是 field 3 (state)。
        let idx = raw.rfind(')')?;
        let rest = raw.get(idx + 2..)?;
        // starttime 是 field 22 → rest 里的第 20 个 token（0-based 19）
        rest.split_whitespace().nth(19)?.parse::<u64>().ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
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

    /// 清理超过给定年龄的工作目录（可选运维能力，默认不启用）。
    ///
    /// 有 `run.json` 的目录跳过（可能仍有进程在跑，交给 `reap_orphans` 先处理）。
    /// 返回被删除的目录名列表。
    pub fn gc_older_than(&self, max_age: std::time::Duration) -> Vec<String> {
        let mut removed = Vec::new();
        let now = std::time::SystemTime::now();
        let Ok(entries) = fs::read_dir(&self.root) else {
            return removed;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Ok(meta) = fs::metadata(&path) else {
                continue;
            };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            let age = now.duration_since(modified).unwrap_or_default();
            if age >= max_age
                && !path.join("run.json").exists()
                && fs::remove_dir_all(&path).is_ok()
            {
                removed.push(
                    path.file_name()
                        .map(|s| s.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                );
            }
        }
        removed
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
                // PID 复用防护：若记录带启动标记且当前进程标记不同 → 不是原来的孤儿，跳过
                let reused = match (record.start_marker, process_start_marker(record.pid)) {
                    (Some(expected), Some(actual)) => expected != actual,
                    // 无标记（非 Linux）或读不到当前标记 → 保持旧原则（宁可多杀也不漏）
                    _ => false,
                };
                if !reused {
                    terminate(record.pid);
                    reaped.push(record.pid);
                }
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
            start_marker: None,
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
                start_marker: None,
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

    #[cfg(target_os = "linux")]
    #[test]
    fn reap_skips_reused_pid_when_start_marker_mismatches() {
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("spawn");
        let pid = child.id();
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-reuse-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_reuse").unwrap();

        let actual = process_start_marker(pid).expect("Linux 应能读到 /proc 启动标记");
        // 启动标记不匹配 = PID 被复用：绝不误杀无关进程
        root.write_record(
            &dir,
            &RunRecord {
                pid,
                run_id: "run_reuse".into(),
                session_id: None,
                engine: None,
                start_marker: Some(actual.wrapping_add(12_345)),
            },
        )
        .unwrap();
        assert!(
            root.reap_orphans().is_empty(),
            "PID 复用（标记不匹配）不该回收"
        );
        assert!(process_alive(pid), "无关进程必须仍存活");

        // 标记匹配 → 正常回收
        root.write_record(
            &dir,
            &RunRecord {
                pid,
                run_id: "run_reuse".into(),
                session_id: None,
                engine: None,
                start_marker: Some(actual),
            },
        )
        .unwrap();
        assert_eq!(root.reap_orphans(), vec![pid]);
        let _ = child.wait();
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn gc_removes_old_dirs_but_skips_active_records() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-gc-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let stale = root.prepare("run_stale").unwrap();
        let active = root.prepare("run_active").unwrap();
        root.write_record(
            &active,
            &RunRecord {
                pid: 0,
                run_id: "run_active".into(),
                session_id: None,
                engine: None,
                start_marker: None,
            },
        )
        .unwrap();
        fs::write(stale.join("output.txt"), "old").unwrap();
        let removed = root.gc_older_than(std::time::Duration::from_secs(0));
        assert_eq!(removed, vec!["run_stale".to_string()]);
        assert!(!stale.exists(), "过期且无 run.json 的目录应被清理");
        assert!(active.exists(), "带 run.json 的目录必须跳过");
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
                start_marker: None,
            },
        )
        .unwrap();
        assert!(root.reap_orphans().is_empty());
        let _ = fs::remove_dir_all(&tmp);
    }
}
