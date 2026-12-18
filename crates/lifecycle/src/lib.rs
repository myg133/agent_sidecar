//! 进程生命周期：工作目录隔离、优雅退出时杀光所有 run、崩溃后的孤儿回收。
//!
//! 三条不变式（源自 fb_agent 生产化清单 P0/P1）：
//!
//! 1. **退出时杀光所有 run** —— 收到 SIGTERM 后若只关 HTTP 不碰 run，由 sidecar 拉起的
//!    agent 进程会变成孤儿继续运行（白烧 token，工作目录也不释放）。
//! 2. **崩溃后清理孤儿** —— SIGKILL / OOM / 断电时 shutdown 不执行；靠 run 目录里的
//!    `run.json` 在下次启动时扫描回收。
//! 3. **宁可多杀一个已退出的 PID，不可漏掉真孤儿**。

use std::fs::{self, File, OpenOptions};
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

/// 会话目录里的历史记录（`session.json`）：最近一次已上报的引擎会话绑定。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionRecord {
    #[serde(rename = "agentSessionId", default)]
    pub agent_session_id: Option<String>,
    #[serde(rename = "runId", default)]
    pub run_id: Option<String>,
    #[serde(rename = "attemptId", default)]
    pub attempt_id: Option<String>,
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

/// 会话锁（跨进程共享文件锁）：同一 `sessionId` 同时只允许一个活跃 attempt。
///
/// 由操作系统文件锁实现——进程崩溃/被杀时锁随文件描述符关闭自动释放，不会留下死锁。
/// `Drop` 时释放。锁文件位于 `<work_root>/.session_locks/<hex(sessionId)>.lock`，
/// 文件名用 hex 编码，避免会话 id 中的特殊字符造成路径穿越。
pub struct SessionLock {
    file: File,
}

impl Drop for SessionLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            extern "C" {
                fn flock(fd: i32, op: i32) -> i32;
            }
            const LOCK_UN: i32 = 8;
            unsafe {
                let _ = flock(self.file.as_raw_fd(), LOCK_UN);
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            #[repr(C)]
            struct Overlapped {
                internal: usize,
                internal_high: usize,
                offset: u32,
                offset_high: u32,
                h_event: isize,
            }
            #[link(name = "kernel32")]
            extern "system" {
                fn UnlockFileEx(
                    handle: isize,
                    reserved: u32,
                    bytes_low: u32,
                    bytes_high: u32,
                    ov: *mut Overlapped,
                ) -> i32;
            }
            let mut ov = Overlapped {
                internal: 0,
                internal_high: 0,
                offset: 0,
                offset_high: 0,
                h_event: 0,
            };
            unsafe {
                let _ = UnlockFileEx(self.file.as_raw_handle() as isize, 0, 1, 0, &mut ov);
            }
        }
    }
}

/// 一次 run 的目录布局：`runs/<runId>/` 下分开 `code/`（引擎 cwd）与 `artifacts/`（产物）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDirs {
    /// run 根目录（`runs/<runId>/`，run.json 存放处）
    pub run_dir: PathBuf,
    /// 引擎工作目录（cwd）：code 与临时文件
    pub code_dir: PathBuf,
    /// 产物目录：引擎交付的产物/输出
    pub artifact_dir: PathBuf,
}

/// 把任意 id 编成安全目录名（字母数字、`_`、`-` 保留，其余按 %XX 编码）。
///
/// 防路径穿越（`..`、`/`、`\\` 都会被编码）；同一 id 映射稳定、可逆、无碰撞。
pub fn safe_name(id: &str) -> String {
    let mut out = String::new();
    for b in id.bytes() {
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.is_empty() {
        out.push_str("%00");
    }
    out
}

/// 尝试对文件加非阻塞独占锁：`Ok(true)` 成功，`Ok(false)` 已被他人持有。
#[cfg(unix)]
fn try_exclusive_lock(file: &File) -> std::io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    extern "C" {
        fn flock(fd: i32, op: i32) -> i32;
    }
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;
    let rc = unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) };
    if rc == 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    // EWOULDBLOCK / EAGAIN：锁被他人持有（Linux=11, macOS/BSD=35）
    if matches!(err.raw_os_error(), Some(11) | Some(35)) {
        Ok(false)
    } else {
        Err(err)
    }
}

#[cfg(windows)]
fn try_exclusive_lock(file: &File) -> std::io::Result<bool> {
    use std::os::windows::io::AsRawHandle;
    const LOCKFILE_FAIL_IMMEDIATELY: u32 = 0x1;
    const LOCKFILE_EXCLUSIVE_LOCK: u32 = 0x2;
    const ERROR_LOCK_VIOLATION: i32 = 33;
    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        h_event: isize,
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn LockFileEx(
            handle: isize,
            flags: u32,
            reserved: u32,
            bytes_low: u32,
            bytes_high: u32,
            ov: *mut Overlapped,
        ) -> i32;
    }
    let mut ov = Overlapped {
        internal: 0,
        internal_high: 0,
        offset: 0,
        offset_high: 0,
        h_event: 0,
    };
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as isize,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut ov,
        )
    };
    if ok != 0 {
        return Ok(true);
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION) {
        Ok(false)
    } else {
        Err(err)
    }
}

#[cfg(not(any(unix, windows)))]
fn try_exclusive_lock(_file: &File) -> std::io::Result<bool> {
    Ok(false)
}

/// 工作目录根：三块分离——`sessions/`（会话）、`runs/`（每次 run 的 code/artifacts）、
/// `.session_locks/`（跨副本会话锁）。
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

    /// 会话目录根（共享 POSIX 存储上跨 run / 跨副本复用）。
    pub fn sessions_root(&self) -> PathBuf {
        self.root.join("sessions")
    }

    /// 运行目录根（每次 run 一个子目录）。
    pub fn runs_root(&self) -> PathBuf {
        self.root.join("runs")
    }

    /// 某会话的会话目录（`sessions/<safe(sessionId)>`），不存在则创建。
    pub fn ensure_session_dir(&self, session_id: &str) -> std::io::Result<PathBuf> {
        let dir = self.sessions_root().join(safe_name(session_id));
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    /// 为一次执行准备隔离的运行目录：`runs/<runId>/{code,artifacts}`。
    pub fn prepare(&self, run_id: &str) -> std::io::Result<RunDirs> {
        let run_dir = self.runs_root().join(safe_name(run_id));
        let code_dir = run_dir.join("code");
        let artifact_dir = run_dir.join("artifacts");
        fs::create_dir_all(&code_dir)?;
        fs::create_dir_all(&artifact_dir)?;
        Ok(RunDirs {
            run_dir,
            code_dir,
            artifact_dir,
        })
    }

    /// 会话锁文件路径（sessionId 安全编码，避免路径穿越）。
    fn session_lock_path(&self, session_id: &str) -> PathBuf {
        self.root
            .join(".session_locks")
            .join(format!("{}.lock", safe_name(session_id)))
    }

    /// 尝试获取会话锁。`Ok(None)` = 锁被其它进程/尝试持有；`Ok(Some(lock))` = 已持有。
    ///
    /// 共享 POSIX 存储（如 JuiceFS）上跨副本互斥；进程退出时由 OS 自动释放。
    pub fn acquire_session_lock(&self, session_id: &str) -> std::io::Result<Option<SessionLock>> {
        let path = self.session_lock_path(session_id);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        if try_exclusive_lock(&file)? {
            Ok(Some(SessionLock { file }))
        } else {
            Ok(None)
        }
    }

    /// 写入存活记录。
    pub fn write_record(&self, dir: &Path, record: &RunRecord) -> std::io::Result<()> {
        fs::write(dir.join("run.json"), serde_json::to_vec_pretty(record)?)
    }

    /// 删除存活记录（正常退出）。
    pub fn clear_record(&self, dir: &Path) {
        let _ = fs::remove_file(dir.join("run.json"));
    }

    /// 写入会话历史记录（`<session_dir>/session.json`）。
    pub fn write_session_record(
        &self,
        session_dir: &Path,
        record: &SessionRecord,
    ) -> std::io::Result<()> {
        fs::write(
            session_dir.join("session.json"),
            serde_json::to_vec_pretty(record)?,
        )
    }

    /// 读取会话历史记录；不存在/损坏返回 None。
    pub fn read_session_record(&self, session_dir: &Path) -> Option<SessionRecord> {
        let raw = fs::read(session_dir.join("session.json")).ok()?;
        serde_json::from_slice(&raw).ok()
    }

    /// 清理超过给定年龄的 **run 目录**（可选运维能力，默认不启用）。
    ///
    /// 只清 `runs/<runId>/`：有 `run.json` 的目录跳过（可能仍有进程在跑，交给 `reap_orphans`）；
    /// `sessions/`（跨 run 复用的会话历史，续跑依赖）与 `.session_locks/` 不在此处清理。
    /// 返回被删除的目录名列表。
    pub fn gc_older_than(&self, max_age: std::time::Duration) -> Vec<String> {
        let mut removed = Vec::new();
        let now = std::time::SystemTime::now();
        let Ok(entries) = fs::read_dir(self.runs_root()) else {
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
        let Ok(entries) = fs::read_dir(self.runs_root()) else {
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
        assert_ne!(a.run_dir, b.run_dir);
        // 三块目录分离：run 根下 code/ 与 artifacts/ 分开，且都在 runs/ 下
        assert!(a.code_dir.is_dir() && a.artifact_dir.is_dir());
        assert_ne!(a.code_dir, a.artifact_dir);
        assert!(a.run_dir.starts_with(root.runs_root()));
        // 会话目录独立于 run 目录；同会话跨 run 共用同一目录
        let s1 = root.ensure_session_dir("ses_1").unwrap();
        let s2 = root.ensure_session_dir("ses_1").unwrap();
        assert_eq!(s1, s2);
        assert!(s1.starts_with(root.sessions_root()));
        assert_ne!(s1, a.run_dir);
        // 路径穿越被编码挡在 sessions/ 之内
        let evil = root.ensure_session_dir("../escape").unwrap();
        assert!(evil.starts_with(root.sessions_root()));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn record_roundtrip_and_clear() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-rec-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_x").unwrap().run_dir;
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
    fn session_lock_is_exclusive_and_released_on_drop() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-lock-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let a = root.acquire_session_lock("ses/with:weird-id").unwrap();
        assert!(a.is_some(), "首次加锁应成功");
        // 同进程第二个独立 fd 也必须被挡住
        let b = root.acquire_session_lock("ses/with:weird-id").unwrap();
        assert!(b.is_none(), "锁被持有期间二次获取必须失败");
        // 不同会话互不影响
        let other = root.acquire_session_lock("ses_other").unwrap();
        assert!(other.is_some());
        drop(a);
        let c = root.acquire_session_lock("ses/with:weird-id").unwrap();
        assert!(c.is_some(), "释放后应可重新获取");
        drop(other);
        drop(c);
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
        let dir = root.prepare("run_orphan").unwrap().run_dir;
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
        let dir = root.prepare("run_reuse").unwrap().run_dir;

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
        // 活跃会话目录不应被 run GC 影响
        let session_dir = root.ensure_session_dir("ses_keep").unwrap();
        fs::write(session_dir.join("history.jsonl"), "keep").unwrap();
        root.write_record(
            &active.run_dir,
            &RunRecord {
                pid: 0,
                run_id: "run_active".into(),
                session_id: None,
                engine: None,
                start_marker: None,
            },
        )
        .unwrap();
        fs::write(stale.code_dir.join("main.py"), "print(1)").unwrap();
        fs::write(stale.artifact_dir.join("out.txt"), "old").unwrap();
        let removed = root.gc_older_than(std::time::Duration::from_secs(0));
        assert_eq!(removed, vec!["run_stale".to_string()]);
        assert!(
            !stale.run_dir.exists(),
            "过期且无 run.json 的 run 目录应被清理"
        );
        assert!(active.run_dir.exists(), "带 run.json 的目录必须跳过");
        assert!(session_dir.exists(), "sessions/ 目录不属于 run GC 范围");
        assert!(session_dir.join("history.jsonl").exists());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn reap_skips_dead_pids() {
        let tmp = std::env::temp_dir().join(format!("fde-lifecycle-reap-{}", std::process::id()));
        let root = WorkRoot::new(&tmp).unwrap();
        let dir = root.prepare("run_dead").unwrap().run_dir;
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
