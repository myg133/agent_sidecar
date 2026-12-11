//! 标识生成。
//!
//! 不引 `uuid` 依赖：标识只需**进程内唯一 + 跨进程低碰撞**，用
//! 时间纳秒 + 进程号 + 自增计数做 xorshift 混合即可。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_random() -> u64 {
    // xorshift64*：种子取自时钟 + 计数器 + 进程号
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let mut x = nanos ^ (seq.wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ (pid << 17);
    if x == 0 {
        x = 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    x
}

fn hex(n: usize) -> String {
    let mut s = String::new();
    let mut v = next_random();
    for _ in 0..n {
        s.push(std::char::from_digit((v & 0xf) as u32, 16).unwrap_or('0'));
        v >>= 4;
        if v == 0 {
            v = next_random();
        }
    }
    s
}

/// 逻辑回调幂等键。
pub fn callback_id() -> String {
    format!("cb_{}", hex(12))
}

/// 运行标识。
pub fn run_id() -> String {
    format!("run_{}", hex(10))
}

/// 尝试标识。
pub fn attempt_id() -> String {
    format!("att_{}", hex(10))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn ids_are_unique_within_process() {
        let mut set = HashSet::new();
        for _ in 0..10_000 {
            assert!(set.insert(callback_id()), "callbackId 出现重复");
        }
    }

    #[test]
    fn ids_have_expected_shape() {
        assert!(callback_id().starts_with("cb_"));
        assert_eq!(callback_id().len(), 15);
        assert!(run_id().starts_with("run_"));
        assert!(attempt_id().starts_with("att_"));
    }
}
