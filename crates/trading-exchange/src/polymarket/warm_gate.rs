//! Polymarket 规则预热降噪门：终态登记 + 失败退避 + WARN 限频。
//!
//! 终态来源两路：`/book` 404 且带无盘口文案（预热循环内），或 Gamma 元数据
//! `closed`/`acceptingOrders`/`resolutionStatus`（`trading-service` 侧注入）。
//! `parse_book` 成功即摘标，避免并发误判长期屏蔽正常市场。仅进程内存、不落盘。

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// 404 响应体含该文案才视为「无盘口终态」；其它 404/错误按非终态退避。
pub(crate) const NO_ORDERBOOK_MARKER: &str = "No orderbook exists";

/// 非终态失败退避阶梯：5s → 30s → 120s（封顶）。
const BACKOFF_STEPS_MS: [i64; 3] = [5_000, 30_000, 120_000];
/// 同一 token 同一 reason 的 WARN 限频窗口。
pub(crate) const WARN_THROTTLE_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mark {
    reason: String,
    /// 0 = 仅失败退避记录，未判终；>0 = 判终时间。
    marked_ms: i64,
    last_warn_ms: Option<i64>,
    fails: u32,
    next_retry_ms: i64,
}

impl Mark {
    fn empty() -> Self {
        Self {
            reason: String::new(),
            marked_ms: 0,
            last_warn_ms: None,
            fails: 0,
            next_retry_ms: 0,
        }
    }
}

/// 一次非终态失败后的处置决策（供调用方选择日志级别）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailureDecision {
    pub(crate) warn: bool,
    pub(crate) next_retry_ms: i64,
    pub(crate) fails: u32,
}

/// 进程内共享的终态/退避登记表（廉价 Arc 句柄共享）。
#[derive(Default)]
pub struct ClosedTokens {
    marks: Mutex<HashMap<String, Mark>>,
}

impl ClosedTokens {
    pub fn new() -> Self {
        Self::default()
    }

    /// 进程级单例：交易所预热循环与 Gamma 注入方共用同一份登记。
    pub fn shared() -> Arc<Self> {
        static SHARED: OnceLock<Arc<ClosedTokens>> = OnceLock::new();
        Arc::clone(SHARED.get_or_init(|| Arc::new(Self::new())))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Mark>> {
        self.marks.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 外部（Gamma 元数据）判终注入：已有终态保留首个 reason；返回是否新登记。
    pub fn mark_closed(&self, token: &str, reason: &str, now_ms: i64) -> bool {
        let mut marks = self.lock();
        match marks.get_mut(token) {
            Some(entry) if entry.marked_ms > 0 => false,
            Some(entry) => {
                entry.reason = reason.to_string();
                entry.marked_ms = now_ms;
                entry.last_warn_ms = None;
                entry.fails = 0;
                entry.next_retry_ms = 0;
                true
            }
            None => {
                marks.insert(
                    token.to_string(),
                    Mark {
                        reason: reason.to_string(),
                        marked_ms: now_ms,
                        last_warn_ms: None,
                        fails: 0,
                        next_retry_ms: 0,
                    },
                );
                true
            }
        }
    }

    pub fn is_closed(&self, token: &str) -> bool {
        self.lock()
            .get(token)
            .is_some_and(|entry| entry.marked_ms > 0)
    }

    /// 当前登记原因（终态或最近一次失败），无记录返回 None。
    pub fn reason_of(&self, token: &str) -> Option<String> {
        self.lock()
            .get(token)
            .map(|entry| entry.reason.clone())
            .filter(|reason| !reason.is_empty())
    }

    /// 本轮是否允许请求该 token：终态恒 false；非终态失败须到 next_retry。
    pub(crate) fn retry_due(&self, token: &str, now_ms: i64) -> bool {
        match self.lock().get(token) {
            Some(entry) if entry.marked_ms > 0 => false,
            Some(entry) => entry.next_retry_ms <= now_ms,
            None => true,
        }
    }

    /// 预热循环内 404 判终：登记并按 24h/同 reason 限频返回是否 WARN。
    pub(crate) fn mark_terminal(&self, token: &str, reason: &str, now_ms: i64) -> bool {
        let mut marks = self.lock();
        let warn = match marks.get(token) {
            Some(entry) if entry.marked_ms > 0 && entry.reason == reason => entry
                .last_warn_ms
                .map_or(true, |last| now_ms.saturating_sub(last) >= WARN_THROTTLE_MS),
            _ => true,
        };
        let entry = marks.entry(token.to_string()).or_insert_with(Mark::empty);
        entry.reason = reason.to_string();
        entry.marked_ms = now_ms;
        entry.fails = 0;
        entry.next_retry_ms = 0;
        if warn {
            entry.last_warn_ms = Some(now_ms);
        }
        warn
    }

    /// 非终态失败：累计退避阶梯并做 WARN 限频；不同 reason 视为新错误。
    pub(crate) fn record_failure(&self, token: &str, reason: &str, now_ms: i64) -> FailureDecision {
        let mut marks = self.lock();
        let entry = marks.entry(token.to_string()).or_insert_with(Mark::empty);
        if entry.marked_ms > 0 {
            return FailureDecision {
                warn: false,
                next_retry_ms: entry.marked_ms,
                fails: entry.fails,
            };
        }
        if entry.reason != reason {
            entry.reason = reason.to_string();
            entry.last_warn_ms = None;
        }
        entry.fails = entry.fails.saturating_add(1);
        let delay = backoff_ms(entry.fails);
        entry.next_retry_ms = now_ms.saturating_add(delay);
        let warn = entry
            .last_warn_ms
            .map_or(true, |last| now_ms.saturating_sub(last) >= WARN_THROTTLE_MS);
        if warn {
            entry.last_warn_ms = Some(now_ms);
        }
        FailureDecision {
            warn,
            next_retry_ms: entry.next_retry_ms,
            fails: entry.fails,
        }
    }

    /// 盘口解析成功：摘除终态/退避标记（误判保护 + 恢复后重置退避）。
    pub(crate) fn clear(&self, token: &str) {
        self.lock().remove(token);
    }
}

fn backoff_ms(fails: u32) -> i64 {
    match fails {
        0 | 1 => BACKOFF_STEPS_MS[0],
        2 => BACKOFF_STEPS_MS[1],
        _ => BACKOFF_STEPS_MS[2],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR_MS: i64 = 3_600_000;

    #[test]
    fn failure_backoff_sequence_is_5s_then_30s_then_120s_capped() {
        let gate = ClosedTokens::new();
        let first = gate.record_failure("t1", "http-500", 1_000_000);
        assert!(first.warn);
        assert_eq!(first.fails, 1);
        assert_eq!(first.next_retry_ms, 1_005_000);
        assert!(!gate.is_closed("t1"));

        let second = gate.record_failure("t1", "http-500", 1_005_000);
        assert_eq!(second.fails, 2);
        assert_eq!(second.next_retry_ms, 1_035_000);
        assert!(!second.warn, "同 token 同 reason 24h 内只 WARN 一次");

        let third = gate.record_failure("t1", "http-500", 1_035_000);
        assert_eq!(third.fails, 3);
        assert_eq!(third.next_retry_ms, 1_155_000);

        let fourth = gate.record_failure("t1", "http-500", 1_155_000);
        assert_eq!(fourth.fails, 4);
        assert_eq!(fourth.next_retry_ms, 1_275_000, "退避封顶 120s");
    }

    #[test]
    fn warn_is_throttled_once_per_24h_per_token_and_reason() {
        let gate = ClosedTokens::new();
        let t0 = 10_000_000;
        assert!(gate.record_failure("t", "http-500", t0).warn);
        assert!(!gate.record_failure("t", "http-500", t0 + 1_000).warn);
        assert!(
            !gate
                .record_failure("t", "http-500", t0 + 24 * HOUR_MS - 1)
                .warn
        );
        assert!(gate.record_failure("t", "http-500", t0 + 24 * HOUR_MS).warn);
        // 换 reason 属不同错误，允许立即 WARN。
        assert!(
            gate.record_failure("t", "network", t0 + 24 * HOUR_MS + 1)
                .warn
        );
    }

    #[test]
    fn terminal_mark_is_never_due_and_clear_restores_retry() {
        let gate = ClosedTokens::new();
        assert!(gate.mark_terminal("t", "nobook404", 1_000));
        assert!(gate.is_closed("t"));
        assert!(!gate.retry_due("t", i64::MAX / 2));
        assert_eq!(gate.reason_of("t").as_deref(), Some("nobook404"));
        assert!(
            !gate.mark_terminal("t", "nobook404", 2_000),
            "终态同 reason 24h 内不得重复 WARN"
        );

        gate.clear("t");
        assert!(!gate.is_closed("t"));
        assert!(gate.retry_due("t", 3_000));
        assert_eq!(gate.reason_of("t"), None);
    }

    #[test]
    fn gamma_mark_keeps_first_reason_and_reports_only_new_marks() {
        let gate = ClosedTokens::new();
        assert!(gate.mark_closed("g", "gamma-closed", 1_000));
        assert!(!gate.mark_closed("g", "gamma-acceptingOrders", 2_000));
        assert_eq!(gate.reason_of("g").as_deref(), Some("gamma-closed"));
        assert!(gate.is_closed("g"));
    }

    #[test]
    fn clear_resets_failure_backoff_to_first_step() {
        let gate = ClosedTokens::new();
        let first = gate.record_failure("b", "http-503", 100_000);
        assert_eq!(first.next_retry_ms, 105_000);
        assert!(!gate.retry_due("b", 104_999));
        assert!(gate.retry_due("b", 105_000));

        gate.clear("b");
        assert!(gate.retry_due("b", 100_001));
        let again = gate.record_failure("b", "http-503", 110_000);
        assert_eq!(again.fails, 1);
        assert_eq!(again.next_retry_ms, 115_000);
    }
}
