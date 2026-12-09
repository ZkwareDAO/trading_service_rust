//! 行情预热登记表：把「即将下单但本地尚无盘口」的标的登记为临时行情兴趣。
//!
//! 背景：CTP 盘口只对业务兴趣集（活跃持仓 ∪ 未退休规则）写入 QuoteTable。首次对
//! 无持仓/无规则合约下市价单时，标的既无持仓也无规则 → 不在兴趣集 → 本地无盘口 →
//! 市价转限价前置拿不到对手价被拒。本登记表作为**第三个兴趣来源**：
//!
//! * CTP 下单门面缺盘口时 [`register`](QuoteDemand::register) 登记标的；
//! * 宿主兴趣供给把 `instruments()` 并入兴趣并集 → MD 线程订阅并写盘口；
//! * TTL 从**最后一次登记**起算。每次下单等待都会 upsert 刷新过期时间；过期仅表示
//!   「无新订单则 MD 可退订」，新订单会再次登记，无需人工干预。
//!
//! 纯内存、`Send + Sync`；内部单把 `Mutex` 保护短临界区，读时顺带裁剪过期项。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// 预热登记默认 TTL：最后一次登记后 5 分钟。
pub const QUOTE_DEMAND_TTL: Duration = Duration::from_secs(5 * 60);

/// CTP 行情预热登记表（进程级共享，注入 CTP 适配器与宿主兴趣供给同一 Arc）。
#[derive(Debug)]
pub struct QuoteDemand {
    ttl: Duration,
    /// 标的 → 最后一次登记时刻；BTreeMap 保证读取顺序确定。
    entries: Mutex<BTreeMap<String, Instant>>,
}

impl Default for QuoteDemand {
    fn default() -> Self {
        Self::with_ttl(QUOTE_DEMAND_TTL)
    }
}

impl QuoteDemand {
    /// 以指定 TTL 构造（测试可注入短 TTL；生产用 [`Default`] 的 5 分钟）。
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// 登记/续期一个标的（空白忽略；重复登记刷新过期时间）。
    pub fn register(&self, instrument: impl Into<String>) {
        self.register_at(Instant::now(), instrument.into());
    }

    /// 当前仍有效的标的（按字典序）；顺带裁剪过期项，避免登记表无限膨胀。
    pub fn instruments(&self) -> Vec<String> {
        self.instruments_at(Instant::now())
    }

    /// 纯函数测试缝：在指定时刻登记（不读系统时钟）。
    fn register_at(&self, now: Instant, instrument: String) {
        let instrument = instrument.trim().to_string();
        if instrument.is_empty() {
            return;
        }
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(instrument, now);
    }

    /// 纯函数测试缝：按指定时刻读取并裁剪过期项。
    fn instruments_at(&self, now: Instant) -> Vec<String> {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let ttl = self.ttl;
        map.retain(|_, at| now.saturating_duration_since(*at) < ttl);
        map.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_then_visible_until_ttl() {
        // Arrange
        let demand = QuoteDemand::with_ttl(Duration::from_secs(60));
        let base = Instant::now();

        // Act + Assert：登记瞬间可见，TTL 边界前仍有效，到期后裁剪。
        demand.register_at(base, "rb2705".into());
        assert_eq!(demand.instruments_at(base), vec!["rb2705".to_string()]);
        assert_eq!(
            demand.instruments_at(base + Duration::from_secs(59)),
            vec!["rb2705".to_string()]
        );
        assert!(demand
            .instruments_at(base + Duration::from_secs(60))
            .is_empty());
    }

    #[test]
    fn re_register_refreshes_ttl_from_last_registration() {
        // TTL 从**最后一次登记**起算：中途续期后按新时刻重新计时。
        let demand = QuoteDemand::with_ttl(Duration::from_secs(60));
        let base = Instant::now();
        demand.register_at(base, "rb2705".into());
        demand.register_at(base + Duration::from_secs(50), "rb2705".into());

        assert_eq!(
            demand.instruments_at(base + Duration::from_secs(100)).len(),
            1
        );
        assert_eq!(
            demand.instruments_at(base + Duration::from_secs(110)).len(),
            0
        );
    }

    #[test]
    fn blank_is_ignored_and_duplicates_collapse() {
        let demand = QuoteDemand::default();
        demand.register("  ");
        assert!(demand.instruments().is_empty(), "空白标的忽略");
        demand.register(" rb2705 ");
        demand.register("rb2705");
        assert_eq!(demand.instruments(), vec!["rb2705".to_string()]);
    }

    #[test]
    fn expired_entries_are_pruned_on_read() {
        // 读取顺带裁剪过期项：len 收缩，不会永久泄漏。
        let demand = QuoteDemand::with_ttl(Duration::from_secs(10));
        let base = Instant::now();
        demand.register_at(base, "rb2705".into());
        demand.register_at(base, "cu2701".into());
        assert_eq!(demand.instruments_at(base).len(), 2);
        assert_eq!(
            demand.instruments_at(base + Duration::from_secs(11)).len(),
            0
        );
    }
}
