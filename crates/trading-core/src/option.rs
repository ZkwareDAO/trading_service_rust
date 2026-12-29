//! 期权行情内存表与订阅兴趣登记（纯内存、不落盘）。
//!
//! * [`OptionQuoteTable`]：CTP 行情线程写入的期权最新盘口/持仓快照，服务层按标的
//!   组装期权链；带单调版本号供推送任务合并变更（同一周期多次 tick 只推最新一份）。
//! * [`OptionInterest`]：服务层登记的「需要订阅哪些标的期权链」兴趣集合（按 owner
//!   引用登记，断连/退订释放），CTP 行情线程据此把对应期权合约并入 MdApi 订阅并集。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use dashmap::DashMap;
use rust_decimal::Decimal;

/// 单个期权合约的最新行情快照（缺失字段为 None，不编造）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OptionQuote {
    /// 买一价（无有效报价为 None）。
    pub bid_price: Option<Decimal>,
    /// 买一量（手）。
    pub bid_volume: Option<i64>,
    /// 卖一价（无有效报价为 None）。
    pub ask_price: Option<Decimal>,
    /// 卖一量（手）。
    pub ask_volume: Option<i64>,
    /// 最新价。
    pub last_price: Option<Decimal>,
    /// 持仓量。
    pub open_interest: Option<Decimal>,
    /// 行情时间（交易所本地 `HH:MM:SS.mmm`）。
    pub update_time: Option<String>,
    /// 归属交易日（`YYYYMMDD`）。
    pub trading_day: Option<String>,
}

/// 进程内一份的期权行情表（`Send + Sync`，廉价 Arc 共享）。
#[derive(Debug, Default)]
pub struct OptionQuoteTable {
    inner: DashMap<String, OptionQuote>,
    version: AtomicU64,
}

impl OptionQuoteTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// 写入/覆盖某期权合约的最新快照，并推进版本号。
    pub fn apply(&self, instrument: &str, quote: OptionQuote) {
        let key = instrument.trim();
        if key.is_empty() {
            return;
        }
        self.inner.insert(key.to_string(), quote);
        self.version.fetch_add(1, Ordering::Relaxed);
    }

    /// 读取某期权合约的最新快照（拷贝，离开 map 后无锁）。
    pub fn get(&self, instrument: &str) -> Option<OptionQuote> {
        self.inner.get(instrument.trim()).map(|e| e.value().clone())
    }

    /// 移除某期权合约（退订/释放时清旧行）；确实移除才推进版本号。
    pub fn remove(&self, instrument: &str) -> bool {
        let removed = self.inner.remove(instrument.trim()).is_some();
        if removed {
            self.version.fetch_add(1, Ordering::Relaxed);
        }
        removed
    }

    /// 清空整表（行情断线时调用，避免把旧盘口当实时报价）；非空才推进版本号。
    pub fn clear(&self) {
        if !self.inner.is_empty() {
            self.inner.clear();
            self.version.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// 单调版本号：每次写入/移除/清空递增，推送任务据此判断是否有变更。
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Relaxed)
    }

    /// 全表快照（按合约号升序，确定性输出）。
    pub fn snapshot(&self) -> Vec<(String, OptionQuote)> {
        let mut out: Vec<(String, OptionQuote)> = self
            .inner
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
}

/// 期权链订阅兴趣登记：owner（连接/快照任务）→ 所需标的集合。
///
/// 同一标的可被多个 owner 同时登记；只有最后一个 owner 释放后才从并集消失。
#[derive(Debug, Default)]
pub struct OptionInterest {
    inner: Mutex<BTreeMap<String, BTreeSet<String>>>,
}

impl OptionInterest {
    pub fn new() -> Self {
        Self::default()
    }

    /// 登记某 owner 对某标的期权链的兴趣（空白忽略，幂等）。
    pub fn register(&self, owner: &str, underlying: &str) {
        let owner = owner.trim();
        let underlying = underlying.trim();
        if owner.is_empty() || underlying.is_empty() {
            return;
        }
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(owner.to_string())
            .or_default()
            .insert(underlying.to_string());
    }

    /// 释放某 owner 对某标的的兴趣（幂等）。
    pub fn unregister(&self, owner: &str, underlying: &str) {
        let owner = owner.trim();
        let underlying = underlying.trim();
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(set) = map.get_mut(owner) {
            set.remove(underlying);
            if set.is_empty() {
                map.remove(owner);
            }
        }
    }

    /// 释放某 owner 的全部兴趣（连接断开时调用）。
    pub fn release_owner(&self, owner: &str) {
        let owner = owner.trim();
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(owner);
    }

    /// 当前全部 owner 所需标的的并集（按字典序）。
    pub fn underlyings(&self) -> Vec<String> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: BTreeSet<String> = BTreeSet::new();
        for set in map.values() {
            out.extend(set.iter().cloned());
        }
        out.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn quote(bid: &str, ask: &str) -> OptionQuote {
        OptionQuote {
            bid_price: Some(bid.parse().unwrap()),
            bid_volume: Some(10),
            ask_price: Some(ask.parse().unwrap()),
            ask_volume: Some(5),
            last_price: Some(bid.parse().unwrap()),
            open_interest: Some(Decimal::from(100)),
            update_time: Some("09:30:00.500".into()),
            trading_day: Some("20261229".into()),
        }
    }

    #[test]
    fn apply_get_remove_and_version_advance() {
        let table = OptionQuoteTable::new();
        assert_eq!(table.version(), 0);
        table.apply("cu2612C146000", quote("100", "110"));
        assert_eq!(table.version(), 1);
        assert_eq!(table.get("cu2612C146000").unwrap().bid_volume, Some(10));
        assert_eq!(table.len(), 1);
        assert!(table.remove("cu2612C146000"));
        assert_eq!(table.version(), 2);
        assert!(!table.remove("cu2612C146000"), "重复移除不推进版本");
        assert_eq!(table.version(), 2);
        assert!(table.is_empty());
    }

    #[test]
    fn clear_advances_version_only_when_non_empty() {
        let table = OptionQuoteTable::new();
        table.clear();
        assert_eq!(table.version(), 0);
        table.apply("rb2705C3600", quote("10", "12"));
        table.clear();
        assert_eq!(table.version(), 2);
        assert!(table.is_empty());
    }

    #[test]
    fn snapshot_is_sorted_by_instrument() {
        let table = OptionQuoteTable::new();
        table.apply("rb2705P3600", quote("10", "12"));
        table.apply("rb2705C3600", quote("10", "12"));
        let keys: Vec<String> = table.snapshot().into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["rb2705C3600", "rb2705P3600"]);
    }

    #[test]
    fn interest_unions_owners_and_releases_independently() {
        let interest = OptionInterest::new();
        interest.register("conn:1", "rb");
        interest.register("conn:1", "cu");
        interest.register("conn:2", "rb");
        interest.register("snapshot", "rb");
        assert_eq!(
            interest.underlyings(),
            vec!["cu".to_string(), "rb".to_string()]
        );

        interest.unregister("conn:1", "rb");
        assert_eq!(
            interest.underlyings(),
            vec!["cu".to_string(), "rb".to_string()],
            "其他 owner 仍需要 rb"
        );
        interest.release_owner("conn:2");
        interest.release_owner("snapshot");
        assert_eq!(interest.underlyings(), vec!["cu".to_string()]);
        interest.release_owner("conn:1");
        assert!(interest.underlyings().is_empty());
    }

    #[test]
    fn interest_ignores_blank_and_is_idempotent() {
        let interest = OptionInterest::new();
        interest.register("", "rb");
        interest.register("conn:1", "  ");
        interest.register("conn:1", " rb ");
        interest.register("conn:1", "rb");
        assert_eq!(interest.underlyings(), vec!["rb".to_string()]);
        interest.unregister("conn:1", "rb");
        assert!(interest.underlyings().is_empty());
    }
}
