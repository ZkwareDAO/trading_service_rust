//! xili-exchange 模拟行情的数据内核：历史文件读取、CTP tick 聚合、拒单判定。
//!
//! 只做「文件 → 内存行」的纯逻辑，不涉 WS/线程/节奏；服务端与单测共用。
//! 加密货币 1m K线读仓库自带 Bar CSV（`exchange,symbol,...`，按表头取列，extras 忽略）；
//! CTP tick 读 15 列历史逐笔（与 `third_party/ctp-mock` 的 Tick 目录同口径）。

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use chrono::{DateTime, FixedOffset, NaiveDateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::warn;

/// 一条推给 trading-service 的已定稿 1m K线。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketBar {
    pub venue: String,
    pub symbol: String,
    pub interval: String,
    pub trading_day: u32,
    pub start_ms: i64,
    pub end_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub quote_volume: Decimal,
}

/// 一条推给 trading-service 的 CTP 逐笔。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketTick {
    pub symbol: String,
    pub price: Decimal,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub cum_volume: Decimal,
    pub cum_amount: Decimal,
    pub cum_position: Decimal,
    pub event_ms: i64,
    pub trading_day: u32,
}

/// 一条解析后的 CTP 历史 tick（含聚合所需增量字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CtpTick {
    pub symbol: String,
    pub price: Decimal,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub cum_volume: Decimal,
    pub cum_amount: Decimal,
    pub cum_position: Decimal,
    /// 本笔成交量（15 列文件的 `last_volume`）。
    pub last_volume: Decimal,
    /// 本笔成交额（`last_amount`）。
    pub last_amount: Decimal,
    pub event_ms: i64,
    pub trading_day: u32,
}

/// Bar CSV 文件索引：按文件名（合约）索引，订阅时按需加载并合并。
#[derive(Debug, Default)]
pub struct BarFileIndex {
    files: BTreeMap<String, Vec<PathBuf>>,
}

impl BarFileIndex {
    /// 递归扫描 `root` 下所有 `.csv`，按文件名 stem（小写）建索引。
    pub fn discover(root: &Path) -> anyhow::Result<Self> {
        let mut files = BTreeMap::new();
        walk_csv(root, &mut files)?;
        Ok(Self { files })
    }

    /// 是否有该合约的候选文件（大小写不敏感）。
    pub fn contains(&self, symbol: &str) -> bool {
        self.files.contains_key(&symbol.to_lowercase())
    }

    /// 订阅符号展开：精确命中即该合约，否则按前缀展开全部候选合约
    /// （`cu` → `cu2501`/`cu2512`）。精确优先，避免同名合约被前缀规则重复展开。
    pub fn expand(&self, symbol: &str) -> Vec<String> {
        expand_prefix(&self.files, symbol)
    }

    /// 读取并合并该合约的全部分文件；同一 `start_ms` 后读到的行覆盖先读到的。
    pub fn load(&self, symbol: &str) -> anyhow::Result<Vec<MarketBar>> {
        let Some(paths) = self.files.get(&symbol.to_lowercase()) else {
            return Ok(Vec::new());
        };
        let mut merged: BTreeMap<i64, MarketBar> = BTreeMap::new();
        for path in paths {
            let text = match fs::read_to_string(path) {
                Ok(t) => t,
                Err(e) => {
                    warn!(path = %path.display(), error = %e, "读取 Bar CSV 失败，跳过该文件");
                    continue;
                }
            };
            for bar in parse_bar_csv(&text)? {
                if !bar.symbol.eq_ignore_ascii_case(symbol) {
                    continue;
                }
                merged.insert(bar.start_ms, bar);
            }
        }
        Ok(merged.into_values().collect())
    }
}

/// CTP tick 文件索引：文件名（合约）→ 分文件；订阅时按需加载。
#[derive(Debug, Default)]
pub struct TickFileIndex {
    files: BTreeMap<String, Vec<PathBuf>>,
}

impl TickFileIndex {
    pub fn discover(root: &Path) -> anyhow::Result<Self> {
        let mut files = BTreeMap::new();
        walk_csv(root, &mut files)?;
        Ok(Self { files })
    }

    pub fn contains(&self, symbol: &str) -> bool {
        self.files.contains_key(&symbol.to_lowercase())
    }

    /// 订阅符号展开（同 [`BarFileIndex::expand`]）：`cu` 展开为全部 `cu*` 合约。
    pub fn expand(&self, symbol: &str) -> Vec<String> {
        expand_prefix(&self.files, symbol)
    }

    pub fn load(&self, symbol: &str) -> anyhow::Result<Vec<CtpTick>> {
        let Some(paths) = self.files.get(&symbol.to_lowercase()) else {
            return Ok(Vec::new());
        };
        let mut merged: BTreeMap<i64, CtpTick> = BTreeMap::new();
        for path in paths {
            let text = match fs::read_to_string(path) {
                Ok(t) => t,
                Err(e) => {
                    warn!(path = %path.display(), error = %e, "读取 CTP tick CSV 失败，跳过该文件");
                    continue;
                }
            };
            for tick in parse_ctp_tick_csv(&text)? {
                if !tick.symbol.eq_ignore_ascii_case(symbol) {
                    continue;
                }
                merged.insert(tick.event_ms, tick);
            }
        }
        Ok(merged.into_values().collect())
    }
}

/// 递归收集 `.csv`，键为文件 stem 的小写形式。
/// 按大小写不敏感前缀展开候选合约名（字典序）；精确命中优先返回单个。
fn expand_prefix(files: &BTreeMap<String, Vec<PathBuf>>, symbol: &str) -> Vec<String> {
    let key = symbol.trim().to_lowercase();
    if key.is_empty() {
        return Vec::new();
    }
    if files.contains_key(&key) {
        return vec![key];
    }
    files
        .keys()
        .filter(|candidate| candidate.starts_with(&key))
        .cloned()
        .collect()
}

fn walk_csv(dir: &Path, out: &mut BTreeMap<String, Vec<PathBuf>>) -> anyhow::Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in
        fs::read_dir(dir).map_err(|e| anyhow::anyhow!("读取目录 {} 失败: {e}", dir.display()))?
    {
        let entry = entry.map_err(|e| anyhow::anyhow!("读取目录项失败: {e}"))?;
        let path = entry.path();
        if path.is_dir() {
            walk_csv(&path, out)?;
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) != Some("csv") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        out.entry(stem.to_lowercase()).or_default().push(path);
    }
    Ok(())
}

fn header_index(headers: &csv::StringRecord, name: &str) -> Option<usize> {
    headers.iter().position(|h| {
        let h = h.trim_start_matches('\u{feff}').trim();
        h.eq_ignore_ascii_case(name)
    })
}

fn required_index(headers: &csv::StringRecord, name: &str) -> anyhow::Result<usize> {
    header_index(headers, name)
        .ok_or_else(|| anyhow::anyhow!("CSV 缺少必需列 `{name}`；表头={headers:?}"))
}

fn parse_dec(s: &str) -> Option<Decimal> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    Decimal::from_str(s).ok()
}

fn parse_volume(s: &str) -> Option<i64> {
    parse_dec(s)?.trunc().to_i64()
}

/// 解析仓库自带 Bar CSV。按表头取列，忽略 extras 列；坏行跳过并记录。
pub fn parse_bar_csv(text: &str) -> anyhow::Result<Vec<MarketBar>> {
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(text.as_bytes());
    let headers = rdr.headers()?.clone();
    let i_symbol = required_index(&headers, "symbol")?;
    let i_day = required_index(&headers, "trading_day")?;
    let i_open = required_index(&headers, "open")?;
    let i_high = required_index(&headers, "high")?;
    let i_low = required_index(&headers, "low")?;
    let i_close = required_index(&headers, "close")?;
    let i_volume = required_index(&headers, "volume")?;
    let i_quote = required_index(&headers, "quote_volume")?;
    let i_start = required_index(&headers, "start_time")?;
    let i_end = required_index(&headers, "end_time")?;
    let i_exchange = header_index(&headers, "exchange");

    let mut out = Vec::new();
    for (line, row) in rdr.records().enumerate() {
        let row = match row {
            Ok(r) => r,
            Err(e) => {
                warn!(line, error = %e, "Bar CSV 行解析失败，跳过");
                continue;
            }
        };
        let field = |i: usize| row.get(i).unwrap_or_default().trim();
        let Some(symbol) = Some(field(i_symbol)).filter(|s| !s.is_empty()) else {
            continue;
        };
        let (Some(open), Some(high), Some(low), Some(close), Some(quote_volume)) = (
            parse_dec(field(i_open)),
            parse_dec(field(i_high)),
            parse_dec(field(i_low)),
            parse_dec(field(i_close)),
            parse_dec(field(i_quote)),
        ) else {
            warn!(line, symbol, "Bar CSV 价格/成交额列非法，跳过该行");
            continue;
        };
        let (Some(volume), Some(trading_day), Some(start_ms), Some(end_ms)) = (
            parse_volume(field(i_volume)),
            field(i_day).parse::<u32>().ok(),
            field(i_start).parse::<i64>().ok(),
            field(i_end).parse::<i64>().ok(),
        ) else {
            warn!(line, symbol, "Bar CSV 数量/交易日/时间列非法，跳过该行");
            continue;
        };
        let venue = i_exchange
            .map(|i| row.get(i).unwrap_or_default().trim())
            .unwrap_or_default()
            .to_string();
        out.push(MarketBar {
            venue,
            symbol: symbol.to_string(),
            interval: "1m".to_string(),
            trading_day,
            start_ms,
            end_ms,
            open,
            high,
            low,
            close,
            volume,
            quote_volume,
        });
    }
    out.sort_by_key(|b| b.start_ms);
    Ok(out)
}

/// 解析 15 列 CTP 历史逐笔（带 UTF-8 BOM）。坏行跳过并记录。
pub fn parse_ctp_tick_csv(text: &str) -> anyhow::Result<Vec<CtpTick>> {
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(text.as_bytes());
    let headers = rdr.headers()?.clone();
    let i_symbol = required_index(&headers, "symbol")?;
    let i_price = required_index(&headers, "price")?;
    let i_cum_volume = header_index(&headers, "cum_volume");
    let i_cum_amount = header_index(&headers, "cum_amount");
    let i_last_volume = header_index(&headers, "last_volume");
    let i_last_amount = header_index(&headers, "last_amount");
    let i_cum_position = header_index(&headers, "cum_position");
    let i_quotes = header_index(&headers, "quotes");
    let i_created = required_index(&headers, "created_at")?;

    let mut out = Vec::new();
    for (line, row) in rdr.records().enumerate() {
        let row = match row {
            Ok(r) => r,
            Err(e) => {
                warn!(line, error = %e, "CTP tick CSV 行解析失败，跳过");
                continue;
            }
        };
        let field = |i: Option<usize>| i.and_then(|i| row.get(i)).unwrap_or_default().trim();
        let Some(symbol) = Some(field(Some(i_symbol))).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(price) = parse_dec(field(Some(i_price))) else {
            continue;
        };
        let Some(event_ms) = parse_created_at(field(Some(i_created))) else {
            warn!(line, symbol, "CTP tick created_at 非法，跳过该行");
            continue;
        };
        let (best_bid, best_ask) = parse_quotes(field(i_quotes));
        out.push(CtpTick {
            symbol: symbol.to_string(),
            price,
            best_bid,
            best_ask,
            cum_volume: parse_dec(field(i_cum_volume)).unwrap_or_default(),
            cum_amount: parse_dec(field(i_cum_amount)).unwrap_or_default(),
            cum_position: parse_dec(field(i_cum_position)).unwrap_or_default(),
            last_volume: parse_dec(field(i_last_volume)).unwrap_or_default(),
            last_amount: parse_dec(field(i_last_amount)).unwrap_or_default(),
            event_ms,
            trading_day: trading_day_beijing(event_ms),
        });
    }
    out.sort_by_key(|t| t.event_ms);
    Ok(out)
}

/// 解析 `created_at`：带时区的 ISO 串优先；无时区按北京时间（+08:00）解释。
fn parse_created_at(s: &str) -> Option<i64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Some(dt.timestamp_millis());
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
        let bj = FixedOffset::east_opt(8 * 3600)?;
        return naive
            .and_local_timezone(bj)
            .single()
            .map(|dt| dt.timestamp_millis());
    }
    None
}

fn trading_day_beijing(event_ms: i64) -> u32 {
    let bj = match FixedOffset::east_opt(8 * 3600) {
        Some(off) => off,
        None => return 0,
    };
    DateTime::<Utc>::from_timestamp_millis(event_ms)
        .map(|dt| dt.with_timezone(&bj).format("%Y%m%d").to_string())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

/// 从 Python 字面量 `quotes` 列提取一档买/卖价；缺侧返回 None。
fn parse_quotes(raw: &str) -> (Option<Decimal>, Option<Decimal>) {
    (
        extract_number_after(raw, "bid_p"),
        extract_number_after(raw, "ask_p"),
    )
}

fn extract_number_after(raw: &str, key: &str) -> Option<Decimal> {
    let key_pos = raw.find(key)?;
    let colon = raw[key_pos + key.len()..].find(':')? + key_pos + key.len();
    let rest = raw[colon + 1..].trim_start();
    let token: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || matches!(c, '.' | '-' | '+' | 'e' | 'E'))
        .collect();
    if token.is_empty() {
        None
    } else {
        Decimal::from_str(&token).ok()
    }
}

/// 把 CTP 逐笔按分钟聚合为 1m K线；成交量用逐笔 `last_volume` 求和，不依赖累计量差分。
#[derive(Debug, Default)]
pub struct TickAggregator {
    venue: String,
    current: Option<BarBuild>,
}

#[derive(Debug)]
struct BarBuild {
    symbol: String,
    trading_day: u32,
    start_ms: i64,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: i64,
    quote_volume: Decimal,
}

impl TickAggregator {
    pub fn new(venue: impl Into<String>) -> Self {
        Self {
            venue: venue.into(),
            current: None,
        }
    }

    /// 喂一笔 tick；跨分钟时返回上一根已定稿 bar。
    pub fn on_tick(&mut self, tick: &CtpTick) -> Option<MarketBar> {
        let bucket = tick.event_ms.div_euclid(60_000) * 60_000;
        let mut finished = None;
        if self.current.as_ref().is_some_and(|b| b.start_ms != bucket) {
            finished = self.current.take().map(|b| self.finish_bar(b));
        }
        let slot = self.current.get_or_insert_with(|| BarBuild {
            symbol: tick.symbol.clone(),
            trading_day: tick.trading_day,
            start_ms: bucket,
            open: tick.price,
            high: tick.price,
            low: tick.price,
            close: tick.price,
            volume: 0,
            quote_volume: Decimal::ZERO,
        });
        slot.high = slot.high.max(tick.price);
        slot.low = slot.low.min(tick.price);
        slot.close = tick.price;
        slot.volume = slot
            .volume
            .saturating_add(tick.last_volume.trunc().to_i64().unwrap_or(0).max(0));
        if tick.last_amount.is_sign_positive() {
            slot.quote_volume += tick.last_amount;
        }
        finished
    }

    /// 回放结束/循环前把当前未满一分钟的 bar 也定稿。
    pub fn finish(&mut self) -> Option<MarketBar> {
        self.current.take().map(|b| self.finish_bar(b))
    }

    fn finish_bar(&self, b: BarBuild) -> MarketBar {
        MarketBar {
            venue: self.venue.clone(),
            symbol: b.symbol,
            interval: "1m".to_string(),
            trading_day: b.trading_day,
            start_ms: b.start_ms,
            end_ms: b.start_ms + 60_000,
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            volume: b.volume,
            quote_volume: b.quote_volume,
        }
    }
}

/// 下单失败注入策略：按概率/合约命中，可选只触发一次。
#[derive(Debug)]
pub struct RejectPolicy {
    rate: f64,
    symbols: Vec<String>,
    once: bool,
    fired: AtomicBool,
    seq: AtomicU64,
}

impl RejectPolicy {
    /// `rate` 必须在 [0,1]；空 `symbols` 表示不限合约。
    pub fn new(rate: f64, symbols: Vec<String>, once: bool) -> anyhow::Result<Self> {
        if !(0.0..=1.0).contains(&rate) || rate.is_nan() {
            anyhow::bail!("--reject-rate 必须在 [0,1]，实际 {rate}");
        }
        Ok(Self {
            rate,
            symbols: symbols
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            once,
            fired: AtomicBool::new(false),
            seq: AtomicU64::new(0),
        })
    }

    /// 返回 Some(原因) 表示本次下单应被拒绝。
    pub fn reject_reason(&self, instrument: &str) -> Option<String> {
        if self.rate <= 0.0 {
            return None;
        }
        if !self.symbols.is_empty()
            && !self
                .symbols
                .iter()
                .any(|s| s.eq_ignore_ascii_case(instrument))
        {
            return None;
        }
        if self.once && self.fired.swap(true, Ordering::Relaxed) {
            return None;
        }
        // 确定性伪随机（LCG 高位），避免引入 rand 依赖，同时让 --reject-rate=1 必中。
        let x = self
            .seq
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let frac = (x >> 11) as f64 / ((1u64 << 53) as f64);
        (frac < self.rate).then(|| {
            format!(
                "simulated rejection by xili-exchange (rate={}, seq={})",
                self.rate,
                self.seq.load(Ordering::Relaxed)
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BAR_CSV_HEADER: &str =
        "exchange,symbol,trading_day,open,high,low,close,volume,quote_volume,start_time,end_time\n";
    const TICK_CSV_HEADER: &str = "exchange,symbol,open,high,low,price,cum_volume,cum_amount,last_volume,last_amount,trade_type,cum_position,quotes,created_at,type\n";

    const BAR_CSV: &str =
        "exchange,symbol,trading_day,open,high,low,close,volume,quote_volume,start_time,end_time\n\
binance,BTCUSDT,20261130,80000,80100,79900,80050,12,960600.5,1798675200000,1798675260000\n\
binance,BTCUSDT,20261130,80050,80200,80000,80150,8,641200,1798675260000,1798675320000\n";

    #[test]
    fn parses_repo_bar_csv_and_sorts() {
        let bars = parse_bar_csv(BAR_CSV).unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].symbol, "BTCUSDT");
        assert_eq!(bars[0].start_ms, 1798675200000);
        assert_eq!(bars[0].close, Decimal::from_str("80050").unwrap());
        assert_eq!(bars[0].volume, 12);
        assert!(bars[1].start_ms > bars[0].start_ms);
    }

    #[test]
    fn bar_csv_accepts_bom_and_skips_bad_rows() {
        let text = format!("\u{feff}{BAR_CSV}binance,BTCUSDT,20261130,oops,1,2,3,4,5,6,7\n");
        let bars = parse_bar_csv(&text).unwrap();
        // 坏行价格解析失败被跳过，不影响好行。
        assert_eq!(bars.len(), 2);
    }

    #[test]
    fn bar_csv_missing_column_is_error() {
        let text = "exchange,symbol,open\nx,BTCUSDT,1\n";
        assert!(parse_bar_csv(text).is_err());
    }

    const TICK_CSV: &str = "exchange,symbol,open,high,low,price,cum_volume,cum_amount,last_volume,last_amount,trade_type,cum_position,quotes,created_at,type\n\
SHFE,cu2512,79500,80000,79400,79800,100,7980000,5,399000,0,1000,\"[{'bid_p': 79790.0, 'bid_v': 3, 'ask_p': 79810.0, 'ask_v': 2}]\",2026-11-30 09:00:10.000000+08:00,14\n\
SHFE,cu2512,79500,80000,79400,79900,103,8007970,3,239700,0,1000,\"[]\",2026-11-30 09:00:20.000000+08:00,14\n\
SHFE,cu2512,79500,80000,79400,79950,106,8023940,3,239700,0,1000,\"[]\",2026-11-30 09:01:05.000000+08:00,14\n";

    #[test]
    fn parses_ctp_tick_csv_with_quotes_and_beijing_time() {
        let ticks = parse_ctp_tick_csv(TICK_CSV).unwrap();
        assert_eq!(ticks.len(), 3);
        assert_eq!(ticks[0].symbol, "cu2512");
        assert_eq!(ticks[0].price, Decimal::from_str("79800").unwrap());
        assert_eq!(ticks[0].best_bid, Some(Decimal::from_str("79790").unwrap()));
        assert_eq!(ticks[0].best_ask, Some(Decimal::from_str("79810").unwrap()));
        assert_eq!(ticks[0].trading_day, 20261130);
        assert_eq!(ticks[0].last_volume, Decimal::from(5));
        // 2026-11-30 09:00:10 +08:00 = 2026-11-30 01:00:10 UTC。
        assert_eq!(ticks[0].event_ms, 1796000410000);
    }

    #[test]
    fn tick_aggregator_emits_on_minute_boundary() {
        let ticks = parse_ctp_tick_csv(TICK_CSV).unwrap();
        let mut agg = TickAggregator::new("xili");
        assert!(agg.on_tick(&ticks[0]).is_none());
        assert!(agg.on_tick(&ticks[1]).is_none());
        let bar = agg.on_tick(&ticks[2]).expect("跨分钟应定稿上一根");
        assert_eq!(bar.symbol, "cu2512");
        assert_eq!(bar.open, Decimal::from_str("79800").unwrap());
        assert_eq!(bar.high, Decimal::from_str("79900").unwrap());
        assert_eq!(bar.low, Decimal::from_str("79800").unwrap());
        assert_eq!(bar.close, Decimal::from_str("79900").unwrap());
        assert_eq!(bar.volume, 8); // 5 + 3
        assert_eq!(bar.quote_volume, Decimal::from_str("638700").unwrap());
        assert_eq!(bar.start_ms, ticks[0].event_ms - ticks[0].event_ms % 60_000);
    }

    #[test]
    fn reject_policy_rate_and_symbols() {
        let all = RejectPolicy::new(1.0, vec![], false).unwrap();
        assert!(all.reject_reason("BTCUSDT").is_some());

        let off = RejectPolicy::new(0.0, vec![], false).unwrap();
        assert!(off.reject_reason("BTCUSDT").is_none());

        let symbol = RejectPolicy::new(1.0, vec!["btcusdt".into()], false).unwrap();
        assert!(symbol.reject_reason("BTCUSDT").is_some());
        assert!(symbol.reject_reason("ETHUSDT").is_none());

        let once = RejectPolicy::new(1.0, vec![], true).unwrap();
        assert!(once.reject_reason("BTCUSDT").is_some());
        assert!(once.reject_reason("BTCUSDT").is_none());
    }

    #[test]
    fn reject_policy_rejects_invalid_rate() {
        assert!(RejectPolicy::new(1.5, vec![], false).is_err());
        assert!(RejectPolicy::new(f64::NAN, vec![], false).is_err());
    }

    #[test]
    fn file_index_discovers_nested_day_dirs_and_loads_symbol() {
        let dir = tempfile::tempdir().unwrap();
        let day1 = dir.path().join("kline/xili/1m/20261130");
        fs::create_dir_all(&day1).unwrap();
        fs::write(day1.join("BTCUSDT.csv"), BAR_CSV).unwrap();
        let index = BarFileIndex::discover(dir.path()).unwrap();
        assert!(index.contains("btcusdt"));
        let bars = index.load("BTCUSDT").unwrap();
        assert_eq!(bars.len(), 2);
        assert!(index.load("ETHUSDT").unwrap().is_empty());
    }

    #[test]
    fn bar_index_expands_product_prefix_to_all_contracts() {
        let dir = tempfile::tempdir().unwrap();
        let day = dir.path().join("20261130");
        fs::create_dir_all(&day).unwrap();
        // 只放空表头：expand 只看文件名，不需要可解析的行。
        fs::write(day.join("cu2501.csv"), BAR_CSV_HEADER).unwrap();
        fs::write(day.join("cu2512.csv"), BAR_CSV_HEADER).unwrap();
        fs::write(day.join("cu2603.csv"), BAR_CSV_HEADER).unwrap();
        fs::write(day.join("BTCUSDT.csv"), BAR_CSV_HEADER).unwrap();
        let index = BarFileIndex::discover(dir.path()).unwrap();

        // 品种前缀展开：字典序、大小写不敏感，且不误含其他品种。
        assert_eq!(index.expand("CU"), vec!["cu2501", "cu2512", "cu2603"]);
        // 精确命中优先返回单合约，不再做前缀全量展开。
        assert_eq!(index.expand("cu2512"), vec!["cu2512"]);
        // 无候选时返回空，交由调用方保留原符号。
        assert!(index.expand("ag").is_empty());
        assert!(index.expand("  ").is_empty());
    }

    #[test]
    fn tick_index_expands_product_prefix() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path()).unwrap();
        fs::write(dir.path().join("cu2501.csv"), TICK_CSV_HEADER).unwrap();
        fs::write(dir.path().join("cu2512.csv"), TICK_CSV_HEADER).unwrap();
        let index = TickFileIndex::discover(dir.path()).unwrap();
        assert_eq!(index.expand("cu"), vec!["cu2501", "cu2512"]);
        assert_eq!(index.expand("cu2501"), vec!["cu2501"]);
    }
}
