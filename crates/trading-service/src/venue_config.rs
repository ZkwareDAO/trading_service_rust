//! Venue 配置文件（可选 TOML，默认 `./config/venue.toml`）：
//! 承载各交易所的可调参数；文件/字段缺失时取默认值。
//!
//! ```toml
//! [deribit]
//! close_spread_max = "0.005"  # 平仓价差告警阈值（绝对价差，BTC）
//! open_drift_ticks = 5         # 市价开仓 mark±N tick
//! [hyperliquid]
//! slippage = "0.05"            # 市价 IOC 的滑点比率
//! [polymarket]
//! rest_base_url = ""           # CLOB REST 基址覆盖（空=官方，联调 mock server 用）
//! data_base_url = ""           # data-api 基址覆盖（空=官方）
//! ws_base_url = ""             # WS 基址覆盖（空=官方）
//! ```

use std::path::Path;
use std::time::Duration;

use rust_decimal::Decimal;
use serde::Deserialize;
use trading_exchange::deribit::prep::PrepConfig;
use trading_exchange::hyperliquid::provider::HyperliquidConfig;
use trading_exchange::polymarket::provider::PolymarketConfig;

/// 默认平仓价差阈值（绝对价差，BTC）。
pub const DEFAULT_CLOSE_SPREAD_MAX: &str = "0.005";
/// 默认开仓漂移档数。
pub const DEFAULT_OPEN_DRIFT_TICKS: i64 = 5;
/// 默认 hyperliquid 市价滑点（5%）。
pub const DEFAULT_HYPERLIQUID_SLIPPAGE: &str = "0.05";

// —— K线历史回补缺省（[kline.backfill]）——
/// 自动回补轮询周期缺省（5 分钟）。
pub const DEFAULT_BACKFILL_INTERVAL: Duration = Duration::from_secs(300);
/// 单页根数缺省。
pub const DEFAULT_BACKFILL_PAGE_SIZE: usize = 1000;
/// 同所分页请求间隔缺省（500ms）。
pub const DEFAULT_BACKFILL_PAGE_DELAY: Duration = Duration::from_millis(500);
/// 每所并发上限缺省。
pub const DEFAULT_BACKFILL_CONCURRENCY: usize = 2;

/// ROI 告警阈值缺省（百分数，-20%）。
pub const DEFAULT_ROI_ALERT_THRESHOLD_PCT: f64 = -20.0;
/// CTP ROI 告警阈值缺省（百分数，-20%）。
pub const DEFAULT_CTP_ROI_ALERT_THRESHOLD_PCT: f64 = DEFAULT_ROI_ALERT_THRESHOLD_PCT;

// —— 期权链缺省（[option_chain]）——
/// 期权链每日快照缺省周期（60 分钟）。
pub const DEFAULT_OPTION_CHAIN_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(3600);
/// 期权链快照缺省保留天数。
pub const DEFAULT_OPTION_CHAIN_RETAIN_DAYS: u32 = 30;
/// 期权链订阅推送缺省合并周期（毫秒）。
pub const DEFAULT_OPTION_CHAIN_PUSH_INTERVAL_MS: u64 = 1000;

/// `[option_chain]` 期权链只读导出配置（缺失取默认）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptionChainConfig {
    /// 是否启用每日快照任务（默认 true）。
    pub enabled: bool,
    /// 每日快照覆盖的标的品种（默认 ["rb","cu"]）。
    pub products: Vec<String>,
    /// 每日快照周期（默认 60m；必须 >0）。
    pub snapshot_interval: Duration,
    /// 快照保留天数（默认 30；写时清理早于 today-retain_days 的日期目录）。
    pub retain_days: u32,
    /// 订阅推送合并周期（毫秒，默认 1000；必须 ≥1）。
    pub push_interval_ms: u64,
}

impl Default for OptionChainConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            products: vec!["rb".to_string(), "cu".to_string()],
            snapshot_interval: DEFAULT_OPTION_CHAIN_SNAPSHOT_INTERVAL,
            retain_days: DEFAULT_OPTION_CHAIN_RETAIN_DAYS,
            push_interval_ms: DEFAULT_OPTION_CHAIN_PUSH_INTERVAL_MS,
        }
    }
}

impl OptionChainConfig {
    fn from_section(s: &OptionChainSection) -> anyhow::Result<Self> {
        let defaults = Self::default();
        let snapshot_interval = match s.snapshot_interval.as_deref() {
            Some(raw) => {
                let d = trading_core::timeutil::parse_duration(raw)
                    .map_err(|e| anyhow::anyhow!("[option_chain] snapshot_interval 非法：{e}"))?;
                if d.is_zero() {
                    anyhow::bail!("[option_chain] snapshot_interval 必须 >0");
                }
                d
            }
            None => defaults.snapshot_interval,
        };
        let push_interval_ms = s.push_interval_ms.unwrap_or(defaults.push_interval_ms);
        if push_interval_ms == 0 {
            anyhow::bail!("[option_chain] push_interval_ms 必须 ≥1");
        }
        let products = match &s.products {
            Some(list) => {
                let mut out: Vec<String> = Vec::new();
                for p in list {
                    let p = p.trim();
                    if !p.is_empty() && !out.iter().any(|x| x == p) {
                        out.push(p.to_string());
                    }
                }
                out
            }
            None => defaults.products,
        };
        Ok(Self {
            enabled: s.enabled.unwrap_or(defaults.enabled),
            products,
            snapshot_interval,
            retain_days: s.retain_days.unwrap_or(defaults.retain_days),
            push_interval_ms,
        })
    }
}

/// 加载后的全部 venue 配置（CtpConfig 含 String 非 Copy，整体退化为 Clone）。
#[derive(Debug, Clone)]
pub struct LoadedVenueConfigs {
    /// Deribit：漂移档数 + 平仓价差。
    pub deribit: PrepConfig,
    /// Hyperliquid：市价滑点。
    pub hyperliquid: HyperliquidConfig,
    /// Polymarket：端点覆盖（默认空=官方）。
    pub polymarket: PolymarketConfig,
    /// Binance：配置基线 K线标的（启动即订阅并全量落盘）。
    pub binance: BinanceVenueConfig,
    /// Xili 模拟所：配置基线 K线标的（读本地历史文件回放）。
    pub xili: XiliVenueConfig,
    /// K线相关配置（历史缺失自动回补/手动补区间）。
    pub kline: KlineConfig,
    /// 通知相关配置（`[notify]`；各所告警阈值等）。
    pub notify: NotifyConfig,
    /// 期权链只读导出配置（`[option_chain]`；每日快照/推送周期）。
    pub option_chain: OptionChainConfig,
    /// CTP：.so 路径/流目录基准（feature="ctp" 时由 registry 消费；生产模式
    /// 开关已下沉账户级 credentials）。
    #[cfg(feature = "ctp")]
    pub ctp: trading_exchange::ctp::CtpConfig,
}

/// K线配置段：历史回补 + 刷盘调度。
#[derive(Debug, Clone)]
pub struct KlineConfig {
    /// 历史缺失自动回补参数。
    pub backfill: KlineBackfillConfig,
    /// CSV 刷盘调度参数（单批行数上限）。
    pub flush: KlineFlushConfig,
}

/// `[kline.flush]` 强类型配置：CSV 单拍刷盘行数上限（磁盘饱和时切小单批，
/// 余量留下拍；未配置时取 store 默认 20k）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KlineFlushConfig {
    /// 单拍最多处理的行数（必须 ≥1）。
    pub max_rows: usize,
}

impl Default for KlineFlushConfig {
    fn default() -> Self {
        Self {
            max_rows: trading_store::DEFAULT_FLUSH_MAX_ROWS,
        }
    }
}

impl KlineFlushConfig {
    /// TOML 段 → 强类型；`max_rows=0` 属非法配置，启动期 fail-fast。
    fn from_section(s: &FlushSection) -> anyhow::Result<Self> {
        let max_rows = s.max_rows.unwrap_or(trading_store::DEFAULT_FLUSH_MAX_ROWS);
        if max_rows < 1 {
            anyhow::bail!("[kline.flush] max_rows 必须 ≥1，实际 {max_rows}");
        }
        Ok(Self { max_rows })
    }
}

/// `[notify]` 通知配置（各交易所差异阈值；缺失取默认）。
#[derive(Debug, Clone, PartialEq)]
pub struct NotifyConfig {
    /// deribit ROI 告警阈值（**百分数**，默认 -20；比率 = 该值 / 100）。
    pub deribit_roi_alert_threshold_pct: f64,
    /// CTP ROI 告警阈值（**百分数**，默认 -20；比率 = 该值 / 100）。
    pub ctp_roi_alert_threshold_pct: f64,
    /// Polymarket ROI 告警阈值（**百分数**）；`None` = 不告警（缺省）。
    pub polymarket_roi_alert_threshold_pct: Option<f64>,
    /// Polymarket condition_id → Gamma 到期日的内存缓存 TTL（秒）。
    pub polymarket_expiry_cache_ttl_secs: u64,
    /// 单轮 Gamma 批量查询总 deadline（毫秒，最大 10000）。
    pub polymarket_expiry_total_budget_ms: u64,
}

impl Default for NotifyConfig {
    fn default() -> Self {
        Self {
            deribit_roi_alert_threshold_pct: DEFAULT_ROI_ALERT_THRESHOLD_PCT,
            ctp_roi_alert_threshold_pct: DEFAULT_CTP_ROI_ALERT_THRESHOLD_PCT,
            polymarket_roi_alert_threshold_pct: None,
            polymarket_expiry_cache_ttl_secs:
                crate::notify::poly_expiry::DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS,
            polymarket_expiry_total_budget_ms:
                crate::notify::poly_expiry::DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS,
        }
    }
}

impl NotifyConfig {
    /// 构造通知档案注册表：百分数 → 比率口径（-20 → -0.20）。
    ///
    /// `load` 阶段已拒绝非有限值，这里的兜底仅防御直接构造 `NotifyConfig` 的调用方。
    pub fn to_profiles(&self) -> crate::notify::profile::NotifyProfiles {
        // 用 TryFrom（去掉 f64 多余精度位），避免 -20/100 变成 -0.20000000000000001。
        let ratio = |pct: f64| {
            rust_decimal::Decimal::try_from(pct / 100.0)
                .ok()
                .unwrap_or_else(crate::notify::report::default_roi_alert_threshold)
        };
        crate::notify::profile::NotifyProfiles::from_config(
            ratio(self.deribit_roi_alert_threshold_pct),
            ratio(self.ctp_roi_alert_threshold_pct),
            self.polymarket_roi_alert_threshold_pct.map(ratio),
        )
    }

    /// TOML 段 → 强类型；`inf/nan` 属非法配置，启动期 fail-fast。
    fn from_section(s: &NotifySection) -> anyhow::Result<Self> {
        let deribit = s
            .deribit_roi_alert_threshold_pct
            .unwrap_or(DEFAULT_ROI_ALERT_THRESHOLD_PCT);
        let ctp = s
            .ctp_roi_alert_threshold_pct
            .unwrap_or(DEFAULT_CTP_ROI_ALERT_THRESHOLD_PCT);
        if !deribit.is_finite() {
            anyhow::bail!(
                "[notify] deribit_roi_alert_threshold_pct 必须是有限数值，实际 {deribit}"
            );
        }
        if !ctp.is_finite() {
            anyhow::bail!("[notify] ctp_roi_alert_threshold_pct 必须是有限数值，实际 {ctp}");
        }
        let polymarket = s.polymarket_roi_alert_threshold_pct;
        if let Some(polymarket) = polymarket {
            if !polymarket.is_finite() {
                anyhow::bail!(
                    "[notify] polymarket_roi_alert_threshold_pct 必须是有限数值，实际 {polymarket}"
                );
            }
        }
        let polymarket_expiry_cache_ttl_secs = s
            .polymarket_expiry_cache_ttl_secs
            .unwrap_or(crate::notify::poly_expiry::DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS);
        if polymarket_expiry_cache_ttl_secs == 0 {
            anyhow::bail!("[notify] polymarket_expiry_cache_ttl_secs 必须大于 0");
        }
        let polymarket_expiry_total_budget_ms = s
            .polymarket_expiry_total_budget_ms
            .unwrap_or(crate::notify::poly_expiry::DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS);
        if !(1..=crate::notify::poly_expiry::MAX_POLY_EXPIRY_TOTAL_BUDGET_MS)
            .contains(&polymarket_expiry_total_budget_ms)
        {
            anyhow::bail!("[notify] polymarket_expiry_total_budget_ms 必须在 1..=10000 毫秒内");
        }
        Ok(Self {
            deribit_roi_alert_threshold_pct: deribit,
            ctp_roi_alert_threshold_pct: ctp,
            polymarket_roi_alert_threshold_pct: polymarket,
            polymarket_expiry_cache_ttl_secs,
            polymarket_expiry_total_budget_ms,
        })
    }
}

/// `[kline.backfill]` 强类型配置（启动期解析+校验，非法 fail-fast）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KlineBackfillConfig {
    /// 自动回补轮询周期；`Duration::ZERO`（interval="0"）= 关闭后台自动回补，
    /// P5 管理面手动补仍可用。
    pub interval: Duration,
    /// 单次 REST 拉取的最大根数（三家按 1m，≤1000）。
    pub page_size: usize,
    /// 同所相邻两页请求间隔（限频节流；0=不 sleep）。
    pub page_delay: Duration,
    /// 单个交易所同时进行的回补任务上限。
    pub concurrency: usize,
}

impl Default for KlineBackfillConfig {
    fn default() -> Self {
        Self {
            interval: DEFAULT_BACKFILL_INTERVAL,
            page_size: DEFAULT_BACKFILL_PAGE_SIZE,
            page_delay: DEFAULT_BACKFILL_PAGE_DELAY,
            concurrency: DEFAULT_BACKFILL_CONCURRENCY,
        }
    }
}

impl KlineBackfillConfig {
    /// 把 TOML section（字符串时长）解析为强类型并校验；非法值返回错误（启动 fail-fast）。
    fn from_section(s: &BackfillSection) -> anyhow::Result<Self> {
        // interval：裸 "0" 合法（关后台）；其余必须是 >0 的带单位时长。
        let interval = parse_optional_duration(&s.interval, DEFAULT_BACKFILL_INTERVAL, true)?;
        // page_delay：裸 "0" 也合法（不节流），其余 ≥0 带单位；缺省 500ms。
        let page_delay = parse_optional_duration(&s.page_delay, DEFAULT_BACKFILL_PAGE_DELAY, true)?;
        let page_size = s.page_size.unwrap_or(DEFAULT_BACKFILL_PAGE_SIZE);
        let concurrency = s.concurrency.unwrap_or(DEFAULT_BACKFILL_CONCURRENCY);
        if page_size < 1 {
            anyhow::bail!("[kline.backfill] page_size 必须 ≥1，实际 {page_size}");
        }
        if concurrency < 1 {
            anyhow::bail!("[kline.backfill] concurrency 必须 ≥1，实际 {concurrency}");
        }
        Ok(Self {
            interval,
            page_size,
            page_delay,
            concurrency,
        })
    }
}

/// 解析 `[ctp]` 下的枚举型配置：缺省/空串返回 `None`（由 CtpConfig 给默认），
/// 未知值启动期 fail-fast（错误信息点名配置项并列出合法取值）。
#[cfg(feature = "ctp")]
fn parse_enum_setting<T>(
    raw: &Option<String>,
    key: &str,
    allowed: &str,
    parse: fn(&str) -> Option<T>,
) -> anyhow::Result<Option<T>> {
    match raw.as_deref().map(str::trim) {
        None | Some("") => Ok(None),
        Some(v) => parse(v)
            .map(Some)
            .ok_or_else(|| anyhow::anyhow!("[ctp] {key} 非法：`{v}`（合法值 {allowed}）")),
    }
}

/// 解析可选时长字段：缺省取 `default`；裸 `"0"` 在 `allow_zero` 时映射为 ZERO；
/// 其余交给 [`trading_core::timeutil::parse_duration`]（要求带单位且 >0）。
fn parse_optional_duration(
    raw: &Option<String>,
    default: Duration,
    allow_zero: bool,
) -> anyhow::Result<Duration> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let raw = raw.trim();
    if allow_zero && raw == "0" {
        return Ok(Duration::ZERO);
    }
    trading_core::timeutil::parse_duration(raw)
}

/// Binance 配置段：当前仅承载配置基线 K线标的。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BinanceVenueConfig {
    /// 配置基线 1m K线合约（venue.toml 原值；构造基线时归一为币安原生大写口径）。
    /// 启动即向合约行情流订阅这些标的并全量落盘，与南向客户端是否在线无关。
    pub kline_symbols: Vec<String>,
}

/// Xili 模拟所配置段：端点交易所名 + 配置基线 K线标的。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XiliVenueConfig {
    /// 账户/行情使用的交易所精确名（默认 `xili`，可对应自定义端点名）。
    pub exchange: String,
    /// 启动即订阅的 1m K线合约（如 ["BTCUSDT", "cu2512"]）。
    pub kline_symbols: Vec<String>,
}

impl Default for XiliVenueConfig {
    fn default() -> Self {
        Self {
            exchange: "xili".to_string(),
            kline_symbols: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct DeribitSection {
    #[serde(default = "default_spread")]
    close_spread_max: Decimal,
    #[serde(default = "default_drift")]
    open_drift_ticks: i64,
}

impl Default for DeribitSection {
    fn default() -> Self {
        Self {
            close_spread_max: default_spread(),
            open_drift_ticks: default_drift(),
        }
    }
}

/// hyperliquid 配置段：仅滑点；缺省取默认。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct HyperliquidSection {
    #[serde(default = "default_slippage")]
    slippage: Decimal,
}

impl Default for HyperliquidSection {
    fn default() -> Self {
        Self {
            slippage: default_slippage(),
        }
    }
}

/// polymarket 配置段：三个可选端点覆盖；缺省空=官方。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct PolymarketSection {
    #[serde(default)]
    rest_base_url: String,
    #[serde(default)]
    data_base_url: String,
    #[serde(default)]
    ws_base_url: String,
}

fn default_spread() -> Decimal {
    DEFAULT_CLOSE_SPREAD_MAX.parse().unwrap()
}
fn default_drift() -> i64 {
    DEFAULT_OPEN_DRIFT_TICKS
}
fn default_slippage() -> Decimal {
    DEFAULT_HYPERLIQUID_SLIPPAGE.parse().unwrap()
}

/// 由 venue 配置构造 K线配置基线（当前仅 binance 合约作用域）。
///
/// binance 标的一律大写归一为原生口径（与 provider `normalize_instrument` 一致），
/// trim/去重/排序由 [`crate::kline::BaselineKlines::new`] 完成；空配置不产生基线。
pub fn kline_baselines(cfg: &LoadedVenueConfigs) -> Vec<crate::kline::BaselineKlines> {
    let mut out = Vec::new();
    let symbols: Vec<String> = cfg
        .binance
        .kline_symbols
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    if !symbols.is_empty() {
        out.push(crate::kline::BaselineKlines::new(
            "binance",
            trading_models::InstrumentType::Futures,
            symbols,
        ));
    }
    // xili 模拟所：符号保持配置原样（大小写敏感，mock 文件名按原样匹配）。
    let symbols: Vec<String> = cfg
        .xili
        .kline_symbols
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if !symbols.is_empty() {
        out.push(crate::kline::BaselineKlines::new(
            cfg.xili.exchange.clone(),
            trading_models::InstrumentType::Futures,
            symbols,
        ));
    }
    out
}

#[derive(Debug, Clone, PartialEq, Deserialize, Default)]
struct VenueFile {
    #[serde(default)]
    deribit: DeribitSection,
    #[serde(default)]
    hyperliquid: HyperliquidSection,
    /// Binance 段（配置基线 K线标的；缺失＝无基线）。
    #[serde(default)]
    binance: BinanceSection,
    /// Xili 模拟所段（端点名 + 配置基线 K线标的）。
    #[serde(default)]
    xili: XiliSection,
    /// K线段（历史回补）。
    #[serde(default)]
    kline: KlineSection,
    /// 通知段（告警阈值）。
    #[serde(default)]
    notify: NotifySection,
    /// 期权链段（每日快照/推送周期）。
    #[serde(default)]
    option_chain: OptionChainSection,
    /// Polymarket 段（端点覆盖）。
    #[serde(default)]
    polymarket: PolymarketSection,
    /// CTP 段（feature="ctp" 时由 registry 消费；缺失回退 vendored 缺省）。
    #[serde(default)]
    #[cfg(feature = "ctp")]
    ctp: CtpSection,
}

/// `[notify]` 原始 TOML（阈值保持百分数）。
#[derive(Debug, Clone, PartialEq, Deserialize, Default)]
struct NotifySection {
    /// deribit ROI 告警阈值（百分数，缺省 -20）。
    deribit_roi_alert_threshold_pct: Option<f64>,
    /// CTP ROI 告警阈值（百分数，缺省 -20）。
    ctp_roi_alert_threshold_pct: Option<f64>,
    /// Polymarket ROI 告警阈值（百分数）；缺省 `None` = 不告警。
    polymarket_roi_alert_threshold_pct: Option<f64>,
    /// Polymarket 到期日元数据缓存 TTL（秒，缺省 7 天）。
    polymarket_expiry_cache_ttl_secs: Option<u64>,
    /// 单轮 Gamma 查询总 deadline（毫秒，缺省/上限 10000）。
    polymarket_expiry_total_budget_ms: Option<u64>,
}

/// `[option_chain]` 原始 TOML（全部可选，缺省取默认）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct OptionChainSection {
    /// 是否启用每日快照（缺省 true）。
    enabled: Option<bool>,
    /// 每日快照标的品种（缺省 ["rb","cu"]）。
    products: Option<Vec<String>>,
    /// 快照周期（时长字符串，缺省 "60m"）。
    snapshot_interval: Option<String>,
    /// 保留天数（缺省 30）。
    retain_days: Option<u32>,
    /// 订阅推送合并周期毫秒（缺省 1000）。
    push_interval_ms: Option<u64>,
}

/// `[kline]` 段（backfill / flush 子表）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct KlineSection {
    #[serde(default)]
    backfill: BackfillSection,
    #[serde(default)]
    flush: FlushSection,
}

/// `[kline.flush]` 原始 TOML（全部可选，缺省取 store 默认）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct FlushSection {
    /// 单拍刷盘行数上限（缺省 20000）。
    max_rows: Option<usize>,
}

/// `[kline.backfill]` 原始 TOML（时长保持字符串，在 load() 中解析为 Duration）。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct BackfillSection {
    /// 自动回补轮询周期；"0"=关闭（缺省 5m）。
    interval: Option<String>,
    /// 单页根数（缺省 1000）。
    page_size: Option<usize>,
    /// 同所分页间隔（缺省 500ms；"0"=不节流）。
    page_delay: Option<String>,
    /// 每所并发上限（缺省 2）。
    concurrency: Option<usize>,
}

/// binance 配置段：仅配置基线 K线标的；全部可选，缺省为空。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct BinanceSection {
    /// 启动即订阅的 1m K线合约（建议币安原生大写，如 ["BTCUSDT"]；
    /// 小写也兼容，构造基线时统一大写归一）。
    #[serde(default)]
    kline_symbols: Vec<String>,
}

/// xili 配置段：端点交易所名 + 配置基线 K线标的；全部可选。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct XiliSection {
    /// 交易所精确名（缺省 xili）。
    #[serde(default)]
    exchange: Option<String>,
    /// 启动即订阅的 1m K线合约。
    #[serde(default)]
    kline_symbols: Vec<String>,
}

/// CTP 配置段：.so 路径/流目录/生产模式；全部可选。
#[cfg(feature = "ctp")]
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Default)]
struct CtpSection {
    trader_so: Option<String>,
    md_so: Option<String>,
    flow_path: Option<String>,
    md_front: Option<String>,
    md_account: Option<String>,
    md_anon: Option<bool>,
    md_pass_is_authcode: Option<bool>,
    /// SHFE 市价开仓穿价漂移档数（缺省用 trading-exchange 内置默认 1）。
    shfe_market_drift_ticks: Option<i64>,
    /// SHFE 平仓腿顺序：`today_first`（默认）/ `yesterday_first`；未知值启动报错。
    shfe_close_priority: Option<String>,
    /// 哪些交易所的市价单转对手价限价（缺省 ["SHFE"]；CFFEX 需加入）。
    market_limit_exchanges: Option<Vec<String>>,
    /// 哪些交易所需要显式拆平今/平昨（缺省 ["SHFE"]；CFFEX 不加）。
    close_today_yesterday_exchanges: Option<Vec<String>>,
    /// 哪些交易所按合约单笔上限拆单（缺省空 = 不拆）。
    split_max_volume_exchanges: Option<Vec<String>>,
    /// 主力选举指标：`volume` / `open_interest`（默认）；未知值启动报错。
    main_contract_criteria: Option<String>,
    /// 主力切换确认天数（默认 3；<1 启动报错）。
    main_contract_confirm_days: Option<u32>,
    /// 冷启动预设主力 `品种:合约` 列表（如 ["cu:cu2512"]）；缺省不预设。
    preset_dominants: Option<Vec<String>>,
    /// 配置基线 K线品种（如 ["cu","rb"]），默认就采集；缺省仅按客户端动态订阅。
    kline_products: Option<Vec<String>>,
    /// 冷启动合约规格种子 CSV 路径；缺省由 main 按 data-dir 补
    /// `<data>/ctp-specs/latest/instruments.csv`。
    instrument_specs_path: Option<String>,
}

/// 加载 venue 配置：文件不存在 → 全默认；存在则按字段补默认。
pub fn load(path: &Path) -> anyhow::Result<LoadedVenueConfigs> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(default_configs()),
        Err(e) => return Err(anyhow::anyhow!("读取 venue 配置失败 {path:?}: {e}")),
    };
    let parsed: VenueFile =
        toml::from_str(&text).map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    // 回补配置非法（坏时长/越界）在启动期 fail-fast。
    let backfill = KlineBackfillConfig::from_section(&parsed.kline.backfill)
        .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    // 刷盘调度非法（max_rows=0）同样启动期 fail-fast。
    let flush = KlineFlushConfig::from_section(&parsed.kline.flush)
        .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    // 通知阈值：缺省取默认；inf/nan 属非法配置，启动期 fail-fast。
    let notify = NotifyConfig::from_section(&parsed.notify)
        .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    // 期权链配置：坏时长/零周期启动期 fail-fast。
    let option_chain = OptionChainConfig::from_section(&parsed.option_chain)
        .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    #[cfg(feature = "ctp")]
    let shfe_close_priority = parse_enum_setting(
        &parsed.ctp.shfe_close_priority,
        "shfe_close_priority",
        "today_first / yesterday_first",
        trading_exchange::ctp::prep::ShfeClosePriority::parse,
    )
    .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    #[cfg(feature = "ctp")]
    let main_contract_criteria = parse_enum_setting(
        &parsed.ctp.main_contract_criteria,
        "main_contract_criteria",
        "volume / open_interest",
        trading_exchange::ctp::dominant::DominantMetric::parse,
    )
    .map_err(|e| anyhow::anyhow!("解析 venue 配置 {path:?}: {e}"))?;
    #[cfg(feature = "ctp")]
    if let Some(n) = parsed.ctp.main_contract_confirm_days {
        if n < 1 {
            anyhow::bail!(
                "解析 venue 配置 {path:?}: [ctp] main_contract_confirm_days 必须 ≥1，实际 {n}"
            );
        }
    }
    #[cfg(feature = "ctp")]
    let market_limit_exchanges = parsed.ctp.market_limit_exchanges.clone();
    #[cfg(feature = "ctp")]
    let close_today_yesterday_exchanges = parsed.ctp.close_today_yesterday_exchanges.clone();
    #[cfg(feature = "ctp")]
    let split_max_volume_exchanges = parsed.ctp.split_max_volume_exchanges.clone();
    Ok(LoadedVenueConfigs {
        deribit: PrepConfig {
            drift_ticks: parsed.deribit.open_drift_ticks,
            spread_threshold: parsed.deribit.close_spread_max,
        },
        hyperliquid: HyperliquidConfig {
            slippage: parsed.hyperliquid.slippage,
        },
        polymarket: PolymarketConfig {
            rest_base_url: parsed.polymarket.rest_base_url,
            data_base_url: parsed.polymarket.data_base_url,
            ws_base_url: parsed.polymarket.ws_base_url,
        },
        binance: BinanceVenueConfig {
            kline_symbols: parsed.binance.kline_symbols,
        },
        xili: XiliVenueConfig {
            exchange: parsed
                .xili
                .exchange
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "xili".to_string()),
            kline_symbols: parsed.xili.kline_symbols,
        },
        kline: KlineConfig { backfill, flush },
        notify,
        option_chain,
        #[cfg(feature = "ctp")]
        ctp: {
            let mut cfg = trading_exchange::ctp::from_values(
                parsed.ctp.trader_so,
                parsed.ctp.md_so,
                parsed.ctp.flow_path,
                parsed.ctp.md_front,
                parsed.ctp.md_account,
                parsed.ctp.md_anon,
                parsed.ctp.md_pass_is_authcode,
                parsed.ctp.shfe_market_drift_ticks,
                shfe_close_priority,
                main_contract_criteria,
                parsed.ctp.main_contract_confirm_days,
                parsed.ctp.preset_dominants,
                parsed.ctp.kline_products,
                parsed
                    .ctp
                    .instrument_specs_path
                    .map(std::path::PathBuf::from),
            );
            if let Some(v) = market_limit_exchanges {
                cfg = cfg.with_market_limit_exchanges(v);
            }
            if let Some(v) = close_today_yesterday_exchanges {
                cfg = cfg.with_close_today_yesterday_exchanges(v);
            }
            if let Some(v) = split_max_volume_exchanges {
                cfg = cfg.with_split_max_volume_exchanges(v);
            }
            cfg
        },
    })
}

/// 默认配置（文件缺失时）。
pub fn default_configs() -> LoadedVenueConfigs {
    LoadedVenueConfigs {
        deribit: PrepConfig {
            drift_ticks: DEFAULT_OPEN_DRIFT_TICKS,
            spread_threshold: default_spread(),
        },
        hyperliquid: HyperliquidConfig {
            slippage: default_slippage(),
        },
        polymarket: PolymarketConfig::default(),
        binance: BinanceVenueConfig::default(),
        xili: XiliVenueConfig::default(),
        kline: KlineConfig {
            backfill: KlineBackfillConfig::default(),
            flush: KlineFlushConfig::default(),
        },
        notify: NotifyConfig::default(),
        option_chain: OptionChainConfig::default(),
        #[cfg(feature = "ctp")]
        ctp: trading_exchange::ctp::from_values(
            None, None, None, None, None, None, None, None, None, None, None, None, None, None,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_yields_defaults() {
        let cfg = load(Path::new("/nonexistent/venue.toml")).expect("ok");
        assert_eq!(cfg.deribit, default_configs().deribit);
        assert_eq!(cfg.deribit.drift_ticks, 5);
        assert_eq!(cfg.deribit.spread_threshold, "0.005".parse().unwrap());
        // hyperliquid 缺省 0.05。
        assert_eq!(cfg.hyperliquid.slippage, "0.05".parse().unwrap());
        // 默认即官方端点（空覆盖经 PolymarketConfig::endpoints 回落官方）。
        let e = default_configs().polymarket.endpoints();
        assert_eq!(e.rest, "https://clob.polymarket.com");
        assert_eq!(e.data_rest, "https://data-api.polymarket.com");
    }

    #[test]
    fn parses_hyperliquid_slippage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[hyperliquid]\nslippage = \"0.02\"\n").unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(cfg.hyperliquid.slippage, "0.02".parse().unwrap());
        // deribit 段缺失仍取默认。
        assert_eq!(cfg.deribit.drift_ticks, 5);
    }

    #[test]
    fn parses_polymarket_endpoint_overrides() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[polymarket]\nrest_base_url = \"http://127.0.0.1:9300/\"\ndata_base_url = \"http://127.0.0.1:9301\"\nws_base_url = \"ws://127.0.0.1:9302/ws\"\n",
        )
        .unwrap();
        let cfg = load(&path).expect("ok");
        let e = cfg.polymarket.endpoints();
        // 尾斜杠被修剪，保证拼接 path 不出双斜杠。
        assert_eq!(e.rest, "http://127.0.0.1:9300");
        assert_eq!(e.data_rest, "http://127.0.0.1:9301");
        assert_eq!(e.user_ws(), "ws://127.0.0.1:9302/ws/user");
        // 未覆盖项仍为官方。
        let part = PolymarketConfig {
            rest_base_url: "http://127.0.0.1:9300".into(),
            ..Default::default()
        };
        assert_eq!(
            part.endpoints().data_rest,
            "https://data-api.polymarket.com"
        );
    }

    #[test]
    fn notify_thresholds_default_to_minus_20() {
        let cfg = load(Path::new("/nonexistent/venue.toml")).expect("ok");
        assert_eq!(cfg.notify.deribit_roi_alert_threshold_pct, -20.0);
        assert_eq!(cfg.notify.ctp_roi_alert_threshold_pct, -20.0);
        assert_eq!(
            cfg.notify.deribit_roi_alert_threshold_pct,
            DEFAULT_ROI_ALERT_THRESHOLD_PCT
        );
        assert_eq!(
            cfg.notify.ctp_roi_alert_threshold_pct,
            DEFAULT_CTP_ROI_ALERT_THRESHOLD_PCT
        );
        assert_eq!(cfg.notify.polymarket_roi_alert_threshold_pct, None);
        assert_eq!(
            cfg.notify.to_profiles().get("polymarket").alert_threshold,
            None
        );
        assert_eq!(
            cfg.notify.polymarket_expiry_cache_ttl_secs,
            7 * 24 * 60 * 60
        );
        assert_eq!(cfg.notify.polymarket_expiry_total_budget_ms, 10_000);
    }

    #[test]
    fn notify_config_to_profiles_converts_pct_to_ratio() {
        let profiles = NotifyConfig {
            deribit_roi_alert_threshold_pct: -15.0,
            ctp_roi_alert_threshold_pct: -35.0,
            polymarket_roi_alert_threshold_pct: Some(-25.0),
            polymarket_expiry_cache_ttl_secs: 604800,
            polymarket_expiry_total_budget_ms: 10_000,
        }
        .to_profiles();
        assert_eq!(
            profiles.get("deribit").alert_threshold,
            Some(Decimal::new(-15, 2))
        );
        assert_eq!(
            profiles.get("ctp").alert_threshold,
            Some(Decimal::new(-35, 2))
        );
        assert_eq!(
            profiles.get("polymarket").alert_threshold,
            Some(Decimal::new(-25, 2))
        );
    }

    #[test]
    fn parses_notify_thresholds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[notify]\nderibit_roi_alert_threshold_pct = -15\nctp_roi_alert_threshold_pct = -35\npolymarket_roi_alert_threshold_pct = -20\npolymarket_expiry_cache_ttl_secs = 123\npolymarket_expiry_total_budget_ms = 250\n",
        )
        .unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(cfg.notify.deribit_roi_alert_threshold_pct, -15.0);
        assert_eq!(cfg.notify.ctp_roi_alert_threshold_pct, -35.0);
        assert_eq!(cfg.notify.polymarket_roi_alert_threshold_pct, Some(-20.0));
        assert_eq!(cfg.notify.polymarket_expiry_cache_ttl_secs, 123);
        assert_eq!(cfg.notify.polymarket_expiry_total_budget_ms, 250);
    }

    #[test]
    fn polymarket_expiry_ttl_rejects_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[notify]\npolymarket_expiry_cache_ttl_secs = 0\n").unwrap();
        assert!(load(&path).is_err());
    }

    #[test]
    fn polymarket_expiry_total_budget_is_bounded() {
        for value in [0, 10_001] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("venue.toml");
            std::fs::write(
                &path,
                format!("[notify]\npolymarket_expiry_total_budget_ms = {value}\n"),
            )
            .unwrap();
            assert!(load(&path).is_err(), "budget {value} 必须拒绝");
        }
    }

    #[test]
    fn notify_thresholds_reject_non_finite() {
        for (key, line) in [
            ("deribit", "deribit_roi_alert_threshold_pct = nan"),
            ("ctp", "ctp_roi_alert_threshold_pct = inf"),
            ("polymarket", "polymarket_roi_alert_threshold_pct = nan"),
            ("polymarket", "polymarket_roi_alert_threshold_pct = inf"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("venue.toml");
            std::fs::write(&path, format!("[notify]\n{line}\n")).unwrap();
            assert!(load(&path).is_err(), "{key} 非有限阈值必须启动期拒绝");
        }
    }

    #[test]
    fn parses_full_sections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[deribit]\nclose_spread_max = \"0.01\"\nopen_drift_ticks = 8\n[hyperliquid]\nslippage = \"0.1\"\n",
        )
        .unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(cfg.deribit.drift_ticks, 8);
        assert_eq!(cfg.deribit.spread_threshold, "0.01".parse().unwrap());
        assert_eq!(cfg.hyperliquid.slippage, "0.1".parse().unwrap());
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn parses_ctp_shfe_drift_ticks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[ctp]\nmd_front = \"tcp://x:1\"\nshfe_market_drift_ticks = 4\n",
        )
        .unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(cfg.ctp.shfe_market_drift_ticks, 4);
        // 其他字段缺省仍成立。
        assert_eq!(cfg.ctp.md_front, "tcp://x:1");
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn ctp_drift_defaults_to_one_when_absent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[ctp]\n").unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(
            cfg.ctp.shfe_market_drift_ticks,
            trading_exchange::ctp::DEFAULT_SHFE_MARKET_DRIFT_TICKS
        );
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn ctp_exchange_sets_are_parsed_and_normalized() {
        // Arrange：三个交易所集合均显式配置，含空白/大小写噪音。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[ctp]\n\
             market_limit_exchanges = [\" shfe \", \"cffex\"]\n\
             close_today_yesterday_exchanges = [\"SHFE\"]\n\
             split_max_volume_exchanges = [\"CFFEX\"]\n",
        )
        .unwrap();

        // Act
        let cfg = load(&path).expect("ok");

        // Assert：trim + 大写归一；CFFEX 只进市价转限价与拆单，不进平今平昨。
        assert_eq!(
            cfg.ctp.market_limit_exchanges,
            vec!["SHFE".to_string(), "CFFEX".to_string()]
        );
        assert_eq!(
            cfg.ctp.close_today_yesterday_exchanges,
            vec!["SHFE".to_string()]
        );
        assert_eq!(
            cfg.ctp.split_max_volume_exchanges,
            vec!["CFFEX".to_string()]
        );
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn ctp_exchange_sets_default_when_absent() {
        // Arrange：只写空的 [ctp] 段。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[ctp]\n").unwrap();

        // Act
        let cfg = load(&path).expect("ok");

        // Assert：市价转限价/平今平昨默认 SHFE，拆单默认关闭。
        assert_eq!(cfg.ctp.market_limit_exchanges, vec!["SHFE".to_string()]);
        assert_eq!(
            cfg.ctp.close_today_yesterday_exchanges,
            vec!["SHFE".to_string()]
        );
        assert!(cfg.ctp.split_max_volume_exchanges.is_empty());
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn parses_ctp_shfe_close_priority_and_defaults_today_first() {
        use trading_exchange::ctp::ShfeClosePriority;
        let dir = tempfile::tempdir().unwrap();
        // 缺省：先平今。
        let path = dir.path().join("a.toml");
        std::fs::write(&path, "[ctp]\n").unwrap();
        assert_eq!(
            load(&path).unwrap().ctp.shfe_close_priority,
            ShfeClosePriority::TodayFirst
        );
        // 显式覆盖为先平昨（含大小写/空白容错）。
        let path = dir.path().join("b.toml");
        std::fs::write(
            &path,
            "[ctp]\nshfe_close_priority = \" Yesterday_First \"\n",
        )
        .unwrap();
        assert_eq!(
            load(&path).unwrap().ctp.shfe_close_priority,
            ShfeClosePriority::YesterdayFirst
        );
        // 空串同样取默认。
        let path = dir.path().join("c.toml");
        std::fs::write(&path, "[ctp]\nshfe_close_priority = \"\"\n").unwrap();
        assert_eq!(
            load(&path).unwrap().ctp.shfe_close_priority,
            ShfeClosePriority::TodayFirst
        );
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn invalid_ctp_shfe_close_priority_fails_fast() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "[ctp]\nshfe_close_priority = \"both\"\n").unwrap();
        let err = load(&path).unwrap_err().to_string();
        assert!(
            err.contains("shfe_close_priority"),
            "错误信息需点名配置项: {err}"
        );
        assert!(err.contains("today_first"), "错误信息需写明合法取值: {err}");
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn parses_ctp_main_contract_selection_and_defaults() {
        use trading_exchange::ctp::dominant::DominantMetric;
        let dir = tempfile::tempdir().unwrap();
        // 缺省：持仓量 + 3 日确认。
        let path = dir.path().join("a.toml");
        std::fs::write(&path, "[ctp]\n").unwrap();
        let cfg = load(&path).unwrap();
        assert_eq!(cfg.ctp.main_contract_criteria, DominantMetric::OpenInterest);
        assert_eq!(cfg.ctp.main_contract_confirm_days, 3);
        // 显式覆盖：成交量 + 1 日确认。
        let path = dir.path().join("b.toml");
        std::fs::write(
            &path,
            "[ctp]\nmain_contract_criteria = \" Volume \"\nmain_contract_confirm_days = 1\n",
        )
        .unwrap();
        let cfg = load(&path).unwrap();
        assert_eq!(cfg.ctp.main_contract_criteria, DominantMetric::Volume);
        assert_eq!(cfg.ctp.main_contract_confirm_days, 1);
    }

    #[cfg(feature = "ctp")]
    #[test]
    fn invalid_ctp_main_contract_selection_fails_fast() {
        let dir = tempfile::tempdir().unwrap();
        // 未知指标。
        let p = dir.path().join("a.toml");
        std::fs::write(&p, "[ctp]\nmain_contract_criteria = \"oi\"\n").unwrap();
        let err = load(&p).unwrap_err().to_string();
        assert!(err.contains("main_contract_criteria"), "{err}");
        assert!(err.contains("open_interest"), "{err}");
        // 确认天数 <1。
        let p = dir.path().join("b.toml");
        std::fs::write(&p, "[ctp]\nmain_contract_confirm_days = 0\n").unwrap();
        let err = load(&p).unwrap_err().to_string();
        assert!(err.contains("main_contract_confirm_days"), "{err}");
    }

    #[test]
    fn empty_file_uses_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "").unwrap();
        let cfg = load(&path).expect("ok");
        assert_eq!(cfg.deribit, default_configs().deribit);
        assert_eq!(cfg.hyperliquid, default_configs().hyperliquid);
        // binance 段缺失：基线 K线为空。
        assert!(cfg.binance.kline_symbols.is_empty());
    }

    #[test]
    fn parses_binance_kline_symbols_and_builds_baselines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[binance]\nkline_symbols = [\"btcusdt\", \"ETHUSDT\", \"btcusdt\"]\n",
        )
        .unwrap();
        let cfg = load(&path).expect("ok");
        // 配置值原样保留（不在解析层去重/改大小写）。
        assert_eq!(
            cfg.binance.kline_symbols,
            vec!["btcusdt", "ETHUSDT", "btcusdt"]
        );

        // 基线构造：归一为币安原生大写口径，去重、字典序。
        let baselines = kline_baselines(&cfg);
        assert_eq!(baselines.len(), 1);
        assert_eq!(baselines[0].venue, "binance");
        assert_eq!(baselines[0].itype, trading_models::InstrumentType::Futures);
        assert_eq!(
            baselines[0].symbols,
            vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]
        );
    }

    #[test]
    fn binance_empty_kline_symbols_yields_no_baseline() {
        // 显式空表/缺字段：不产生基线作用域。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[binance]\nkline_symbols = []\n").unwrap();
        assert!(kline_baselines(&load(&path).expect("ok")).is_empty());

        assert!(kline_baselines(&default_configs()).is_empty());
    }

    #[test]
    fn bad_toml_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "garbage =").unwrap();
        assert!(load(&path).is_err());
    }

    // ---- [kline.flush] ----

    #[test]
    fn kline_flush_defaults_to_store_default_max_rows() {
        // 缺省：与 store 层单批上限常量一致（不破坏旧配置）。
        assert_eq!(
            default_configs().kline.flush.max_rows,
            trading_store::DEFAULT_FLUSH_MAX_ROWS
        );
        let loaded = load(Path::new("/nonexistent/venue.toml")).unwrap();
        assert_eq!(
            loaded.kline.flush.max_rows,
            trading_store::DEFAULT_FLUSH_MAX_ROWS
        );
    }

    #[test]
    fn parses_kline_flush_max_rows_and_rejects_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[kline.flush]\nmax_rows = 500\n").unwrap();
        assert_eq!(load(&path).unwrap().kline.flush.max_rows, 500);

        std::fs::write(&path, "[kline.flush]\nmax_rows = 0\n").unwrap();
        assert!(load(&path).is_err(), "max_rows=0 非法，应启动期 fail-fast");
    }

    // ---- [kline.backfill] ----

    #[test]
    fn backfill_defaults_when_section_absent() {
        let cfg = default_configs();
        let b = cfg.kline.backfill;
        assert_eq!(b.interval, std::time::Duration::from_secs(300));
        assert_eq!(b.page_size, 1000);
        assert_eq!(b.page_delay, std::time::Duration::from_millis(500));
        assert_eq!(b.concurrency, 2);
        // 文件缺失同样取默认。
        let loaded = load(Path::new("/nonexistent/venue.toml")).unwrap();
        assert_eq!(loaded.kline.backfill.interval, b.interval);
    }

    #[test]
    fn parses_backfill_section() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[kline.backfill]\ninterval = \"1m\"\npage_size = 250\n\
             page_delay = \"20ms\"\nconcurrency = 4\n",
        )
        .unwrap();
        let b = load(&path).unwrap().kline.backfill;
        assert_eq!(b.interval, std::time::Duration::from_secs(60));
        assert_eq!(b.page_size, 250);
        assert_eq!(b.page_delay, std::time::Duration::from_millis(20));
        assert_eq!(b.concurrency, 4);
    }

    #[test]
    fn backfill_interval_zero_is_valid_and_disables_worker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(&path, "[kline.backfill]\ninterval = \"0\"\n").unwrap();
        let b = load(&path).unwrap().kline.backfill;
        assert_eq!(b.interval, std::time::Duration::ZERO);
    }

    #[test]
    fn backfill_invalid_values_fail_fast() {
        let dir = tempfile::tempdir().unwrap();
        // page_size 必须 ≥1。
        let p = dir.path().join("a.toml");
        std::fs::write(&p, "[kline.backfill]\npage_size = 0\n").unwrap();
        assert!(load(&p).is_err());
        // concurrency 必须 ≥1。
        let p = dir.path().join("b.toml");
        std::fs::write(&p, "[kline.backfill]\nconcurrency = 0\n").unwrap();
        assert!(load(&p).is_err());
        // 非法时长。
        let p = dir.path().join("c.toml");
        std::fs::write(&p, "[kline.backfill]\ninterval = \"abc\"\n").unwrap();
        assert!(load(&p).is_err());
        // "0s" 非法（关后台只能写无单位的 "0"），避免与正时长口径混淆。
        let p = dir.path().join("d.toml");
        std::fs::write(&p, "[kline.backfill]\ninterval = \"0s\"\n").unwrap();
        assert!(load(&p).is_err());
    }

    #[test]
    fn option_chain_defaults_and_section_parsing() {
        let defaults = default_configs().option_chain;
        assert!(defaults.enabled);
        assert_eq!(defaults.products, vec!["rb".to_string(), "cu".to_string()]);
        assert_eq!(defaults.snapshot_interval, Duration::from_secs(3600));
        assert_eq!(defaults.retain_days, 30);
        assert_eq!(defaults.push_interval_ms, 1000);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("venue.toml");
        std::fs::write(
            &path,
            "[option_chain]\nenabled = false\nproducts = [\" cu \", \"rb\", \"cu\", \"\"]\nsnapshot_interval = \"15m\"\nretain_days = 7\npush_interval_ms = 250\n",
        )
        .unwrap();
        let cfg = load(&path).unwrap().option_chain;
        assert!(!cfg.enabled);
        assert_eq!(cfg.products, vec!["cu".to_string(), "rb".to_string()]);
        assert_eq!(cfg.snapshot_interval, Duration::from_secs(900));
        assert_eq!(cfg.retain_days, 7);
        assert_eq!(cfg.push_interval_ms, 250);
    }

    #[test]
    fn option_chain_invalid_values_fail_fast() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("a.toml");
        std::fs::write(&p, "[option_chain]\nsnapshot_interval = \"0\"\n").unwrap();
        assert!(load(&p).is_err());
        let p = dir.path().join("b.toml");
        std::fs::write(&p, "[option_chain]\npush_interval_ms = 0\n").unwrap();
        assert!(load(&p).is_err());
        let p = dir.path().join("c.toml");
        std::fs::write(&p, "[option_chain]\nsnapshot_interval = \"abc\"\n").unwrap();
        assert!(load(&p).is_err());
    }
}
