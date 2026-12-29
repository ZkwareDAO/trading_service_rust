//! 交易所接入层 crate（trading-exchange）
//!
//! 收口各交易所（Binance、Deribit、Hyperliquid、CTP、xili 等）的行情流、交易 API、
//! 账户事件流、规则拉取与对账运行时。本 crate 只向下依赖 trading-core / trading-models，
//! 不反向依赖 trading-service；对宿主的出站需求经 [`port`] 端口倒置。
//!
//! # 统一行情流（行情 Hub + 统一 MarketDataStream）
//! - [`market`]：对外契约 [`market::MarketDataStream`]（与 `ExchangeApi` 同等级，
//!   `subscribe_prices` / `subscribe_klines`，凭证式 `Arc<dyn DesiredSource>` + guard
//!   退订），K线/价格 tick 等值类型。**每家交易所各自拥有具名 impl**：
//!   binance/deribit/hyperliquid 的 `XxxMarketStream` 与 ctp 的 `CtpMarketStream`；
//!   xili 不覆盖，取默认 Unsupported。
//! - [`market_hub`]：消费者注册表 / 全局并集 / 订阅 diff / 按 symbol 路由 /
//!   `catch_unwind` 隔离异常 sink（南向网络路由严格摘除；本地 K线桥与落盘 sink
//!   慢仅边沿告警、不摘除/panic 后自愈）（纯内核、零 channel、`Arc<Mutex>` 短临界区）。
//! - [`market_ws`]：可组合引擎 [`market_ws::WsHubEngine`]——WS 三家共用的唯一连接生命周期
//!   （退避/10s Ping/5s 传输层看门狗 20s 判死/500ms 对账/重连整体重放）与
//!   [`market_ws::WsMarketFeed`] 协议端口（各所只留协议纯函数）。引擎**自身不实现**
//!   `MarketDataStream`，由各所具名流委托，新增所内额外处理不必改引擎或上层。
//! - CTP 是单连接阻塞特例：业务兴趣 ∪ K线期望共用一条 `ctp-md` 线程，tick 按作用域
//!   分流（业务集→QuoteTable/observer 原样；K线集→`ctp::market_stream` 聚合/选举/三表）。
//!
//! 取行情流经 [`registry::ExchangeRegistry::market_stream`]（对称 `connect/build_api`）。

pub mod account_stream;
pub mod api;
pub mod backoff;
pub mod heartbeat;
/// 行情统一入口对外类型（MarketDataStream/DesiredSource/BarSink/Kline 等）。
pub mod market;
/// hub 纯内核：消费者注册表 / 全局并集 / 订阅 diff / 按 symbol 路由 / 异常 sink 摘除。
pub mod market_hub;
/// 可组合 WS 引擎 WsHubEngine（三家共用生命周期）+ WsMarketFeed 协议端口。
pub mod market_ws;
/// 期权链查询能力端口（只读；CTP 覆盖）。
pub mod option_chain;
pub mod port;
pub mod position_profile;
pub mod provider;
/// 行情预热登记表（CTP 首单缺盘口时临时并入业务兴趣）。
pub mod quote_demand;
pub mod reconcile;
pub mod registry;
pub mod runtime;
pub mod translate;
pub(crate) mod ws;

/// 各交易所适配器实现。
pub mod binance;
/// Deribit 期权适配器（与 binance 平级、同构）。
pub mod deribit;
/// Hyperliquid 永续合约适配器（与 binance/deribit 平级、同构）。
pub mod hyperliquid;
/// Polymarket 预测市场适配器（二元 outcome token CLOB；骨架对齐 hyperliquid）。
pub mod polymarket;
/// 本地模拟交易所 xili 适配器（教学案例所，与 binance 平级、同构）。
pub mod xili;

/// CTP 国内期货适配器：核心类型 + FFI 网关，仅在 feature="ctp" 下编译。
/// 运行期经 libloading 动态加载柜台 .so，路径与生产模式开关走 venue 配置。
#[cfg(feature = "ctp")]
pub mod ctp;

/// 仓位流水线档案（各交易所 VenueProvider 自描述），crate 根直接可用。
pub use position_profile::PositionProfile;
