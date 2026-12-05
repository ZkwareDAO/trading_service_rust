//! 三家 WS 交易所（deribit / hyperliquid / binance）共用的一套 WS 行情**引擎**。
//!
//! 本模块收口连接生命周期（重连退避 / 10s Ping / 5s 看门狗 20s 判死 / 500ms 对账 /
//! 重连整体重放）与消费者注册表，产出可组合的 [`WsHubEngine`]。另提供**按所可选启用**的
//! 数据面看门狗（[`WsMarketFeed::data_idle_timeout`]）：连接与 Ping/Pong 正常、但连续
//! 超过阈值未解出所需业务数据时强制断开重连；**有 K线订阅时只认定稿 bar**（价格 tick
//! 不能替 K线频道续命），无 K线订阅时按 tick 判活。默认关闭，当前仅 Binance 启用。引擎**自身不实现**
//! [`crate::market::MarketDataStream`]：各交易所的具名流（`binance/stream.rs` 等）
//! 持有引擎、委托订阅原语并实现该 trait；所内协议差异经 [`WsMarketFeed`] 的**协议纯函数**
//! 注入（频道映射、订阅编码、帧解码、规格预热）。
//!
//! 数据流（零 channel，同 `QuoteObserver` 模式）：
//! - 驱动读帧 → `feed.decode` 得 [`PriceTick`] / [`Kline`]；
//! - 价格 tick：`feed.write_quote` 同步直写 `QuoteTable` + observer（托管摄取主路径）；
//! - 定稿 bar：[`HubRegistry::dispatch_bar`] 先通知无条件下游（按 sink 策略隔离/
//!   自愈），再按注册表路由给 K线消费者（南向严格 catch_unwind+计时摘除）。
//!
//! 订阅集每 500ms 从 [`HubRegistry`] 锁读「价格并集 ∪ K线并集」，经 `feed.reconcile`
//! 做频道 diff 后增量订阅/退订；断线重连后本地 `subscribed` 清空 → 整体重放。

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use trading_core::quote::QuoteTable;

use crate::backoff::ReconnectBackoff;
use crate::market::{BarSink, DesiredSource, Kline, PriceTick, SubscriptionGuard};
use crate::market_hub::{HubRegistry, NETWORK_SINK_BUDGET};
use crate::port::QuoteObserver;
use crate::ws::WsStream;

/// 兴趣集对账周期（三家统一）。
const RECONCILE_INTERVAL: Duration = Duration::from_millis(500);
/// 主动 Ping 间隔（空订阅也保活）。
const PING_INTERVAL: Duration = Duration::from_secs(10);
/// 看门狗检查周期。
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(5);
/// 无任何入站帧超过该时长即判死连重连。
const IDLE_TIMEOUT: Duration = Duration::from_secs(20);

/// 一轮对账产出的频道增/删（元素已是各所线上频道字符串）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChannelPlan {
    pub subscribe: Vec<String>,
    pub unsubscribe: Vec<String>,
}

impl ChannelPlan {
    pub fn is_empty(&self) -> bool {
        self.subscribe.is_empty() && self.unsubscribe.is_empty()
    }
}

/// 一帧解码结果：若干价格 tick（直写 QuoteTable）与定稿 bar（路由给 K线消费者）。
#[derive(Debug, Clone, Default)]
pub struct FeedMessage {
    pub ticks: Vec<PriceTick>,
    pub bars: Vec<Kline>,
}

impl FeedMessage {
    pub fn is_empty(&self) -> bool {
        self.ticks.is_empty() && self.bars.is_empty()
    }
}

/// 单家交易所的行情协议端口：只放**该所知识**，不含连接生命周期。
///
/// - 频道映射 / 订阅编码 / 帧解码是纯逻辑（解码为纯函数，便于单测）；
/// - [`Self::on_connect`] 做建连后一次性初始化帧（如 HL allMids）；
/// - [`Self::on_desired_async`] 做规格预热（如 deribit warm_missing_specs），允许 await/REST。
#[async_trait]
pub trait WsMarketFeed: Send + Sync {
    /// WS 地址。
    fn url(&self) -> &str;

    /// 数据面静默阈值（可选、按所启用）：
    /// Some(时长) 表示连接存活（Ping/Pong 正常）但连续该时长**未解出所需业务数据**时，
    /// 判为假活并强制断开重连：有 K线期望时只以定稿 bar 计时（价格 tick 不能续命），
    /// 无 K线期望时以 tick/bar 任一业务帧计时。
    /// None=不启用（默认，保持既有 deribit/hyperliquid 行为不变）。
    fn data_idle_timeout(&self) -> Option<Duration> {
        None
    }

    /// 建连成功后、首轮对账前的一次性初始化（如 HL 常驻 allMids）。默认无操作。
    async fn on_connect(&self, _ws: &mut WsStream) -> anyhow::Result<()> {
        Ok(())
    }

    /// 纯函数：给定当前价格/K线期望符号集与本连接已订阅频道，产出频道增删。
    fn reconcile(
        &self,
        price_symbols: &BTreeSet<String>,
        bar_symbols: &BTreeSet<String>,
        subscribed: &HashSet<String>,
    ) -> ChannelPlan;

    /// 发送增订频道（deribit 批量一帧；HL/binance 逐频道一帧）。
    async fn send_subscribe(&self, ws: &mut WsStream, channels: &[String]) -> anyhow::Result<()>;

    /// 发送退订频道。
    async fn send_unsubscribe(&self, ws: &mut WsStream, channels: &[String]) -> anyhow::Result<()>;

    /// 期望集变化时的异步副作用（规格预热等）；每轮对账在订阅前调用。默认无操作。
    async fn on_desired_async(
        &self,
        _price_symbols: &BTreeSet<String>,
        _bar_symbols: &BTreeSet<String>,
    ) {
    }

    /// 解码一帧文本为价格 tick / 定稿 bar（非订阅帧/非收盘帧返回空）。
    fn decode(&self, text: &str) -> FeedMessage;

    /// 价格 tick 同步直写 QuoteTable + observer（venue→Instrument 映射在各所实现内）。
    fn write_quote(
        &self,
        tick: &PriceTick,
        quotes: &QuoteTable,
        observer: Option<&dyn QuoteObserver>,
    );
}

/// 空闲看门狗纯判定：距最后一帧达到/超过超时即判死。
pub fn idle_dead(last_frame: Instant, now: Instant, timeout: Duration) -> bool {
    now.duration_since(last_frame) >= timeout
}

/// 桶起点 ms（UTC）→ YYYYMMDD 交易日。三家 7×24 交易所的原生 K线共用此口径。
pub fn trading_day_of_utc_ms(start_ms: i64) -> u32 {
    use chrono::TimeZone;
    chrono::Utc
        .timestamp_millis_opt(start_ms)
        .single()
        .unwrap_or_default()
        .format("%Y%m%d")
        .to_string()
        .parse()
        .unwrap_or(0)
}

/// WS 行情**引擎**：三家 WS 所共用的连接生命周期 + 消费者注册表，是一个被各所
/// **组合/委托**的库构件，自身**不实现** [`crate::market::MarketDataStream`]。
///
/// 所有权反转：各交易所在自己模块内持有本引擎并实现具名 `impl MarketDataStream`
/// （见 `binance/stream.rs` 等），把订阅原语委托到这里；交易所要加所内额外处理
/// （装饰/过滤 sink、挂第二来源等）只改自己的具名流，不必动本引擎或统一 trait。
///
/// 持注册表 + 可选驱动任务：[`WsHubEngine::spawn_hub`] 产出带连接任务的进程单例；
/// `spawn_driverless`（`#[cfg(test)]`）不起连接、仅供进程内单测。
pub struct WsHubEngine {
    hub: HubRegistry,
    /// 驱动任务（进程生命周期，不主动 abort；句柄仅持有，不 await）。
    /// driverless 构造（单测）时为 None。
    _task: Option<JoinHandle<()>>,
    /// 托管订阅凭证（系统行情 InterestSource 等），与句柄同寿，drop 才退订。
    /// std::Mutex：注册只在启动期同步 push（无 await、临界区极短）。
    managed: Mutex<Vec<SubscriptionGuard>>,
}

impl WsHubEngine {
    /// 内部构造：给定注册表与可选驱动任务。
    fn with_hub(hub: HubRegistry, task: Option<JoinHandle<()>>) -> Arc<Self> {
        Arc::new(Self {
            hub,
            _task: task,
            managed: Mutex::new(Vec::new()),
        })
    }

    /// 启动一条由 `feed` 描述协议的 WS 行情连接，返回其共享引擎单例。
    ///
    /// 驱动任务随进程生命周期运行：建连失败/断开按 [`ReconnectBackoff`] 退避重连，
    /// 重连后清空已订阅集，按当前全局并集整体重放。
    pub fn spawn_hub<F>(
        label: &'static str,
        feed: Arc<F>,
        quotes: Arc<QuoteTable>,
        observer: Option<Arc<dyn QuoteObserver>>,
    ) -> Arc<Self>
    where
        F: WsMarketFeed + 'static,
    {
        let hub = HubRegistry::new();
        let task = tokio::spawn(run_forever(label, feed, hub.clone(), quotes, observer));
        Self::with_hub(hub, Some(task))
    }

    /// 不起任何连接任务的引擎（仅进程内单测用）：注册/派发纯走 [`HubRegistry`]。
    #[cfg(test)]
    pub fn spawn_driverless() -> Arc<Self> {
        Self::with_hub(HubRegistry::new(), None)
    }

    /// 取出注册表句柄供测试注入定稿 bar（与引擎共享同一注册表）。
    #[cfg(test)]
    pub fn registry_for_test(&self) -> HubRegistry {
        self.hub.clone()
    }

    /// 登记系统行情来源，返回 drop 即退订的凭证（具名流的 `subscribe_prices` 委托此）。
    pub fn subscribe_prices(
        &self,
        src: Arc<dyn DesiredSource>,
    ) -> anyhow::Result<SubscriptionGuard> {
        Ok(self.hub.register_prices(src))
    }

    /// 登记 K线消费者（期望来源 + 定稿回调），返回 drop 即退订的凭证。
    pub fn subscribe_klines(
        &self,
        src: Arc<dyn DesiredSource>,
        sink: Arc<dyn BarSink>,
    ) -> anyhow::Result<SubscriptionGuard> {
        Ok(self.hub.register_klines(src, sink))
    }

    /// 注册一个与句柄同寿的托管系统行情来源（不返回 guard，进程期内不退订）。
    pub fn register_managed_prices(&self, src: Arc<dyn DesiredSource>) {
        let guard = self.hub.register_prices(src);
        self.managed
            .lock()
            .expect("managed guards lock")
            .push(guard);
    }

    /// 注册**持久化**无条件 bar 下游（全量落盘）：每根定稿 bar（含零订阅标的）都不经
    /// symbol 路由地通知它。进程寿命、不可注销；应在引擎 spawn 后装配期注册一次，
    /// 重复注册幂等。纯内存、不计耗时，panic 后自愈。
    pub fn register_persistent_bar_sink(&self, sink: Arc<dyn BarSink>) -> bool {
        self.hub.register_persistent_bar_sink(sink)
    }
}

/// 与旧三家 worker 同构的「退避 → 单连接 → 断开退避」外层循环。
async fn run_forever<F: WsMarketFeed>(
    label: &'static str,
    feed: Arc<F>,
    hub: HubRegistry,
    quotes: Arc<QuoteTable>,
    observer: Option<Arc<dyn QuoteObserver>>,
) {
    let mut backoff = ReconnectBackoff::new();
    loop {
        if let Some(wait) = backoff.next_wait() {
            tracing::debug!(
                stream = label,
                wait_ms = wait.as_millis() as u64,
                "market ws 退避等待后重连"
            );
            tokio::time::sleep(wait).await;
        }
        match run_connection(
            label,
            feed.as_ref(),
            &hub,
            &quotes,
            observer.as_deref(),
            &mut backoff,
        )
        .await
        {
            Ok(()) => {
                // run_connection 仅在对端正常关闭时返回 Ok；仍退避重连保活。
                tracing::warn!(stream = label, "market ws closed, reconnecting");
            }
            Err(e) => {
                tracing::warn!(stream = label, error = %e, "market ws error, reconnecting")
            }
        }
        backoff.note_retry();
    }
}

/// 单次连接：握手 → on_connect → 周期对账 / Ping / 看门狗 / 读帧，直到关闭或错误。
///
/// 连接真正建立（握手与 `on_connect` 初始化帧均成功）即把 `backoff` 归零：
/// 下次断线从 10s 重新等待，避免把秒级网络抖动放大成分钟级 bar 缺口。
async fn run_connection<F: WsMarketFeed>(
    label: &'static str,
    feed: &F,
    hub: &HubRegistry,
    quotes: &QuoteTable,
    observer: Option<&dyn QuoteObserver>,
    backoff: &mut ReconnectBackoff,
) -> anyhow::Result<()> {
    let mut ws = crate::ws::connect(feed.url()).await?;
    feed.on_connect(&mut ws).await?;
    // 握手 + 初始化帧均成功 → 视为连接建立成功，阶梯归零。
    backoff.reset();
    tracing::debug!(
        stream = label,
        url = feed.url(),
        "market ws 连接建立，退避归零"
    );
    // 本连接已订阅频道；连接重建即清空 → 下轮对账整体重放。
    let mut subscribed: HashSet<String> = HashSet::new();

    let mut reconcile_tick = tokio::time::interval(RECONCILE_INTERVAL);
    let mut ping_tick = tokio::time::interval(PING_INTERVAL);
    let mut watchdog_tick = tokio::time::interval(WATCHDOG_INTERVAL);
    let mut last_frame = Instant::now();
    // 最近一次解出 tick/bar 的时间：只有业务数据才刷新（Ping/Pong、订阅回执不算）。
    let mut last_data = Instant::now();
    // 最近一次解出定稿 bar 的时间与「当前是否期望 K线」：价格 tick 不得替 K线续命。
    let mut last_bar = Instant::now();
    let mut bar_expected = false;

    loop {
        tokio::select! {
            // 周期：锁读并集 → 预热 → 频道 diff → 增订/退订。
            _ = reconcile_tick.tick() => {
                let price_syms = hub.desired_price_symbols();
                let bar_syms = hub.desired_bar_symbols();
                // 数据面看门狗（仅按所启用）：连接假活（Ping/Pong 正常但交易所不下发
                // 业务数据）时强制断开重连。K线期望非空时**只以定稿 bar 计时**——价格
                // tick 持续在流不能替 K线频道续命（否则只丢 K线订阅的故障永远不会被判死）。
                let bar_expected_now = !bar_syms.is_empty();
                if bar_expected_now && !bar_expected {
                    // 订阅刚出现：从当前时刻开始计 K线静默，避免按建连时刻误判。
                    last_bar = Instant::now();
                }
                bar_expected = bar_expected_now;
                if let Some(timeout) = feed.data_idle_timeout() {
                    let now = Instant::now();
                    if bar_expected {
                        if idle_dead(last_bar, now, timeout) {
                            tracing::warn!(
                                stream = label,
                                age_ms = now.duration_since(last_bar).as_millis() as u64,
                                price_symbols = price_syms.len(),
                                bar_symbols = bar_syms.len(),
                                "K线数据静默（连接存活但无定稿 bar），强制重连"
                            );
                            anyhow::bail!("bar data idle, reconnecting");
                        }
                    } else if !price_syms.is_empty()
                        && idle_dead(last_data, now, timeout)
                    {
                        tracing::warn!(
                            stream = label,
                            age_ms = now.duration_since(last_data).as_millis() as u64,
                            price_symbols = price_syms.len(),
                            bar_symbols = bar_syms.len(),
                            "行情数据静默（连接存活但无 tick/bar），强制重连"
                        );
                        anyhow::bail!("market data idle, reconnecting");
                    }
                }
                feed.on_desired_async(&price_syms, &bar_syms).await;
                let plan = feed.reconcile(&price_syms, &bar_syms, &subscribed);
                if !plan.subscribe.is_empty() {
                    tracing::debug!(
                        stream = label,
                        price_symbols = price_syms.len(),
                        bar_symbols = bar_syms.len(),
                        channels = ?plan.subscribe,
                        "行情对账：增订频道"
                    );
                }
                if !plan.unsubscribe.is_empty() {
                    tracing::debug!(
                        stream = label,
                        channels = ?plan.unsubscribe,
                        "行情对账：退订频道"
                    );
                }
                if !plan.subscribe.is_empty()
                    && feed.send_subscribe(&mut ws, &plan.subscribe).await.is_ok()
                {
                    subscribed.extend(plan.subscribe.iter().cloned());
                }
                if !plan.unsubscribe.is_empty()
                    && feed.send_unsubscribe(&mut ws, &plan.unsubscribe).await.is_ok()
                {
                    for ch in &plan.unsubscribe {
                        subscribed.remove(ch);
                    }
                }
            }
            // 主动保活 Ping（即使无订阅也保持有帧）。
            _ = ping_tick.tick() => {
                ws.send(WsMessage::Ping(Default::default())).await?;
            }
            // 半开/空订阅看门狗。
            _ = watchdog_tick.tick() => {
                // 活性快照（排查假活/静默时按 5s 一条，生产 info 级不输出）。
                tracing::debug!(
                    stream = label,
                    last_frame_age_ms = last_frame.elapsed().as_millis() as u64,
                    last_data_age_ms = last_data.elapsed().as_millis() as u64,
                    last_bar_age_ms = last_bar.elapsed().as_millis() as u64,
                    bar_expected,
                    "market ws 活性快照"
                );
                if idle_dead(last_frame, Instant::now(), IDLE_TIMEOUT) {
                    anyhow::bail!("market stream idle timeout, reconnecting");
                }
            }
            // 读帧：解码 → 价格直写 / bar 路由。
            msg = ws.next() => {
                let Some(msg) = msg else { break };
                // 任意入站帧（含服务端 Ping/Pong）证明存活，刷新看门狗。
                last_frame = Instant::now();
                let text = match msg? {
                    WsMessage::Text(t) => t.as_str().to_string(),
                    WsMessage::Binary(b) => String::from_utf8_lossy(&b).to_string(),
                    WsMessage::Ping(p) => { ws.send(WsMessage::Pong(p)).await?; continue; }
                    WsMessage::Close(_) => break,
                    _ => continue,
                };
                let msg = feed.decode(&text);
                // 只有解出业务数据（tick/bar）才刷新数据面活性；Ping/Pong 已在上方刷新传输层。
                if !msg.is_empty() {
                    last_data = Instant::now();
                    tracing::debug!(
                        stream = label,
                        ticks = msg.ticks.len(),
                        bars = msg.bars.len(),
                        "market ws 业务帧解码"
                    );
                }
                // K线单独计时：价格 tick 不能替 K线频道续命。
                if !msg.bars.is_empty() {
                    last_bar = Instant::now();
                }
                for tick in &msg.ticks {
                    feed.write_quote(tick, quotes, observer);
                }
                for bar in &msg.bars {
                    // 无条件 sink 按注册策略隔离/自愈；南向路由坏/慢消费者摘除。
                    hub.dispatch_bar(bar, NETWORK_SINK_BUDGET);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_watchdog_threshold() {
        let now = Instant::now();
        let last = now - Duration::from_secs(19);
        assert!(!idle_dead(last, now, Duration::from_secs(20)));
        let last = now - Duration::from_secs(20);
        assert!(idle_dead(last, now, Duration::from_secs(20)));
        let last = now - Duration::from_secs(21);
        assert!(idle_dead(last, now, Duration::from_secs(20)));
    }

    #[test]
    fn channel_plan_empty_predicate() {
        assert!(ChannelPlan::default().is_empty());
        assert!(!ChannelPlan {
            subscribe: vec!["a".into()],
            unsubscribe: vec![],
        }
        .is_empty());
    }

    #[test]
    fn feed_message_default_is_empty() {
        assert!(FeedMessage::default().is_empty());
    }

    /// 极简 feed：指向本地端口，建连后不做任何所内初始化/频道/解码。
    struct FakeFeed {
        url: String,
        /// 数据面静默阈值；None=不启用（与 deribit/hyperliquid 默认一致）。
        data_idle: Option<Duration>,
    }

    #[async_trait]
    impl WsMarketFeed for FakeFeed {
        fn url(&self) -> &str {
            &self.url
        }
        fn data_idle_timeout(&self) -> Option<Duration> {
            self.data_idle
        }
        fn reconcile(
            &self,
            _price_symbols: &BTreeSet<String>,
            _bar_symbols: &BTreeSet<String>,
            _subscribed: &HashSet<String>,
        ) -> ChannelPlan {
            ChannelPlan::default()
        }
        async fn send_subscribe(
            &self,
            _ws: &mut WsStream,
            _channels: &[String],
        ) -> anyhow::Result<()> {
            Ok(())
        }
        async fn send_unsubscribe(
            &self,
            _ws: &mut WsStream,
            _channels: &[String],
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn decode(&self, text: &str) -> FeedMessage {
            // 约定：文本 "tick" 解出一个价格 tick，"bar" 解出一根定稿 bar，其余为空。
            match text {
                "tick" => FeedMessage {
                    ticks: vec![PriceTick {
                        symbol: "BTCUSDT".to_string(),
                        basis: crate::market::PriceBasis::Last,
                        price: rust_decimal::Decimal::ONE,
                        best_bid: None,
                        best_ask: None,
                        volume: None,
                        event_ms: 0,
                    }],
                    bars: vec![],
                },
                "bar" => FeedMessage {
                    ticks: vec![],
                    bars: vec![crate::market::Kline {
                        venue: "binance".to_string(),
                        symbol: "BTCUSDT".to_string(),
                        interval: crate::market::KlineInterval::M1,
                        trading_day: 20261205,
                        start_ms: 0,
                        end_ms: 60_000,
                        open: rust_decimal::Decimal::ONE,
                        high: rust_decimal::Decimal::ONE,
                        low: rust_decimal::Decimal::ONE,
                        close: rust_decimal::Decimal::ONE,
                        volume: 0,
                        quote_volume: rust_decimal::Decimal::ZERO,
                        extras: std::collections::BTreeMap::new(),
                    }],
                },
                _ => FeedMessage::default(),
            }
        }
        fn write_quote(
            &self,
            _tick: &PriceTick,
            _quotes: &QuoteTable,
            _observer: Option<&dyn QuoteObserver>,
        ) {
        }
    }

    /// 连接真正建立（握手 + on_connect 成功）后，退避阶梯必须归零：
    /// 否则成功连接后的下次断线仍按旧档（可达 5min）等待，把秒级抖动放大成分钟级缺口。
    #[tokio::test]
    async fn successful_connection_resets_backoff() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().unwrap().port();
        let url = format!("ws://127.0.0.1:{port}");

        let server = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                // 握手成功后立即正常关闭，让 run_connection 走 Ok(()) 返回路径。
                if let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await {
                    let _ = ws.close(None).await;
                    while let Some(Ok(_)) = ws.next().await {}
                }
            }
        });

        // 模拟一个已经多次失败、爬到 30s 档的进程（下一档本应是 60s）。
        let mut backoff = ReconnectBackoff::new();
        backoff.note_retry();
        backoff.note_retry();
        // 用 clone 窥视而**不消费** pending：reset 必须直接清空这个残留的 30s。
        assert_eq!(backoff.clone().next_wait(), Some(Duration::from_secs(30)));

        let feed = FakeFeed {
            url,
            data_idle: None,
        };
        let hub = HubRegistry::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");
        assert!(res.is_ok(), "对端正常关闭应返回 Ok: {res:?}");
        assert_eq!(backoff.next_wait(), None, "reset 应清空残留的 30s 等待档");
        // 阶梯已归零：再次断线从 10s 起（而非旧档之后的 60s）。
        backoff.note_retry();
        assert_eq!(backoff.next_wait(), Some(Duration::from_secs(10)));

        server.abort();
    }

    // ----- 数据面看门狗（仅实现了 data_idle_timeout 的 feed 启用） -----

    /// 本地 WS 服务器：握手后按 `period` 发 Ping，`hold` 后正常关闭。
    /// 模拟「传输层存活（Ping/Pong 正常）、数据面静默」的假活连接。
    async fn spawn_ping_only_server(
        hold: Duration,
        period: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::tungstenite::Message;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().unwrap().port();
        let url = format!("ws://127.0.0.1:{port}");
        let task = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                if let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await {
                    let start = Instant::now();
                    let mut tick = tokio::time::interval(period);
                    while start.elapsed() < hold {
                        tick.tick().await;
                        if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                            return;
                        }
                    }
                    let _ = ws.close(None).await;
                    // 排空关闭握手，避免对端收到 RST 而非正常关闭。
                    while let Some(Ok(_)) = ws.next().await {}
                }
            }
        });
        (url, task)
    }

    /// 本地 WS 服务器：按 `period` 发 `"tick"` 文本帧（可解出 tick），`hold` 后关闭。
    async fn spawn_tick_server(
        hold: Duration,
        period: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::tungstenite::Message;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().unwrap().port();
        let url = format!("ws://127.0.0.1:{port}");
        let task = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                if let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await {
                    let start = Instant::now();
                    let mut tick = tokio::time::interval(period);
                    while start.elapsed() < hold {
                        tick.tick().await;
                        if ws.send(Message::Text("tick".into())).await.is_err() {
                            return;
                        }
                    }
                    let _ = ws.close(None).await;
                    while let Some(Ok(_)) = ws.next().await {}
                }
            }
        });
        (url, task)
    }

    /// 本地 WS 服务器：按 `period` 发 `"bar"` 文本帧（可解出一根定稿 bar），`hold` 后关闭。
    async fn spawn_bar_server(
        hold: Duration,
        period: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::tungstenite::Message;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().unwrap().port();
        let url = format!("ws://127.0.0.1:{port}");
        let task = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                if let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await {
                    let start = Instant::now();
                    let mut tick = tokio::time::interval(period);
                    while start.elapsed() < hold {
                        tick.tick().await;
                        if ws.send(Message::Text("bar".into())).await.is_err() {
                            return;
                        }
                    }
                    let _ = ws.close(None).await;
                    while let Some(Ok(_)) = ws.next().await {}
                }
            }
        });
        (url, task)
    }

    /// 连接存活但一直没有 tick/bar：启用数据看门狗后必须强制断开重连；
    /// 且无数据期间不得 reset 退避（最小改动版保持握手 reset 语义）。
    #[tokio::test]
    async fn silent_connection_forces_data_idle_reconnect() {
        use crate::market::FixedSymbols;
        use std::sync::Arc;

        let (url, server) =
            spawn_ping_only_server(Duration::from_secs(2), Duration::from_millis(20)).await;
        let hub = HubRegistry::new();
        let _guard = hub.register_prices(Arc::new(FixedSymbols::new(vec!["BTCUSDT".into()])));
        let feed = FakeFeed {
            url,
            data_idle: Some(Duration::from_millis(250)),
        };
        let mut backoff = ReconnectBackoff::new();
        backoff.note_retry();
        backoff.note_retry(); // 已到 30s 档，用来验证「无数据不 reset」

        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        let err = res.expect_err("数据静默应触发断开重连");
        assert!(err.to_string().contains("market data idle"), "{err}");
        // 最小改动版：reset 语义未改，握手成功已归零；无数据期间不再变化。
        assert_eq!(
            backoff.clone().next_wait(),
            None,
            "握手 reset 保持原语义（本次不改退避）"
        );
        server.abort();
    }

    /// 持续有解出的 tick：数据看门狗不得误判（运行远超静默阈值仍走正常关闭）。
    #[tokio::test]
    async fn data_frames_keep_data_watchdog_quiet() {
        use crate::market::FixedSymbols;
        use std::sync::Arc;

        let (url, server) =
            spawn_tick_server(Duration::from_millis(1100), Duration::from_millis(20)).await;
        let hub = HubRegistry::new();
        let _guard = hub.register_prices(Arc::new(FixedSymbols::new(vec!["BTCUSDT".into()])));
        let feed = FakeFeed {
            url,
            data_idle: Some(Duration::from_millis(250)),
        };
        let mut backoff = ReconnectBackoff::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        assert!(res.is_ok(), "有数据帧时不应触发数据看门狗: {res:?}");
        server.abort();
    }

    /// 期望集为空（没人订阅）时，即使启用钩子也不能因无数据判死。
    #[tokio::test]
    async fn no_expected_symbols_never_triggers_data_idle() {
        let (url, server) =
            spawn_ping_only_server(Duration::from_millis(600), Duration::from_millis(20)).await;
        let hub = HubRegistry::new(); // 空期望集
        let feed = FakeFeed {
            url,
            data_idle: Some(Duration::from_millis(100)),
        };
        let mut backoff = ReconnectBackoff::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        assert!(res.is_ok(), "无订阅时不应触发数据看门狗: {res:?}");
        server.abort();
    }

    /// 未实现钩子（默认 None，如 deribit/hyperliquid）时行为完全不变：
    /// 连接不断开、也不因无数据被判死。
    #[tokio::test]
    async fn data_idle_disabled_when_feed_opt_out() {
        use crate::market::FixedSymbols;
        use std::sync::Arc;

        let (url, server) =
            spawn_ping_only_server(Duration::from_millis(700), Duration::from_millis(20)).await;
        let hub = HubRegistry::new();
        let _guard = hub.register_prices(Arc::new(FixedSymbols::new(vec!["BTCUSDT".into()])));
        let feed = FakeFeed {
            url,
            data_idle: None,
        };
        let mut backoff = ReconnectBackoff::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        assert!(res.is_ok(), "默认不启用数据看门狗: {res:?}");
        server.abort();
    }

    struct NoopSink;
    impl BarSink for NoopSink {
        fn on_bar(&self, _bar: &Kline) {}
    }

    /// 价格 tick 持续在流、但 K 线频道静默：数据看门狗不能被 tick 续命，
    /// 必须在 bar 静默阈值到期后强制重连（2026-12-05 线上事故复现）。
    #[tokio::test]
    async fn ticks_do_not_mask_bar_silence() {
        use crate::market::FixedSymbols;
        use std::sync::Arc;

        let (url, server) =
            spawn_tick_server(Duration::from_secs(2), Duration::from_millis(20)).await;
        let hub = HubRegistry::new();
        let _guard = hub.register_klines(
            Arc::new(FixedSymbols::new(vec!["BTCUSDT".into()])),
            Arc::new(NoopSink),
        );
        let feed = FakeFeed {
            url,
            data_idle: Some(Duration::from_millis(250)),
        };
        let mut backoff = ReconnectBackoff::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        let err = res.expect_err("仅价格在流时，K线静默也必须重连");
        assert!(err.to_string().contains("bar data idle"), "{err}");
        server.abort();
    }

    /// K 线帧持续到达：bar 看门狗保持安静，走正常关闭。
    #[tokio::test]
    async fn bars_keep_bar_watchdog_quiet() {
        use crate::market::FixedSymbols;
        use std::sync::Arc;

        let (url, server) =
            spawn_bar_server(Duration::from_millis(1100), Duration::from_millis(20)).await;
        let hub = HubRegistry::new();
        let _guard = hub.register_klines(
            Arc::new(FixedSymbols::new(vec!["BTCUSDT".into()])),
            Arc::new(NoopSink),
        );
        let feed = FakeFeed {
            url,
            data_idle: Some(Duration::from_millis(250)),
        };
        let mut backoff = ReconnectBackoff::new();
        let quotes = QuoteTable::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_connection("test", &feed, &hub, &quotes, None, &mut backoff),
        )
        .await
        .expect("run_connection 超时");

        assert!(res.is_ok(), "K线持续到达时不应触发看门狗: {res:?}");
        server.abort();
    }

    /// 引擎注册的无条件 sink：driverless 引擎直接派发定稿 bar 即可收到（无任何消费者）。
    #[test]
    fn engine_unconditional_sink_receives_dispatched_bar() {
        use crate::market::{FixedSymbols, KlineInterval};
        use rust_decimal::Decimal;
        use std::sync::Mutex;

        struct RecSink {
            seen: Mutex<Vec<String>>,
        }
        impl BarSink for RecSink {
            fn on_bar(&self, bar: &Kline) {
                self.seen.lock().unwrap().push(bar.symbol.clone());
            }
        }

        let engine = WsHubEngine::spawn_driverless();
        let sink = Arc::new(RecSink {
            seen: Mutex::new(Vec::new()),
        });
        engine.register_persistent_bar_sink(sink.clone());

        let bar = Kline {
            venue: "binance".into(),
            symbol: "BTCUSDT".into(),
            interval: KlineInterval::M1,
            trading_day: 20261027,
            start_ms: 0,
            end_ms: 60_000,
            open: Decimal::ONE,
            high: Decimal::ONE,
            low: Decimal::ONE,
            close: Decimal::ONE,
            volume: 1,
            quote_volume: Decimal::ONE,
            extras: std::collections::BTreeMap::new(),
        };
        // 没有任何 register_klines 消费者：无条件 sink 仍收到，且无摘除。
        assert_eq!(
            engine
                .registry_for_test()
                .dispatch_bar(&bar, Duration::from_secs(1)),
            0
        );
        assert_eq!(*sink.seen.lock().unwrap(), vec!["BTCUSDT".to_string()]);
        // 引擎仍接受正常消费者注册（无条件注册不影响既有路径）。
        let _g = engine.subscribe_klines(
            Arc::new(FixedSymbols::new(vec!["ETHUSDT".into()])),
            Arc::new(RecSink {
                seen: Mutex::new(Vec::new()),
            }),
        );
    }
}
