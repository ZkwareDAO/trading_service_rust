//! Xili 模拟所行情流：trading-service 作为客户端外连 xili-exchange 的 `/market`。
//!
//! 与账户事件流同构：一条长连接、固定退避重连、应用层心跳；差别只在载荷——
//! 这里接收已定稿 1m bar（加密货币）与 CTP tick/聚合 bar，bar 路由给
//! [`BarSink`]，tick 仅做接收观测（模拟所不参与仓位重估）。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, trace, warn};

use crate::market::{
    BarSink, DesiredSource, Kline, KlineInterval, MarketDataStream, SubscriptionGuard,
};
use crate::provider::VenueEndpoint;

/// 连接失败/对端关闭后的固定重连等待。
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// 订阅对账周期：期望集变化后最迟在此周期内下发 subscribe 帧。
const SUBSCRIBE_TICK: Duration = Duration::from_millis(500);
/// 应用层 ping 周期。
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// 长时间无帧视为死连并重连。
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// 由账户事件 WS 基址推导行情 WS（`/ws` → `/market`）。
pub fn market_url(endpoint: &VenueEndpoint) -> String {
    endpoint
        .ws_url
        .strip_suffix("/ws")
        .map(|base| format!("{base}/market"))
        .unwrap_or_else(|| format!("{}/market", endpoint.rest_base_url.trim_end_matches('/')))
}

#[derive(Debug, Deserialize)]
struct MarketMsg {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    bar: Option<BarMsg>,
    #[serde(default)]
    tick: Option<TickMsg>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct BarMsg {
    #[serde(default)]
    venue: String,
    symbol: String,
    #[serde(default)]
    interval: String,
    trading_day: u32,
    start_ms: i64,
    end_ms: i64,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: i64,
    quote_volume: Decimal,
}

impl BarMsg {
    pub(crate) fn into_kline(self, fallback_venue: &str) -> Option<Kline> {
        if !self.interval.eq_ignore_ascii_case("1m") {
            warn!(interval = %self.interval, "xili market 收到非 1m bar，忽略");
            return None;
        }
        Some(Kline {
            venue: if self.venue.trim().is_empty() {
                fallback_venue.to_string()
            } else {
                self.venue
            },
            symbol: self.symbol,
            interval: KlineInterval::M1,
            trading_day: self.trading_day,
            start_ms: self.start_ms,
            end_ms: self.end_ms,
            open: self.open,
            high: self.high,
            low: self.low,
            close: self.close,
            volume: self.volume,
            quote_volume: self.quote_volume,
            extras: BTreeMap::new(),
        })
    }
}

#[derive(Debug, Deserialize)]
struct TickMsg {
    symbol: String,
    price: Decimal,
    #[serde(default)]
    best_bid: Option<Decimal>,
    #[serde(default)]
    best_ask: Option<Decimal>,
    #[serde(default)]
    cum_volume: Decimal,
    #[serde(default)]
    cum_amount: Decimal,
    #[serde(default)]
    cum_position: Decimal,
    event_ms: i64,
    trading_day: u32,
}

struct KlineClient {
    id: u64,
    sink: Arc<dyn BarSink>,
}

struct PriceClient {
    id: u64,
    source: Arc<dyn DesiredSource>,
}

/// 进程级单例（每个 xili 端点一份）：管理订阅登记、连接任务与 bar 分发。
pub struct XiliMarketStream {
    venue: String,
    market_url: String,
    persist: Option<Arc<dyn BarSink>>,
    clients: Mutex<Vec<KlineClient>>,
    price_clients: Mutex<Vec<PriceClient>>,
    started: AtomicBool,
    next_id: AtomicU64,
    first_ticks: Mutex<HashSet<String>>,
    self_ref: Weak<XiliMarketStream>,
}

impl XiliMarketStream {
    pub fn new(
        venue: impl Into<String>,
        market_url: impl Into<String>,
        persist: Option<Arc<dyn BarSink>>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            venue: venue.into(),
            market_url: market_url.into(),
            persist,
            clients: Mutex::new(Vec::new()),
            price_clients: Mutex::new(Vec::new()),
            started: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
            first_ticks: Mutex::new(HashSet::new()),
            self_ref: weak.clone(),
        })
    }

    fn ensure_started(&self) {
        if self.started.swap(true, Ordering::Relaxed) {
            return;
        }
        let Some(stream) = self.self_ref.upgrade() else {
            warn!(venue = %self.venue, "xili market stream 无法取得自引用，连接未启动");
            return;
        };
        tokio::spawn(run_connection(stream));
    }

    /// 当前所有订阅来源的并集（去重、排序后即下发的 symbols 快照）。
    fn desired_symbols(&self) -> Vec<String> {
        let mut set = BTreeSet::new();
        for client in self.price_clients.lock().unwrap().iter() {
            for symbol in client.source.symbols() {
                let symbol = symbol.trim();
                if !symbol.is_empty() {
                    set.insert(symbol.to_string());
                }
            }
        }
        set.into_iter().collect()
    }

    fn dispatch(&self, text: &str) {
        let msg = match serde_json::from_str::<MarketMsg>(text) {
            Ok(m) => m,
            Err(e) => {
                warn!(venue = %self.venue, error = %e, payload = %text, "bad xili market message");
                return;
            }
        };
        match msg.kind.as_str() {
            "kline" => {
                if let Some(bar) = msg.bar.and_then(|b| b.into_kline(&self.venue)) {
                    self.dispatch_bar(&bar);
                }
            }
            "tick" => {
                if let Some(tick) = msg.tick {
                    trace!(
                        venue = %self.venue,
                        symbol = %tick.symbol,
                        price = %tick.price,
                        bid = ?tick.best_bid,
                        ask = ?tick.best_ask,
                        cum_volume = %tick.cum_volume,
                        cum_amount = %tick.cum_amount,
                        cum_position = %tick.cum_position,
                        event_ms = tick.event_ms,
                        trading_day = tick.trading_day,
                        "xili market tick"
                    );
                    let mut seen = self.first_ticks.lock().unwrap();
                    if seen.insert(tick.symbol.clone()) {
                        info!(
                            venue = %self.venue,
                            symbol = %tick.symbol,
                            price = %tick.price,
                            event_ms = tick.event_ms,
                            "xili CTP tick received"
                        );
                    }
                }
            }
            other => warn!(venue = %self.venue, kind = %other, "unknown xili market message"),
        }
    }

    fn dispatch_bar(&self, bar: &Kline) {
        let sinks: Vec<Arc<dyn BarSink>> = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .map(|c| Arc::clone(&c.sink))
            .collect();
        for sink in sinks {
            sink.on_bar(bar);
        }
        if let Some(persist) = &self.persist {
            persist.on_bar(bar);
        }
    }

    fn remove_kline(&self, id: u64) {
        self.clients.lock().unwrap().retain(|c| c.id != id);
    }

    fn remove_price(&self, id: u64) {
        self.price_clients.lock().unwrap().retain(|c| c.id != id);
    }
}

impl MarketDataStream for XiliMarketStream {
    fn subscribe_prices(&self, src: Arc<dyn DesiredSource>) -> anyhow::Result<SubscriptionGuard> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.price_clients
            .lock()
            .unwrap()
            .push(PriceClient { id, source: src });
        self.ensure_started();
        let weak = self.self_ref.clone();
        Ok(SubscriptionGuard::new(Box::new(move || {
            if let Some(stream) = weak.upgrade() {
                stream.remove_price(id);
            }
        })))
    }

    fn subscribe_klines(
        &self,
        src: Arc<dyn DesiredSource>,
        sink: Arc<dyn BarSink>,
    ) -> anyhow::Result<SubscriptionGuard> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // 来源登记在价格侧（连接任务只读这一张表），sink 单独登记。
        self.price_clients
            .lock()
            .unwrap()
            .push(PriceClient { id, source: src });
        self.clients.lock().unwrap().push(KlineClient { id, sink });
        self.ensure_started();
        let weak = self.self_ref.clone();
        Ok(SubscriptionGuard::new(Box::new(move || {
            if let Some(stream) = weak.upgrade() {
                stream.remove_kline(id);
                stream.remove_price(id);
            }
        })))
    }
}

async fn run_connection(stream: Arc<XiliMarketStream>) {
    loop {
        if let Err(e) = run_session(&stream).await {
            warn!(venue = %stream.venue, error = %e, "xili market stream session ended");
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn run_session(stream: &Arc<XiliMarketStream>) -> anyhow::Result<()> {
    info!(venue = %stream.venue, url = %stream.market_url, "connecting xili market stream");
    let mut ws = crate::ws::connect(&stream.market_url).await?;
    info!(venue = %stream.venue, "xili market stream connected");

    let mut subscribe_tick = tokio::time::interval(SUBSCRIBE_TICK);
    let mut ping_tick = tokio::time::interval(PING_INTERVAL);
    let mut last_sent: Vec<String> = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = subscribe_tick.tick() => {
                let desired = stream.desired_symbols();
                if desired != last_sent {
                    let payload = serde_json::json!({
                        "type": "subscribe",
                        "symbols": desired,
                    })
                    .to_string();
                    ws.send(Message::Text(payload.into()))
                        .await
                        .map_err(|e| anyhow::anyhow!("发送 subscribe 失败: {e}"))?;
                    info!(venue = %stream.venue, symbols = ?desired, "xili market subscribe sent");
                    last_sent = desired;
                }
            }
            _ = ping_tick.tick() => {
                let _ = ws.send(Message::Ping(Default::default())).await;
            }
            frame = tokio::time::timeout(IDLE_TIMEOUT, ws.next()) => match frame {
                Err(_) => return Err(anyhow::anyhow!("xili market idle timeout")),
                Ok(Some(Ok(Message::Text(text)))) => stream.dispatch(&text),
                Ok(Some(Ok(Message::Binary(bytes)))) => {
                    stream.dispatch(&String::from_utf8_lossy(&bytes));
                }
                Ok(Some(Ok(Message::Ping(p)))) => {
                    let _ = ws.send(Message::Pong(p)).await;
                }
                Ok(Some(Ok(Message::Close(_))) | None) => return Ok(()),
                Ok(Some(Err(e))) => return Err(anyhow::anyhow!("xili market read error: {e}")),
                Ok(Some(Ok(_))) => {}
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn endpoint(rest: &str) -> VenueEndpoint {
        VenueEndpoint::new("xili", rest).unwrap()
    }

    #[test]
    fn market_url_derives_from_ws_suffix() {
        assert_eq!(
            market_url(&endpoint("http://127.0.0.1:9200")),
            "ws://127.0.0.1:9200/market"
        );
        assert_eq!(
            market_url(&endpoint("https://example.test")),
            "wss://example.test/market"
        );
    }

    #[test]
    fn kline_message_maps_to_unified_kline() {
        let text = r#"{"type":"kline","bar":{"venue":"xili","symbol":"BTCUSDT","interval":"1m","trading_day":20261130,"start_ms":1798675200000,"end_ms":1798675260000,"open":80000,"high":80100,"low":79900,"close":80050,"volume":12,"quote_volume":960600.5}}"#;
        let msg: MarketMsg = serde_json::from_str(text).unwrap();
        let bar = msg.bar.unwrap().into_kline("fallback").unwrap();
        assert_eq!(bar.venue, "xili");
        assert_eq!(bar.symbol, "BTCUSDT");
        assert_eq!(bar.interval, KlineInterval::M1);
        assert_eq!(bar.close, Decimal::from_str("80050").unwrap());
        assert_eq!(bar.volume, 12);
        assert!(bar.extras.is_empty());
    }

    #[test]
    fn non_1m_bar_is_ignored() {
        let text = r#"{"type":"kline","bar":{"venue":"xili","symbol":"X","interval":"5m","trading_day":1,"start_ms":0,"end_ms":1,"open":1,"high":1,"low":1,"close":1,"volume":0,"quote_volume":0}}"#;
        let msg: MarketMsg = serde_json::from_str(text).unwrap();
        assert!(msg.bar.unwrap().into_kline("xili").is_none());
    }
}
