//! Hyperliquid 账户私有 WS（无 token，订阅靠 user 参数）：
//! 一条连接订阅 `orderUpdates` 与 `clearinghouseState`，**读到即推**（坑1），
//! Ping/看门狗保活、断线退避重连，重连后先补一次全量脏信号。
//!
//! - orderUpdates.data[]：每个订单更新 → AccountEvent::Order（推进状态机）；
//! - clearinghouseState 帧 → AccountEvent::Account（仓位脏信号，真值再走 REST）。
//!
//! Hyperliquid 用户数据流连接（含已知坑点的处理）。

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use futures_util::SinkExt;
use rust_decimal::Decimal;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::{AccountDirty, AccountEvent, OrderPositionSide, OrderState};
use crate::backoff::ReconnectBackoff;
use crate::heartbeat::{Heartbeat, HeartbeatAction};

/// 主动 Ping / 空闲上限（与 deribit 用户流同口径 15s/45s）。
const PING_INTERVAL: Duration = Duration::from_secs(15);
const IDLE_TIMEOUT: Duration = Duration::from_secs(45);

/// 终态补价尝试次数（含首次）与退避间隔；补价走有界异步队列 + 有界并发 +
/// 单次短超时，读帧循环本身不做 HTTP，不阻塞后续 WS 帧/心跳/对账。
const FILL_RESOLVE_ATTEMPTS: usize = 3;
const FILL_RESOLVE_BACKOFF: [Duration; FILL_RESOLVE_ATTEMPTS - 1] =
    [Duration::from_millis(150), Duration::from_millis(400)];
const FILL_RESOLVE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FRAME_RESOLVE_CONCURRENCY: usize = 4;
const RESOLVE_QUEUE_CAPACITY: usize = 256;

/// 终态订单的真实成交均价解析器（适配层注入；均走只读 `/info` 成交查询）。
#[async_trait::async_trait]
pub(crate) trait FillPriceResolver: Send + Sync {
    async fn resolve_fill_avg(
        &self,
        oid: u64,
        order_ts_ms: Option<i64>,
        expected_qty: Option<Decimal>,
    ) -> anyhow::Result<Option<Decimal>>;

    /// 成交查询重试耗尽后按该单立即 REST 重查终态（默认不提供；适配层实现）。
    async fn resolve_terminal_via_rest(&self, state: &OrderState) -> Option<OrderState> {
        let _ = state;
        None
    }
}

/// JSON 字段（字符串或数字）→ Decimal。
fn dec_field(v: Option<&Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        Value::String(s) => s.parse().ok(),
        Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

fn int_field(v: Option<&Value>) -> Option<i64> {
    v.and_then(|x| match x {
        Value::String(s) => s.trim().parse().ok(),
        Value::Number(_) => x
            .as_i64()
            .or_else(|| x.as_u64().and_then(|n| i64::try_from(n).ok()))
            .or_else(|| x.to_string().parse().ok()),
        _ => None,
    })
}

/// 单条 orderUpdate（status + order）→ OrderState + 订单时间。
///
/// `orderUpdates` 的 `BasicOrder` 只有委托限价 `limitPx`，没有成交均价；
/// 成交均价必须由成交明细（`userFillsByTime` 按 `oid` 聚合）补充，禁止用
/// `limitPx`/mid/mark 冒充。
#[derive(Debug, Clone)]
struct ParsedOrderUpdate {
    state: OrderState,
    order_ts_ms: Option<i64>,
}

fn map_order_update(v: &Value) -> Option<ParsedOrderUpdate> {
    let order = v.get("order")?;
    let status = crate::hyperliquid::venue::map_order_status(
        v.get("status").and_then(|x| x.as_str()).unwrap_or(""),
    );
    let instrument = order.get("coin").and_then(|x| x.as_str())?.to_string();
    // BasicOrder.sz=剩余量、origSz=原始量；成交量 = origSz − sz。
    let orig = dec_field(order.get("origSz")).unwrap_or(Decimal::ZERO);
    let left = dec_field(order.get("sz")).unwrap_or(Decimal::ZERO);
    let order_ts_ms =
        int_field(order.get("timestamp")).or_else(|| int_field(v.get("statusTimestamp")));
    Some(ParsedOrderUpdate {
        state: OrderState {
            client_order_id: order
                .get("cloid")
                .and_then(|x| x.as_str())
                .map(str::to_string),
            exchange_order_id: order
                .get("oid")
                .and_then(crate::hyperliquid::fills::oid_string),
            instrument,
            status,
            filled_quantity: (orig - left).max(Decimal::ZERO),
            average_price: None,
            position_side: OrderPositionSide::Both,
            venue_extra: None,
        },
        order_ts_ms,
    })
}

/// 一帧解析出的内部条目：普通事件，或待补真实成交均价的订单回报。
#[derive(Debug)]
enum FrameItem {
    Event(AccountEvent),
    Order(ParsedOrderUpdate),
}

fn parse_frame(raw: &str) -> Option<Vec<FrameItem>> {
    let v: Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(_) => return None,
    };
    match v.get("channel").and_then(|x| x.as_str()) {
        Some("orderUpdates") => {
            let mut out = Vec::new();
            if let Some(items) = v.get("data").and_then(|x| x.as_array()) {
                for item in items {
                    if let Some(order) = map_order_update(item) {
                        out.push(FrameItem::Order(order));
                    }
                }
            }
            Some(out)
        }
        Some("clearinghouseState") => Some(vec![FrameItem::Event(AccountEvent::Account(
            AccountDirty::default(),
        ))]),
        _ => Some(vec![]),
    }
}

/// 纯解析（无网络）为事件列表：
/// - orderUpdates：data[] 逐条转 Order（average_price 留空，真实价由连接层补）；
/// - clearinghouseState：一条全量脏信号（真值再走 REST）；
/// - 其他帧（subscriptionResponse）：空列表；坏 JSON：None。
#[cfg(test)]
pub(crate) fn parse_message(raw: &str) -> Option<Vec<AccountEvent>> {
    parse_frame(raw).map(|items| {
        items
            .into_iter()
            .map(|item| match item {
                FrameItem::Event(e) => e,
                FrameItem::Order(o) => AccountEvent::Order(o.state),
            })
            .collect()
    })
}

/// 终态订单状态是否可直接送入状态机：必须是终态；需要成交价时须为正的真实均价。
fn terminal_state_ready(state: &OrderState) -> bool {
    state.status.is_terminal()
        && (!crate::hyperliquid::venue::terminal_order_needs_fill_price(state)
            || matches!(state.average_price, Some(p) if p > Decimal::ZERO))
}

/// 真实成交均价查询：带单次短超时与有界退避重试；空/非正/错误/超时均视为失败。
async fn resolve_fill_with_retry(
    resolver: &Arc<dyn FillPriceResolver>,
    oid: u64,
    order_ts_ms: Option<i64>,
    expected_qty: Option<Decimal>,
    backoff: &[Duration],
    timeout: Duration,
) -> anyhow::Result<Option<Decimal>> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..=backoff.len() {
        if attempt > 0 {
            tokio::time::sleep(backoff[attempt - 1]).await;
        }
        let res = match tokio::time::timeout(
            timeout,
            resolver.resolve_fill_avg(oid, order_ts_ms, expected_qty),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(anyhow::anyhow!("成交明细查询超时")),
        };
        match res {
            Ok(Some(price)) if price > Decimal::ZERO => return Ok(Some(price)),
            Ok(_) => {
                last_err = None;
                tracing::warn!(
                    oid,
                    attempt = attempt + 1,
                    "hyperliquid 终态订单成交明细为空或非正，准备重试"
                );
            }
            Err(e) => {
                tracing::warn!(
                    oid,
                    attempt = attempt + 1,
                    error = %e,
                    "hyperliquid 终态订单成交明细查询失败，准备重试"
                );
                last_err = Some(e);
            }
        }
    }
    match last_err {
        Some(e) => Err(e),
        None => Ok(None),
    }
}

/// 补齐单条终态订单真实成交均价：有界重试后仍失败/为空，则立即 REST 重查一次
/// （不等默认 60s 对账 tick）；REST 仍无可用价格则抑制该事件，绝不写入 0/错价。
async fn resolve_order_update_with(
    mut update: ParsedOrderUpdate,
    resolver: &Arc<dyn FillPriceResolver>,
    backoff: &[Duration],
    timeout: Duration,
) -> Option<AccountEvent> {
    let order_ts_ms = update.order_ts_ms;
    let state = &mut update.state;
    if !crate::hyperliquid::venue::terminal_order_needs_fill_price(state) {
        return Some(AccountEvent::Order(update.state));
    }
    let oid = state
        .exchange_order_id
        .as_deref()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let filled = match oid {
        Some(oid) => {
            resolve_fill_with_retry(
                resolver,
                oid,
                order_ts_ms,
                Some(state.filled_quantity),
                backoff,
                timeout,
            )
            .await
        }
        None => {
            tracing::warn!(
                instrument = %state.instrument,
                "hyperliquid 终态订单缺少可用 oid，尝试 REST 重查"
            );
            Err(anyhow::anyhow!("缺少可用 oid"))
        }
    };
    match filled {
        Ok(Some(price)) if price > Decimal::ZERO => {
            state.average_price = Some(price);
            Some(AccountEvent::Order(update.state))
        }
        _ => {
            if let Some(mut rest) = resolver.resolve_terminal_via_rest(state).await {
                // REST 响应可能缺 cloid/量：保留 WS 事件里的订单身份与累计成交量。
                if rest.client_order_id.is_none() {
                    rest.client_order_id = state.client_order_id.clone();
                }
                if rest.exchange_order_id.is_none() {
                    rest.exchange_order_id = state.exchange_order_id.clone();
                }
                if rest.instrument.is_empty() {
                    rest.instrument = state.instrument.clone();
                }
                if rest.filled_quantity < state.filled_quantity {
                    rest.filled_quantity = state.filled_quantity;
                }
                if terminal_state_ready(&rest) {
                    return Some(AccountEvent::Order(rest));
                }
                tracing::warn!(
                    instrument = %rest.instrument,
                    status = ?rest.status,
                    "hyperliquid REST 重查仍未取得可用成交价，抑制终态事件"
                );
            } else {
                tracing::warn!(
                    instrument = %state.instrument,
                    "hyperliquid 终态补价重试耗尽且 REST 重查无果，抑制终态事件等待后续对账"
                );
            }
            None
        }
    }
}

/// 测试/直接调用：对单帧条目补齐终态价格。
#[cfg(test)]
async fn resolve_item_with(
    item: FrameItem,
    resolver: &Arc<dyn FillPriceResolver>,
    backoff: &[Duration],
    timeout: Duration,
) -> Option<AccountEvent> {
    match item {
        FrameItem::Event(e) => Some(e),
        FrameItem::Order(o) => resolve_order_update_with(o, resolver, backoff, timeout).await,
    }
}

/// 读帧路由：普通事件立即返回；需补价的终态订单投入有界异步队列（不阻塞读帧）。
fn route_frame_items(
    items: Vec<FrameItem>,
    job_tx: &tokio::sync::mpsc::Sender<ParsedOrderUpdate>,
) -> Vec<AccountEvent> {
    let mut immediate = Vec::new();
    for item in items {
        match item {
            FrameItem::Event(e) => immediate.push(e),
            FrameItem::Order(o)
                if crate::hyperliquid::venue::terminal_order_needs_fill_price(&o.state) =>
            {
                if let Err(e) = job_tx.try_send(o) {
                    tracing::warn!(
                        error = %e,
                        "hyperliquid 终态补价队列繁忙，暂不推进该终态事件等待后续对账"
                    );
                }
            }
            FrameItem::Order(o) => immediate.push(AccountEvent::Order(o.state)),
        }
    }
    immediate
}

/// 后台补价 worker：从有界队列取终态订单，有界并发补齐后发往事件输出通道。
async fn run_resolver_worker(
    job_rx: tokio::sync::mpsc::Receiver<ParsedOrderUpdate>,
    out_tx: tokio::sync::mpsc::Sender<AccountEvent>,
    resolver: Arc<dyn FillPriceResolver>,
    backoff: Vec<Duration>,
    timeout: Duration,
) {
    let backoff = Arc::new(backoff);
    futures_util::stream::unfold(job_rx, |mut rx| async move {
        rx.recv().await.map(|job| (job, rx))
    })
    .map(|job| {
        let resolver = Arc::clone(&resolver);
        let backoff = Arc::clone(&backoff);
        async move { resolve_order_update_with(job, &resolver, &backoff, timeout).await }
    })
    .buffer_unordered(MAX_FRAME_RESOLVE_CONCURRENCY)
    .filter_map(std::future::ready)
    .for_each(|ev| {
        let out_tx = out_tx.clone();
        async move {
            let _ = out_tx.send(ev).await;
        }
    })
    .await;
}

/// 建立账户事件流：退避「重连」，每条连接读帧即推。
pub(crate) fn connect(
    url: &'static str,
    address: String,
    resolver: Arc<dyn FillPriceResolver>,
) -> anyhow::Result<BoxStream<'static, AccountEvent>> {
    let outer = futures_util::stream::unfold(ReconnectBackoff::new(), move |mut backoff| {
        let url = url.to_string();
        let address = address.clone();
        let resolver = Arc::clone(&resolver);
        async move {
            if let Some(wait) = backoff.next_wait() {
                tokio::time::sleep(wait).await;
            }
            let conn = match run_conn(&url, &address, resolver).await {
                Ok(conn) => conn,
                Err(e) => {
                    tracing::warn!(error = %e, "hyperliquid 账户 WS 失败，将重连");
                    Box::pin(futures_util::stream::empty())
                }
            };
            backoff.note_retry();
            Some((conn, backoff))
        }
    })
    .flatten();
    Ok(Box::pin(outer))
}

/// 单条连接：建连 → 订阅 orderUpdates/clearinghouseState → 首帧脏信号 + 读帧流。
async fn run_conn(
    url: &str,
    address: &str,
    resolver: Arc<dyn FillPriceResolver>,
) -> anyhow::Result<BoxStream<'static, AccountEvent>> {
    let mut ws = crate::ws::connect(url).await?;
    for subscription_type in ["orderUpdates", "clearinghouseState"] {
        let msg = serde_json::json!({
            "method": "subscribe",
            "subscription": {"type": subscription_type, "user": address},
        });
        ws.send(WsMessage::Text(msg.to_string().into())).await?;
    }

    let (job_tx, job_rx) = tokio::sync::mpsc::channel::<ParsedOrderUpdate>(RESOLVE_QUEUE_CAPACITY);
    let (out_tx, out_rx) = tokio::sync::mpsc::channel::<AccountEvent>(RESOLVE_QUEUE_CAPACITY);
    tokio::spawn(run_resolver_worker(
        job_rx,
        out_tx,
        resolver,
        FILL_RESOLVE_BACKOFF.to_vec(),
        FILL_RESOLVE_TIMEOUT,
    ));

    // 连接建立后先补一次全量脏信号（重连同样补发）。
    let head = futures_util::stream::once(std::future::ready(AccountEvent::Account(
        AccountDirty::default(),
    )));

    let frames = futures_util::stream::unfold(
        (ws, Heartbeat::new(PING_INTERVAL, IDLE_TIMEOUT), job_tx),
        |(mut ws, mut hb, job_tx)| async move {
            let next = match read_frame(&mut ws, &mut hb, &job_tx).await {
                FrameOutcome::End => return None,
                FrameOutcome::Skip => None,
                FrameOutcome::Events(evs) => Some(evs),
            };
            Some((next, (ws, hb, job_tx)))
        },
    )
    // unfold 产出 Option<Vec<AccountEvent>>：滤掉 None，再把 Vec 拍平为逐条事件。
    .filter_map(std::future::ready)
    .flat_map(futures_util::stream::iter);

    // 后台补价结果流：连接结束时 job_tx 随 unfold 状态释放，worker 排空队列后
    // 释放 out_tx，本流随之结束。
    let resolved = futures_util::stream::unfold(out_rx, |mut rx| async move {
        rx.recv().await.map(|ev| (ev, rx))
    });

    Ok(Box::pin(
        head.chain(futures_util::stream::select(frames, resolved)),
    ))
}

/// 读帧结果三态：连接结束 / 无业务事件 / 解析出若干事件。
enum FrameOutcome {
    End,
    Skip,
    Events(Vec<AccountEvent>),
}

/// 读并处理下一帧：心跳驱动超时、回 Pong、解析订阅帧。
async fn read_frame(
    ws: &mut crate::ws::WsStream,
    hb: &mut Heartbeat,
    job_tx: &tokio::sync::mpsc::Sender<ParsedOrderUpdate>,
) -> FrameOutcome {
    let wait = hb.deadline();
    let frame = match tokio::time::timeout(wait, ws.next()).await {
        Ok(Some(frame)) => {
            hb.on_frame();
            match frame {
                Ok(f) => f,
                Err(e) => {
                    tracing::warn!(error = %e, "hyperliquid 账户 WS 帧错误，重连");
                    return FrameOutcome::End;
                }
            }
        }
        Ok(None) => return FrameOutcome::End,
        Err(_) => match hb.advance(wait) {
            HeartbeatAction::Ping => {
                if ws.send(WsMessage::Ping(Default::default())).await.is_err() {
                    return FrameOutcome::End;
                }
                return FrameOutcome::Skip;
            }
            HeartbeatAction::Timeout => return FrameOutcome::End,
            HeartbeatAction::Wait => return FrameOutcome::Skip,
        },
    };

    let text = match frame {
        WsMessage::Text(t) => t,
        WsMessage::Ping(p) => {
            if ws.send(WsMessage::Pong(p)).await.is_err() {
                return FrameOutcome::End;
            }
            return FrameOutcome::Skip;
        }
        WsMessage::Close(_) => return FrameOutcome::End,
        _ => return FrameOutcome::Skip,
    };

    match parse_frame(&text) {
        Some(items) => {
            let evs = route_frame_items(items, job_tx);
            if evs.is_empty() {
                FrameOutcome::Skip
            } else {
                FrameOutcome::Events(evs)
            }
        }
        None => FrameOutcome::Skip,
    }
}

#[cfg(test)]
mod parse_tests {
    use super::*;
    use crate::api::OrderPositionSide;
    use trading_models::OrderStatus;

    #[test]
    fn parses_order_updates_frame() {
        let raw = r#"{"channel":"orderUpdates","data":[
          {"order":{"coin":"BTC","side":"B","limitPx":"80000","sz":"0","origSz":"0.001","oid":1,"timestamp":5,"cloid":"0xclient"},
           "status":"filled","statusTimestamp":9}
        ]}"#;
        let evs = parse_message(raw).expect("parsed");
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            AccountEvent::Order(o) => {
                assert_eq!(o.client_order_id.as_deref(), Some("0xclient"));
                assert_eq!(o.exchange_order_id.as_deref(), Some("1"));
                assert_eq!(o.instrument, "BTC");
                assert_eq!(o.status, OrderStatus::Filled);
                // 成交量 = origSz − sz = 0.001。
                assert_eq!(o.filled_quantity, Decimal::from_str_exact("0.001").unwrap());
                // BasicOrder 的 limitPx 是委托限价，绝不是成交均价。
                assert_eq!(o.average_price, None);
                assert_eq!(o.position_side, OrderPositionSide::Both);
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
    }

    #[test]
    fn resting_order_update_maps_to_new() {
        let raw = r#"{"channel":"orderUpdates","data":[
          {"order":{"coin":"ETH","side":"A","limitPx":"2000","sz":"1","origSz":"1","oid":7,"timestamp":5},
           "status":"open","statusTimestamp":9}
        ]}"#;
        let evs = parse_message(raw).expect("parsed");
        match &evs[0] {
            AccountEvent::Order(o) => {
                assert_eq!(o.status, OrderStatus::New);
                assert_eq!(o.filled_quantity, Decimal::ZERO);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn clearinghouse_state_frame_is_dirty_signal() {
        let raw = r#"{"channel":"clearinghouseState","data":{"assetPositions":[]}}"#;
        let evs = parse_message(raw).expect("parsed");
        assert_eq!(evs.len(), 1);
        // 全量脏信号：instruments 为空。
        match &evs[0] {
            AccountEvent::Account(d) => assert!(d.instruments.is_empty()),
            other => panic!("期望 Account，得到 {other:?}"),
        }
    }

    #[test]
    fn non_account_frame_or_bad_json_yields_nothing() {
        assert_eq!(
            parse_message(r#"{"channel":"subscriptionResponse"}"#)
                .expect("frame")
                .len(),
            0
        );
        assert!(parse_message("not json").is_none());
    }

    struct FixedFillResolver {
        price: Option<Decimal>,
        expect_oid: u64,
        expect_ts: Option<i64>,
        expect_qty: Option<Decimal>,
    }

    #[async_trait::async_trait]
    impl FillPriceResolver for FixedFillResolver {
        async fn resolve_fill_avg(
            &self,
            oid: u64,
            order_ts_ms: Option<i64>,
            expected_qty: Option<Decimal>,
        ) -> anyhow::Result<Option<Decimal>> {
            assert_eq!(oid, self.expect_oid);
            assert_eq!(order_ts_ms, self.expect_ts);
            assert_eq!(expected_qty, self.expect_qty);
            Ok(self.price)
        }
    }

    fn filled_raw(oid: &str) -> String {
        format!(
            r#"{{"channel":"orderUpdates","data":[
              {{"order":{{"coin":"BTC","side":"A","limitPx":"78818","sz":"0","origSz":"0.002","oid":{oid},"timestamp":123,"cloid":"0xclient"}},
               "status":"filled","statusTimestamp":999}}
            ]}}"#
        )
    }

    fn qty() -> Option<Decimal> {
        Some(Decimal::from_str_exact("0.002").unwrap())
    }

    #[tokio::test]
    async fn terminal_order_update_resolves_real_fill_avg_not_limit_px() {
        // 卖出平仓 IOC：limitPx=78818 只是委托限价，真实成交均价从成交明细解析为 82950。
        let items = parse_frame(&filled_raw("456")).expect("frame");
        assert_eq!(items.len(), 1);
        let resolver: Arc<dyn FillPriceResolver> = Arc::new(FixedFillResolver {
            price: Some("82950".parse().unwrap()),
            expect_oid: 456,
            expect_ts: Some(123),
            expect_qty: qty(),
        });
        let ev = resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[],
            Duration::from_millis(50),
        )
        .await
        .expect("应补出真实成交价并产出事件");
        match ev {
            AccountEvent::Order(o) => {
                assert_eq!(o.status, OrderStatus::Filled);
                assert_eq!(o.average_price, Some("82950".parse().unwrap()));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
    }

    #[test]
    fn string_oid_is_normalized_without_quotes() {
        let items = parse_frame(&filled_raw(r#""456""#)).expect("frame");
        match &items[0] {
            FrameItem::Order(o) => {
                assert_eq!(o.state.exchange_order_id.as_deref(), Some("456"));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
    }

    #[derive(Clone)]
    enum Reply {
        Ok(Option<Decimal>),
        Err,
        Slow(Decimal),
    }

    struct ScriptedResolver {
        replies: std::sync::Mutex<std::collections::VecDeque<Reply>>,
        calls: std::sync::atomic::AtomicUsize,
        rest: Option<OrderState>,
    }

    impl ScriptedResolver {
        fn new(replies: Vec<Reply>, rest: Option<OrderState>) -> Arc<Self> {
            Arc::new(Self {
                replies: std::sync::Mutex::new(replies.into()),
                calls: std::sync::atomic::AtomicUsize::new(0),
                rest,
            })
        }
        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn filled_rest_state(price: Decimal) -> OrderState {
        OrderState {
            client_order_id: Some("0xclient".into()),
            exchange_order_id: Some("456".into()),
            instrument: "BTC".into(),
            status: OrderStatus::Filled,
            filled_quantity: Decimal::from_str_exact("0.002").unwrap(),
            average_price: Some(price),
            position_side: OrderPositionSide::Both,
            venue_extra: None,
        }
    }

    #[async_trait::async_trait]
    impl FillPriceResolver for ScriptedResolver {
        async fn resolve_fill_avg(
            &self,
            _oid: u64,
            _order_ts_ms: Option<i64>,
            _expected_qty: Option<Decimal>,
        ) -> anyhow::Result<Option<Decimal>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Reply::Err);
            match reply {
                Reply::Ok(v) => Ok(v),
                Reply::Err => anyhow::bail!("mock /info failure"),
                Reply::Slow(price) => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok(Some(price))
                }
            }
        }

        async fn resolve_terminal_via_rest(&self, _state: &OrderState) -> Option<OrderState> {
            self.rest.clone()
        }
    }

    #[tokio::test]
    async fn resolver_err_retries_then_recovers() {
        // 第 1 次 Err、第 2 次拿到真实均价：有界重试恢复，不丢弃终态。
        let r = ScriptedResolver::new(
            vec![Reply::Err, Reply::Ok(Some("82950".parse().unwrap()))],
            None,
        );
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        let ev = resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(100),
        )
        .await
        .expect("重试后应产出事件");
        match ev {
            AccountEvent::Order(o) => {
                assert_eq!(o.average_price, Some("82950".parse().unwrap()));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
        assert_eq!(r.calls(), 2);
    }

    #[tokio::test]
    async fn resolver_timeout_retries_then_rest_fallback_recovers() {
        // 单次查询超时（慢响应）：3 次尝试均超时后立即 REST 重查并收敛。
        let r = ScriptedResolver::new(
            vec![
                Reply::Slow("82950".parse().unwrap()),
                Reply::Slow("82950".parse().unwrap()),
                Reply::Slow("82950".parse().unwrap()),
            ],
            Some(filled_rest_state("82951".parse().unwrap())),
        );
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        let ev = resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(20),
        )
        .await
        .expect("REST 重查恢复后应产出事件");
        match ev {
            AccountEvent::Order(o) => {
                assert_eq!(o.average_price, Some("82951".parse().unwrap()));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
        assert_eq!(r.calls(), 3);
    }

    #[tokio::test]
    async fn resolver_errors_exhausted_and_rest_unavailable_suppresses_event() {
        // 重试耗尽且 REST 重查无果：抑制事件（不写 0/错价、不误发通知）。
        let r = ScriptedResolver::new(vec![], None);
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        assert!(resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(100),
        )
        .await
        .is_none());
        assert_eq!(r.calls(), 3);
    }

    #[tokio::test]
    async fn resolver_empty_then_rest_fallback_recovers() {
        let r = ScriptedResolver::new(
            vec![Reply::Ok(None), Reply::Ok(None), Reply::Ok(None)],
            Some(filled_rest_state("82952".parse().unwrap())),
        );
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        let ev = resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(100),
        )
        .await
        .expect("REST 重查应恢复");
        match ev {
            AccountEvent::Order(o) => {
                assert_eq!(o.average_price, Some("82952".parse().unwrap()));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
        assert_eq!(r.calls(), 3);
    }

    #[tokio::test]
    async fn resolver_rest_fallback_preserves_ws_identity_when_missing() {
        // REST 响应缺 cloid/oid/量：保留 WS 事件里的订单身份与累计成交量，
        // 否则事件无法路由到本地订单。
        let mut rest = filled_rest_state("82950".parse().unwrap());
        rest.client_order_id = None;
        rest.exchange_order_id = None;
        rest.filled_quantity = Decimal::ZERO;
        let r = ScriptedResolver::new(vec![Reply::Err, Reply::Err, Reply::Err], Some(rest));
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        let ev = resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(100),
        )
        .await
        .expect("REST 重查应恢复");
        match ev {
            AccountEvent::Order(o) => {
                assert_eq!(o.client_order_id.as_deref(), Some("0xclient"));
                assert_eq!(o.exchange_order_id.as_deref(), Some("456"));
                assert_eq!(o.filled_quantity, Decimal::from_str_exact("0.002").unwrap());
                assert_eq!(o.average_price, Some("82950".parse().unwrap()));
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
    }

    #[tokio::test]
    async fn resolver_rest_state_without_real_price_is_rejected() {
        // REST 返回终态但无正价：仍不得送入状态机。
        let r = ScriptedResolver::new(
            vec![Reply::Err, Reply::Err, Reply::Err],
            Some(OrderState {
                average_price: None,
                ..filled_rest_state("82950".parse().unwrap())
            }),
        );
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        let items = parse_frame(&filled_raw("456")).expect("frame");
        assert!(resolve_item_with(
            items.into_iter().next().unwrap(),
            &resolver,
            &[Duration::ZERO, Duration::ZERO],
            Duration::from_millis(100),
        )
        .await
        .is_none());
    }

    struct ConcurrencyResolver {
        active: std::sync::atomic::AtomicUsize,
        max_active: std::sync::atomic::AtomicUsize,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl FillPriceResolver for ConcurrencyResolver {
        async fn resolve_fill_avg(
            &self,
            _oid: u64,
            _order_ts_ms: Option<i64>,
            _expected_qty: Option<Decimal>,
        ) -> anyhow::Result<Option<Decimal>> {
            use std::sync::atomic::Ordering;
            self.calls.fetch_add(1, Ordering::SeqCst);
            let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(30)).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(Some("82950".parse().unwrap()))
        }
    }

    fn filled_updates(range: std::ops::Range<u64>) -> Vec<ParsedOrderUpdate> {
        range
            .map(|oid| ParsedOrderUpdate {
                state: OrderState {
                    client_order_id: Some(format!("0x{oid}")),
                    exchange_order_id: Some(oid.to_string()),
                    instrument: "BTC".into(),
                    status: OrderStatus::Filled,
                    filled_quantity: Decimal::from_str_exact("0.002").unwrap(),
                    average_price: None,
                    position_side: OrderPositionSide::Both,
                    venue_extra: None,
                },
                order_ts_ms: Some(123),
            })
            .collect()
    }

    #[tokio::test]
    async fn resolver_worker_bounds_concurrency_and_emits_all() {
        use std::sync::atomic::Ordering;
        let (job_tx, job_rx) = tokio::sync::mpsc::channel(32);
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel(32);
        for update in filled_updates(100..108) {
            job_tx.send(update).await.unwrap();
        }
        drop(job_tx);
        let r = Arc::new(ConcurrencyResolver {
            active: std::sync::atomic::AtomicUsize::new(0),
            max_active: std::sync::atomic::AtomicUsize::new(0),
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let resolver: Arc<dyn FillPriceResolver> = r.clone();
        run_resolver_worker(job_rx, out_tx, resolver, vec![], Duration::from_millis(200)).await;
        let mut ids = Vec::new();
        while let Some(ev) = out_rx.recv().await {
            match ev {
                AccountEvent::Order(o) => {
                    assert_eq!(o.average_price, Some("82950".parse().unwrap()));
                    ids.push(o.exchange_order_id.unwrap());
                }
                other => panic!("期望 Order，得到 {other:?}"),
            }
        }
        ids.sort();
        let expected: Vec<String> = (100..108).map(|i| i.to_string()).collect();
        assert_eq!(ids, expected);
        assert_eq!(r.calls.load(Ordering::SeqCst), 8);
        let max = r.max_active.load(Ordering::SeqCst);
        assert!(
            (1..=MAX_FRAME_RESOLVE_CONCURRENCY).contains(&max),
            "并发应受限，实际峰值 {max}"
        );
    }

    #[tokio::test]
    async fn frame_routing_defers_terminal_and_keeps_open_immediate() {
        let raw = r#"{"channel":"orderUpdates","data":[
          {"order":{"coin":"ETH","side":"A","limitPx":"2000","sz":"1","origSz":"1","oid":7,"timestamp":5},
           "status":"open","statusTimestamp":9},
          {"order":{"coin":"BTC","side":"A","limitPx":"78818","sz":"0","origSz":"0.002","oid":456,"timestamp":123},
           "status":"filled","statusTimestamp":999}
        ]}"#;
        let items = parse_frame(raw).expect("frame");
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let immediate = route_frame_items(items, &tx);
        assert_eq!(immediate.len(), 1);
        match &immediate[0] {
            AccountEvent::Order(o) => assert_eq!(o.status, OrderStatus::New),
            other => panic!("期望 Open Order，得到 {other:?}"),
        }
        let queued = rx.try_recv().expect("终态订单应入队");
        assert_eq!(queued.state.exchange_order_id.as_deref(), Some("456"));
    }
}
