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

/// 终态订单的真实成交均价解析器（适配层注入；均走只读 `/info` 成交查询）。
#[async_trait::async_trait]
pub(crate) trait FillPriceResolver: Send + Sync {
    async fn resolve_fill_avg(
        &self,
        oid: u64,
        order_ts_ms: Option<i64>,
    ) -> anyhow::Result<Option<Decimal>>;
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
            exchange_order_id: order.get("oid").map(|x| x.to_string()),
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

/// 终态回报补齐真实成交均价；查不到/失败时抑制该终态事件（交 REST 对账重试），
/// 避免无价或旧价终态进入状态机触发错误通知。
async fn resolve_item(
    item: FrameItem,
    resolver: &Arc<dyn FillPriceResolver>,
) -> Option<AccountEvent> {
    match item {
        FrameItem::Event(e) => Some(e),
        FrameItem::Order(ParsedOrderUpdate {
            mut state,
            order_ts_ms,
        }) => {
            if crate::hyperliquid::venue::terminal_order_needs_fill_price(&state)
                && state.average_price.is_none()
            {
                let oid = state
                    .exchange_order_id
                    .as_deref()
                    .and_then(|s| s.trim().parse::<u64>().ok());
                let Some(oid) = oid else {
                    tracing::warn!(
                        instrument = %state.instrument,
                        "hyperliquid 终态订单缺少 oid，无法核对成交均价，暂不推进终态"
                    );
                    return None;
                };
                match resolver.resolve_fill_avg(oid, order_ts_ms).await {
                    Ok(Some(price)) if price > Decimal::ZERO => {
                        state.average_price = Some(price);
                    }
                    Ok(_) => {
                        tracing::warn!(
                            oid,
                            instrument = %state.instrument,
                            "hyperliquid 终态订单成交明细为空，暂不推进终态"
                        );
                        return None;
                    }
                    Err(e) => {
                        tracing::warn!(
                            oid,
                            error = %e,
                            instrument = %state.instrument,
                            "hyperliquid 终态订单成交明细查询失败，暂不推进终态"
                        );
                        return None;
                    }
                }
            }
            Some(AccountEvent::Order(state))
        }
    }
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

    // 连接建立后先补一次全量脏信号（重连同样补发）。
    let head = futures_util::stream::once(std::future::ready(AccountEvent::Account(
        AccountDirty::default(),
    )));

    let frames = futures_util::stream::unfold(
        (ws, Heartbeat::new(PING_INTERVAL, IDLE_TIMEOUT), resolver),
        |(mut ws, mut hb, resolver)| async move {
            let next = match read_frame(&mut ws, &mut hb, &resolver).await {
                FrameOutcome::End => return None,
                FrameOutcome::Skip => None,
                FrameOutcome::Events(evs) => Some(evs),
            };
            Some((next, (ws, hb, resolver)))
        },
    )
    // unfold 产出 Option<Vec<AccountEvent>>：滤掉 None，再把 Vec 拍平为逐条事件。
    .filter_map(std::future::ready)
    .flat_map(futures_util::stream::iter);

    Ok(Box::pin(head.chain(frames)))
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
    resolver: &Arc<dyn FillPriceResolver>,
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
            let mut evs = Vec::new();
            for item in items {
                if let Some(ev) = resolve_item(item, resolver).await {
                    evs.push(ev);
                }
            }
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
    }

    #[async_trait::async_trait]
    impl FillPriceResolver for FixedFillResolver {
        async fn resolve_fill_avg(
            &self,
            oid: u64,
            order_ts_ms: Option<i64>,
        ) -> anyhow::Result<Option<Decimal>> {
            assert_eq!(oid, self.expect_oid);
            assert_eq!(order_ts_ms, self.expect_ts);
            Ok(self.price)
        }
    }

    #[tokio::test]
    async fn terminal_order_update_resolves_real_fill_avg_not_limit_px() {
        // 卖出平仓 IOC：limitPx=78818 只是委托限价，真实成交均价从成交明细解析为 82950。
        let raw = r#"{"channel":"orderUpdates","data":[
          {"order":{"coin":"BTC","side":"A","limitPx":"78818","sz":"0","origSz":"0.002","oid":456,"timestamp":123,"cloid":"0xclient"},
           "status":"filled","statusTimestamp":999}
        ]}"#;
        let items = parse_frame(raw).expect("frame");
        assert_eq!(items.len(), 1);
        let resolver: Arc<dyn FillPriceResolver> = Arc::new(FixedFillResolver {
            price: Some("82950".parse().unwrap()),
            expect_oid: 456,
            expect_ts: Some(123),
        });
        let ev = resolve_item(items.into_iter().next().unwrap(), &resolver)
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

    #[tokio::test]
    async fn terminal_order_update_without_fill_price_is_suppressed() {
        // 成交明细查不到/为空：不把 0/委托限价当作终态价格，抑制事件交 REST 重试。
        let raw = r#"{"channel":"orderUpdates","data":[
          {"order":{"coin":"BTC","side":"A","limitPx":"78818","sz":"0","origSz":"0.002","oid":456,"timestamp":123},
           "status":"filled","statusTimestamp":999}
        ]}"#;
        let items = parse_frame(raw).expect("frame");
        let resolver: Arc<dyn FillPriceResolver> = Arc::new(FixedFillResolver {
            price: None,
            expect_oid: 456,
            expect_ts: Some(123),
        });
        assert!(resolve_item(items.into_iter().next().unwrap(), &resolver)
            .await
            .is_none());
    }
}
