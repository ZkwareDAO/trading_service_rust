//! Polymarket 公共行情 WS（`/ws/market`，无认证，进程单例）。
//!
//! 订阅口径（官方文档 realtime-data，2026-12-13）：初始帧
//! `{"assets_ids":[...],"type":"market"}`；运行期用
//! `{"operation":"subscribe|unsubscribe","assets_ids":[...]}` 动态增删，
//! 应用层每 10s 发文本 `PING`。事件到行情表的写入口径：
//! * `book`：全量盘口 → 取最优档写 `Quote.book` + 推导 `mid`；
//! * `price_change`：帧内自带 `best_bid`/`best_ask` → 写 book + mid；
//! * `last_trade_price`：最新成交 → `Quote.last`；
//! * `tick_size_change`：改市场档位 → 更新规则行（下单预检即刻用新 tick）。
//!
//! 写价后回调 [`QuoteObserver`] 驱动仓位重估（二元份额价即估值价）。
//! backoff/心跳/建连复用 `ws.rs`/`backoff.rs`/`heartbeat.rs` 既有机制。

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use trading_core::order_rule::OrderRuleTable;
use trading_core::quote::{QuoteTable, QuoteUpdate};
use trading_models::{Instrument, InstrumentType, MarketKind, Venue};

use crate::backoff::ReconnectBackoff;
use crate::heartbeat::{Heartbeat, HeartbeatAction};
use crate::port::{InterestKey, MarketInterest, QuoteObserver};

/// 兴趣集 reconcile 周期（HL 同口径 500ms）。
const RECONCILE_INTERVAL: Duration = Duration::from_millis(500);
/// 应用层 PING / 空闲看门狗（文档 10s；45s 无帧判死）。
const PING_INTERVAL: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(45);

/// 一帧行情解析出的对某 token 的写价补丁。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QuotePatch {
    pub token: String,
    pub bid: Option<Decimal>,
    pub ask: Option<Decimal>,
    pub last: Option<Decimal>,
    /// tick_size_change 的新值（仅该事件非 None）。
    pub new_tick: Option<Decimal>,
}

fn json_dec(v: Option<&Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        Value::String(s) => s.parse().ok(),
        Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

/// 从盘口 JSON（WS `book` 帧或 REST `GET /book` 响应）提取最优买/卖价：
/// bids 取最大值、asks 取最小值；空数组/缺字段对应侧为 None。
pub(crate) fn parse_book_levels(v: &Value) -> (Option<Decimal>, Option<Decimal>) {
    // bids 升序/asks 降序是文档顺序，取极值更稳（不依赖排序假设）。
    let bid = v
        .get("bids")
        .and_then(|x| x.as_array())
        .and_then(|a| a.iter().filter_map(|l| json_dec(l.get("price"))).max());
    let ask = v
        .get("asks")
        .and_then(|x| x.as_array())
        .and_then(|a| a.iter().filter_map(|l| json_dec(l.get("price"))).min());
    (bid, ask)
}

/// 解析 market 帧为补丁列表；`PONG`/坏 JSON/无关帧 → None/空。
pub(crate) fn parse_frame(raw: &str) -> Option<Vec<QuotePatch>> {
    if raw.trim() == "PONG" {
        return Some(vec![]);
    }
    let v: Value = serde_json::from_str(raw).ok()?;
    match v.get("event_type").and_then(|x| x.as_str()) {
        Some("book") => {
            let token = v.get("asset_id")?.as_str()?.to_string();
            let (bid, ask) = parse_book_levels(&v);
            Some(vec![QuotePatch {
                token,
                bid,
                ask,
                last: json_dec(v.get("last_trade_price").or_else(|| v.get("price"))),
                new_tick: None,
            }])
        }
        Some("price_change") => {
            let changes = v.get("price_changes")?.as_array()?.clone();
            let mut out = Vec::with_capacity(changes.len());
            for c in changes {
                let token = c.get("asset_id")?.as_str()?.to_string();
                out.push(QuotePatch {
                    token,
                    bid: json_dec(c.get("best_bid")),
                    ask: json_dec(c.get("best_ask")),
                    last: None,
                    new_tick: None,
                });
            }
            Some(out)
        }
        Some("last_trade_price") => Some(vec![QuotePatch {
            token: v.get("asset_id")?.as_str()?.to_string(),
            bid: None,
            ask: None,
            last: json_dec(v.get("price")),
            new_tick: None,
        }]),
        Some("tick_size_change") => Some(vec![QuotePatch {
            token: v.get("asset_id")?.as_str()?.to_string(),
            bid: None,
            ask: None,
            last: None,
            new_tick: json_dec(v.get("new_tick_size")),
        }]),
        _ => Some(vec![]),
    }
}

/// 兴趣集中属于 polymarket 现货的 token 集（去重、排序，保证重放确定性）。
fn desired_tokens(keys: &[InterestKey]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for k in keys {
        if k.venue == Venue::Polymarket
            && k.kind == MarketKind::Spot
            && seen.insert(k.symbol.clone())
        {
            out.push(k.symbol.clone());
        }
    }
    out.sort();
    out
}

/// tick 变更落规则表：整行替换（克隆旧行换 tick/上下限），无行则跳过
/// （下单前的懒加载会补上）。
fn apply_tick(quotes: &OrderRuleTable, token: &str, tick: Decimal) {
    let key = trading_models::OrderRuleKey::new("polymarket", InstrumentType::Spot, token);
    let Some(row) = quotes.get(&key) else {
        return;
    };
    let mut next = (*row).clone();
    next.price_tick = Some(tick);
    next.price_min = Some(tick);
    next.price_max = Some(Decimal::ONE - tick);
    quotes.put(next);
}

/// 写价补丁进行情表并回调观察者（mid 优先作为重估驱动价）。
fn apply_patch(table: &QuoteTable, observer: Option<&dyn QuoteObserver>, patch: &QuotePatch) {
    let now = chrono::Utc::now().timestamp_millis();
    let mid = match (patch.bid, patch.ask) {
        (Some(b), Some(a)) => Some((b + a) / Decimal::TWO),
        _ => None,
    };
    // 全空补丁（如盘口清空）也要写 book=Some(空)，其余字段保留（字段级合并）。
    let has_book = patch.bid.is_some() || patch.ask.is_some();
    if !has_book && patch.last.is_none() {
        return;
    }
    let field = QuoteUpdate {
        last: patch.last,
        mark: None,
        mid,
        book: has_book.then(|| trading_models::TopOfBook::new(patch.bid, patch.ask)),
        ts_exchange_ms: now,
        ts_recv_ms: now,
    };
    let inst = Instrument::new(Venue::Polymarket, MarketKind::Spot, &patch.token);
    table.apply(&inst, field);
    if let (Some(ob), Some(price)) = (observer, mid.or(patch.last)) {
        ob.on_quote(Venue::Polymarket, MarketKind::Spot, &patch.token, price);
    }
}

/// 启动公共行情 worker（detached，随进程生命周期）。
pub(crate) fn spawn_worker(
    endpoints: crate::polymarket::endpoint::Endpoints,
    quotes: Arc<QuoteTable>,
    rules: Arc<OrderRuleTable>,
    interests: Arc<dyn MarketInterest>,
    observer: Option<Arc<dyn QuoteObserver>>,
) {
    tokio::spawn(async move {
        let mut backoff = ReconnectBackoff::new();
        loop {
            if let Some(wait) = backoff.next_wait() {
                tokio::time::sleep(wait).await;
            }
            if let Err(e) = run_worker(
                &endpoints.market_ws(),
                &quotes,
                &rules,
                interests.as_ref(),
                observer.as_deref(),
            )
            .await
            {
                tracing::warn!(error = %e, "polymarket 行情 WS 结束，重连");
            }
            backoff.note_retry();
        }
    });
}

/// 单次连接：建连 → 按兴趣集订阅 → 周期 reconcile/心跳/读帧写表。
async fn run_worker(
    url: &str,
    quotes: &QuoteTable,
    rules: &OrderRuleTable,
    interests: &dyn MarketInterest,
    observer: Option<&dyn QuoteObserver>,
) -> anyhow::Result<()> {
    let mut ws = crate::ws::connect(url).await?;
    let mut subscribed: HashSet<String> = HashSet::new();
    // 建连即按当前兴趣集全量订阅（重连整体重放，初始帧带 type）。
    let initial = desired_tokens(&interests.interests());
    if !initial.is_empty() {
        let msg = serde_json::json!({"assets_ids": initial, "type": "market"});
        ws.send(WsMessage::Text(msg.to_string().into())).await?;
        subscribed.extend(initial);
    }

    let mut reconcile_tick = tokio::time::interval(RECONCILE_INTERVAL);
    let mut hb = Heartbeat::new(PING_INTERVAL, IDLE_TIMEOUT);
    loop {
        // 心跳节拍与 IO 合一：select 超时分支发文本 PING / 判死。
        let frame = {
            let wait = hb.deadline();
            tokio::select! {
                biased;
                r = ws.next() => r,
                _ = tokio::time::sleep(wait) => {
                    match hb.advance(wait) {
                        HeartbeatAction::Ping => {
                            ws.send(WsMessage::Text("PING".into())).await?;
                            continue;
                        }
                        HeartbeatAction::Timeout => {
                            anyhow::bail!("polymarket 行情流空闲超时，重连");
                        }
                        HeartbeatAction::Wait => continue,
                    }
                }
                _ = reconcile_tick.tick() => {
                    let desired: HashSet<String> =
                        desired_tokens(&interests.interests()).into_iter().collect();
                    let to_add: Vec<String> = desired.difference(&subscribed).cloned().collect();
                    let to_remove: Vec<String> =
                        subscribed.difference(&desired).cloned().collect();
                    if !to_add.is_empty() {
                        send_assets(&mut ws, "subscribe", &to_add).await?;
                        subscribed.extend(to_add);
                    }
                    if !to_remove.is_empty() {
                        let _ = send_assets(&mut ws, "unsubscribe", &to_remove).await;
                        for t in to_remove {
                            subscribed.remove(&t);
                        }
                    }
                    continue;
                }
            }
        };
        let Some(msg) = frame else {
            break;
        };
        hb.on_frame();
        let text = match msg? {
            WsMessage::Text(t) => t,
            WsMessage::Ping(p) => {
                ws.send(WsMessage::Pong(p)).await?;
                continue;
            }
            WsMessage::Close(_) => break,
            _ => continue,
        };
        let Some(patches) = parse_frame(text.as_str()) else {
            continue;
        };
        for patch in patches {
            if let Some(tick) = patch.new_tick {
                apply_tick(rules, &patch.token, tick);
            }
            apply_patch(quotes, observer, &patch);
        }
    }
    Ok(())
}

/// 发送订阅/退订帧（初始与动态共用）。
async fn send_assets(
    ws: &mut crate::ws::WsStream,
    operation: &str,
    assets: &[String],
) -> anyhow::Result<()> {
    if assets.is_empty() {
        return Ok(());
    }
    // 首连与动态共用同一帧形：文档 operation 形态服务端同样接受 type。
    let msg = if operation == "subscribe" {
        serde_json::json!({"assets_ids": assets, "type": "market"})
    } else {
        serde_json::json!({"operation": "unsubscribe", "assets_ids": assets})
    };
    ws.send(WsMessage::Text(msg.to_string().into())).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    #[test]
    fn parse_book_levels_extracts_best_bid_ask_and_handles_empty() {
        let rest_book = serde_json::json!({
            "market": "0x747",
            "asset_id": "123",
            "bids": [{"price": "0.08", "size": "10"}, {"price": "0.09", "size": "20"}],
            "asks": [{"price": "0.99", "size": "10"}, {"price": "0.98", "size": "20"}]
        });
        assert_eq!(
            parse_book_levels(&rest_book),
            (Some(dec("0.09")), Some(dec("0.98")))
        );
        let empty = serde_json::json!({"bids": [], "asks": []});
        assert_eq!(parse_book_levels(&empty), (None, None));
        // 只有一侧的盘口也应按极值返回，缺失侧为 None。
        let bid_only = serde_json::json!({"bids": [{"price": 0.4}], "asks": []});
        assert_eq!(parse_book_levels(&bid_only), (Some(dec("0.4")), None));
    }

    #[test]
    fn parses_book_frame_with_extremes() {
        // 文档样例：bids 升序取末档、asks 降序取末档；这里按极值口径双保险。
        let raw = r#"{"event_type":"book","market":"0x747","asset_id":"123",
          "bids":[{"price":"0.08","size":"33343.4"},{"price":"0.09","size":"163939.58"}],
          "asks":[{"price":"0.99","size":"218442.27"},{"price":"0.98","size":"13229.55"}]}"#;
        let ps = parse_frame(raw).unwrap();
        assert_eq!(ps.len(), 1);
        assert_eq!(ps[0].token, "123");
        assert_eq!(ps[0].bid, Some(dec("0.09")));
        assert_eq!(ps[0].ask, Some(dec("0.98")));
    }

    #[test]
    fn parses_price_change_multi_asset() {
        let raw = r#"{"event_type":"price_change","market":"0x747","timestamp":"1",
          "price_changes":[
            {"asset_id":"1","price":"0.08","size":"10","side":"BUY","best_bid":"0.08","best_ask":"0.09"},
            {"asset_id":"2","price":"0.3","size":"5","side":"SELL","best_bid":"0.29","best_ask":"0.31"}
          ]}"#;
        let ps = parse_frame(raw).unwrap();
        assert_eq!(ps.len(), 2);
        assert_eq!(ps[1].bid, Some(dec("0.29")));
        assert_eq!(ps[1].ask, Some(dec("0.31")));
    }

    #[test]
    fn parses_last_trade_and_tick_size_frames() {
        let raw = r#"{"event_type":"last_trade_price","asset_id":"9","price":"0.08","size":"219"}"#;
        let ps = parse_frame(raw).unwrap();
        assert_eq!(ps[0].last, Some(dec("0.08")));

        let raw = r#"{"event_type":"tick_size_change","asset_id":"9","old_tick_size":"0.01","new_tick_size":"0.001"}"#;
        let ps = parse_frame(raw).unwrap();
        assert_eq!(ps[0].new_tick, Some(dec("0.001")));
    }

    #[test]
    fn ignores_pong_and_junk() {
        assert!(parse_frame("PONG").unwrap().is_empty());
        assert!(parse_frame("not json").is_none());
        assert!(parse_frame(r#"{"event_type":"unknown"}"#)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn patch_merges_fields_and_keeps_last_on_book_update() {
        // 先 last 再 book：字段级合并，last 必须保留（HL 同门防漂移测试移植）。
        let table = QuoteTable::new();
        apply_patch(
            &table,
            None,
            &QuotePatch {
                token: "1".into(),
                bid: None,
                ask: None,
                last: Some(dec("0.4")),
                new_tick: None,
            },
        );
        apply_patch(
            &table,
            None,
            &QuotePatch {
                token: "1".into(),
                bid: Some(dec("0.45")),
                ask: Some(dec("0.55")),
                last: None,
                new_tick: None,
            },
        );
        let q = table
            .get(&Instrument::new(Venue::Polymarket, MarketKind::Spot, "1"))
            .unwrap();
        assert_eq!(q.last, Some(dec("0.4")));
        assert_eq!(q.book.unwrap().bid, Some(dec("0.45")));
        assert_eq!(q.mid, Some(dec("0.5")));
    }

    #[test]
    fn desired_tokens_filters_venue_and_dedups_sorted() {
        let keys = vec![
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "b"),
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "a"),
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "b"),
            InterestKey::new(Venue::Hyperliquid, MarketKind::Futures, "BTC"),
        ];
        assert_eq!(
            desired_tokens(&keys),
            vec!["a".to_string(), "b".to_string()]
        );
    }

    #[test]
    fn tick_change_updates_rule_row_atomically() {
        let rules = OrderRuleTable::new();
        let row = crate::polymarket::rules::parse_book(
            "tok",
            &serde_json::json!({"tick_size": "0.01", "min_order_size": "5"}),
            0,
        )
        .unwrap();
        rules.put(row);
        apply_tick(&rules, "tok", dec("0.001"));
        let key = trading_models::OrderRuleKey::new("polymarket", InstrumentType::Spot, "tok");
        let r = rules.get(&key).unwrap();
        assert_eq!(r.price_tick, Some(dec("0.001")));
        assert_eq!(r.price_max, Some(dec("0.999")));
        // 未知 token：静默跳过（懒加载兜底）。
        apply_tick(&rules, "nope", dec("0.01"));
    }
}
