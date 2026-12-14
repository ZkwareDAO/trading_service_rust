//! Polymarket 用户流 WS（`/ws/user`，L2 凭据鉴权）：
//! 一条连接订阅账户订单/成交，**读到即推**；应用层每 10s 发文本 `PING`
//! （服务端回文本 `PONG`，非 WS 协议 ping），空闲看门狗超时重连，
//! 重连后先补一次全量脏信号（与 hyperliquid 用户流同构）。
//!
//! 帧口径（官方文档 realtime-order-updates，2026-12-13）：
//! * `event_type:"order"`：订单状态变化 → [`AccountEvent::Order`]，
//!   `client_order_id` 用 [`super::venue::IdMap`] 按服务端 id 反查补全；
//!   终态帧同时成对清理映射条目（审查 N1 有界策略的事件驱动入口）；
//! * `event_type:"trade"`：成交推进结算 → 视作仓位脏信号
//!   [`AccountEvent::Account`]（真值仍走 REST `/v2/positions`，统一对账口径）；
//! * `PONG`/订阅应答/未知帧：忽略。

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use futures_util::SinkExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::{AccountDirty, AccountEvent};
use crate::backoff::ReconnectBackoff;
use crate::heartbeat::{Heartbeat, HeartbeatAction};
use crate::polymarket::mapping;
use crate::polymarket::venue::{IdMap, L2Creds};

/// 应用层 PING 周期与空闲上限（文档：10s 一次 PING；空闲 45s 判死重连）。
const PING_INTERVAL: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(45);

/// 初始订阅帧（连上立即发；服务器会掐 unsubscribed 连接）。
pub(crate) fn subscribe_frame(creds: &L2Creds) -> String {
    serde_json::json!({
        "auth": {
            "apiKey": creds.api_key,
            "secret": creds.secret_b64,
            "passphrase": creds.passphrase,
        },
        "type": "user",
    })
    .to_string()
}

/// 解析一帧为事件列表；坏 JSON → None（连接级忽略）。
pub(crate) fn parse_message(raw: &str, ids: &IdMap) -> Option<Vec<AccountEvent>> {
    // 应用层 PONG 是纯文本，先短路。
    if raw.trim() == "PONG" {
        return Some(vec![]);
    }
    let v: Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(_) => return None,
    };
    match v.get("event_type").and_then(|x| x.as_str()) {
        Some("order") => {
            let oid = v.get("id").and_then(|x| x.as_str()).unwrap_or_default();
            let cloid = ids.cloid_of(oid);
            let state = mapping::map_order(&v, "", cloid);
            // 终态帧：成对清理映射（N1 有界策略的事件驱动入口）。清理后若还有
            // 重复终态帧晚到，事件照发（cid 缺省由宿主按落库 oid 回查），
            // 结果与重启语义一致。
            if !oid.is_empty() && state.status.is_terminal() {
                ids.remove(oid);
            }
            Some(vec![AccountEvent::Order(state)])
        }
        Some("trade") => {
            let instrument = v
                .get("asset_id")
                .or_else(|| v.get("assetId"))
                .and_then(|x| x.as_str())
                .unwrap_or_default()
                .to_string();
            // 有明确标的 → 定向脏；缺字段 → 全量脏。
            let dirty = if instrument.is_empty() {
                AccountDirty::default()
            } else {
                AccountDirty {
                    instruments: vec![instrument],
                }
            };
            Some(vec![AccountEvent::Account(dirty)])
        }
        _ => Some(vec![]),
    }
}

/// 建立账户事件流：退避重连，每条连接读帧即推。
pub(crate) fn connect(
    url: String,
    creds: L2Creds,
    ids: Arc<IdMap>,
) -> anyhow::Result<BoxStream<'static, AccountEvent>> {
    connect_paced(url, creds, ids, false)
}

/// `immediate=true` 跳过退避等待（仅单测重连路径用；退避时序由 backoff.rs 钉死）。
fn connect_paced(
    url: String,
    creds: L2Creds,
    ids: Arc<IdMap>,
    immediate: bool,
) -> anyhow::Result<BoxStream<'static, AccountEvent>> {
    let outer = futures_util::stream::unfold(ReconnectBackoff::new(), move |mut backoff| {
        let url = url.clone();
        let creds = creds.clone();
        let ids = Arc::clone(&ids);
        async move {
            if !immediate {
                if let Some(wait) = backoff.next_wait() {
                    tokio::time::sleep(wait).await;
                }
            } else {
                tokio::task::yield_now().await;
            }
            let conn = match run_conn(&url, &creds, Arc::clone(&ids)).await {
                Ok(conn) => conn,
                Err(e) => {
                    tracing::warn!(error = %e, "polymarket 账户 WS 失败，将重连");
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

/// 单条连接：建连 → 发订阅帧 → 首帧全量脏信号 → 读帧流。
async fn run_conn(
    url: &str,
    creds: &L2Creds,
    ids: Arc<IdMap>,
) -> anyhow::Result<BoxStream<'static, AccountEvent>> {
    let mut ws = crate::ws::connect(url).await?;
    ws.send(WsMessage::Text(subscribe_frame(creds).into()))
        .await?;

    // 连接建立即补一次全量脏信号（重连同样），真值走 REST。
    let head = futures_util::stream::once(std::future::ready(AccountEvent::Account(
        AccountDirty::default(),
    )));

    let frames = futures_util::stream::unfold(
        (ws, Heartbeat::new(PING_INTERVAL, IDLE_TIMEOUT), ids),
        |(mut ws, mut hb, ids)| async move {
            let next = match read_frame(&mut ws, &mut hb, ids.as_ref()).await {
                FrameOutcome::End => return None,
                FrameOutcome::Skip => None,
                FrameOutcome::Events(evs) => Some(evs),
            };
            Some((next, (ws, hb, ids)))
        },
    )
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

/// 读并处理下一帧：心跳驱动超时、发文本 PING、回 Pong、解析业务帧。
async fn read_frame(ws: &mut crate::ws::WsStream, hb: &mut Heartbeat, ids: &IdMap) -> FrameOutcome {
    let wait = hb.deadline();
    let frame = match tokio::time::timeout(wait, ws.next()).await {
        Ok(Some(frame)) => {
            hb.on_frame();
            match frame {
                Ok(f) => f,
                Err(e) => {
                    tracing::warn!(error = %e, "polymarket 账户 WS 帧错误，重连");
                    return FrameOutcome::End;
                }
            }
        }
        Ok(None) => return FrameOutcome::End,
        Err(_) => match hb.advance(wait) {
            HeartbeatAction::Ping => {
                // 应用层心跳：文本 "PING"（文档明确，非 WS 协议 ping）。
                if ws.send(WsMessage::Text("PING".into())).await.is_err() {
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
            // 服务端若也用协议层 ping，照常回 pong（兼容两种心跳形态）。
            if ws.send(WsMessage::Pong(p)).await.is_err() {
                return FrameOutcome::End;
            }
            return FrameOutcome::Skip;
        }
        WsMessage::Close(_) => return FrameOutcome::End,
        _ => return FrameOutcome::Skip,
    };

    match parse_message(text.as_str(), ids) {
        Some(evs) => FrameOutcome::Events(evs),
        None => FrameOutcome::Skip,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::OrderPositionSide;
    use trading_models::OrderStatus;

    fn ids_with(oid: &str, cloid: &str) -> IdMap {
        let m = IdMap::default();
        m.put(oid, cloid);
        m
    }

    #[test]
    fn subscribe_frame_carries_l2_triple() {
        let creds = L2Creds {
            api_key: "key-1".into(),
            secret_b64: "c2VjcmV0".into(),
            passphrase: "pp-1".into(),
        };
        let frame: Value = serde_json::from_str(&subscribe_frame(&creds)).unwrap();
        assert_eq!(frame["type"], "user");
        assert_eq!(frame["auth"]["apiKey"], "key-1");
        assert_eq!(frame["auth"]["secret"], "c2VjcmV0");
        assert_eq!(frame["auth"]["passphrase"], "pp-1");
    }

    #[test]
    fn order_frame_maps_with_cloid_backfill() {
        // 文档 WS 帧样例（蛇形键）+ 映射命中。
        let raw = r#"{"event_type":"order","id":"0xoid1","owner":"k","market":"0xc",
          "asset_id":"123","side":"BUY","original_size":"10","size_matched":"4",
          "price":"0.52","type":"UPDATE","status":"LIVE","timestamp":"1782753357257"}"#;
        let ids = ids_with("0xoid1", "0xcid1");
        let evs = parse_message(raw, &ids).unwrap();
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            AccountEvent::Order(o) => {
                assert_eq!(o.client_order_id.as_deref(), Some("0xcid1"));
                assert_eq!(o.exchange_order_id.as_deref(), Some("0xoid1"));
                assert_eq!(o.instrument, "123");
                assert_eq!(o.status, OrderStatus::New);
                assert_eq!(
                    o.filled_quantity,
                    "4".parse::<rust_decimal::Decimal>().unwrap()
                );
                assert_eq!(o.position_side, OrderPositionSide::Both);
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
    }

    #[test]
    fn order_frame_without_mapping_keeps_none() {
        // 重启后映射为空：client_order_id=None，事件仍产出（宿主侧防御）。
        let raw = r#"{"event_type":"order","id":"0xunknown","asset_id":"1","price":"0.5","status":"LIVE"}"#;
        let evs = parse_message(raw, &IdMap::default()).unwrap();
        match &evs[0] {
            AccountEvent::Order(o) => assert_eq!(o.client_order_id, None),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn cancellation_frame_is_terminal() {
        let raw = r#"{"event_type":"order","id":"0xoid1","asset_id":"9","type":"CANCELLATION","size_matched":"0","price":"0.4"}"#;
        let evs = parse_message(raw, &ids_with("0xoid1", "0xcid1")).unwrap();
        match &evs[0] {
            AccountEvent::Order(o) => assert_eq!(o.status, OrderStatus::Canceled),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn terminal_frame_prunes_mapping() {
        // N1：满量成交（MATCHED 且 size_matched=original_size → Filled 终态）
        // 帧到达即成对清理，防映射无界增长。
        let raw = r#"{"event_type":"order","id":"0xoid1","asset_id":"9","type":"UPDATE",
            "size_matched":"10","original_size":"10","price":"0.4","status":"MATCHED"}"#;
        let ids = ids_with("0xoid1", "0xcid1");
        let evs = parse_message(raw, &ids).unwrap();
        match &evs[0] {
            AccountEvent::Order(o) => assert_eq!(o.status, OrderStatus::Filled),
            other => panic!("{other:?}"),
        }
        assert_eq!(ids.cloid_of("0xoid1"), None);
        assert_eq!(ids.oid_of("0xcid1"), None);
    }

    #[test]
    fn partial_frame_keeps_mapping() {
        // 在途（部分成交）帧不得清理映射——后续终态帧仍需 cloid 反查补全。
        let raw = r#"{"event_type":"order","id":"0xoid1","asset_id":"9","type":"UPDATE",
            "size_matched":"4","original_size":"10","price":"0.4","status":"MATCHED"}"#;
        let ids = ids_with("0xoid1", "0xcid1");
        let evs = parse_message(raw, &ids).unwrap();
        match &evs[0] {
            AccountEvent::Order(o) => assert_eq!(o.status, OrderStatus::Partial),
            other => panic!("{other:?}"),
        }
        assert_eq!(ids.cloid_of("0xoid1").as_deref(), Some("0xcid1"));
    }

    #[test]
    fn cancellation_frame_prunes_mapping() {
        let raw = r#"{"event_type":"order","id":"0xoid1","asset_id":"9","type":"CANCELLATION",
            "size_matched":"0","price":"0.4"}"#;
        let ids = ids_with("0xoid1", "0xcid1");
        let _ = parse_message(raw, &ids).unwrap();
        assert_eq!(ids.cloid_of("0xoid1"), None);
        assert_eq!(ids.oid_of("0xcid1"), None);
    }

    #[test]
    fn trade_frame_is_dirty_signal() {
        let raw = r#"{"event_type":"trade","type":"TRADE","id":"t1","taker_order_id":"0xoid1",
          "asset_id":"555","side":"BUY","size":"10","price":"0.52","status":"MATCHED"}"#;
        let evs = parse_message(raw, &IdMap::default()).unwrap();
        match &evs[0] {
            AccountEvent::Account(d) => assert_eq!(d.instruments, vec!["555".to_string()]),
            other => panic!("期望 Account，得到 {other:?}"),
        }
    }

    #[test]
    fn pong_unknown_and_bad_json() {
        let ids = IdMap::default();
        assert!(parse_message("PONG", &ids).unwrap().is_empty());
        assert!(parse_message(r#"{"something":"else"}"#, &ids)
            .unwrap()
            .is_empty());
        assert!(parse_message("not json", &ids).is_none());
    }

    #[test]
    fn head_dirty_signal_shape() {
        // 连接头部补发的是全量脏（instruments 空）。
        let d = AccountDirty::default();
        assert!(d.instruments.is_empty());
    }

    /// 断线重连实测：本地 WS server 每轮「收订阅帧 → 推一条订单事件 → 关闭」。
    /// 断言两轮都：先头部全量脏、后带 cloid 补全的 Order；服务端计得 ≥2 次订阅
    /// （重连重新鉴权），验证退避循环与订阅帧重放（backoff/ws 既有机制）。
    #[tokio::test]
    async fn reconnects_and_resubscribes_after_drop() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let subs = Arc::new(AtomicUsize::new(0));
        let server_subs = Arc::clone(&subs);
        let order_frame = r#"{"event_type":"order","id":"0xoid1","asset_id":"555",
            "side":"BUY","price":"0.52","size_matched":"0","status":"LIVE","type":"PLACEMENT"}"#;
        tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    continue;
                };
                let mut wsx = match tokio_tungstenite::accept_async(tcp).await {
                    Ok(w) => w,
                    Err(_) => continue,
                };
                // 读到订阅帧即计数（auth 帧）。
                if let Some(Ok(WsMessage::Text(_))) = wsx.next().await {
                    server_subs.fetch_add(1, Ordering::SeqCst);
                }
                let _ = wsx.send(WsMessage::Text(order_frame.into())).await;
                let _ = wsx.close(None).await;
            }
        });

        let ids = Arc::new(ids_with("0xoid1", "0xcid1"));
        let creds = L2Creds {
            api_key: "k".into(),
            secret_b64: "c2VjcmV0".into(),
            passphrase: "p".into(),
        };
        let mut stream = connect_paced(format!("ws://{addr}/user"), creds, ids, true).unwrap();

        // 第一轮：head dirty → order（cloid 补全）。
        let e0 = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("round1 head")
            .expect("head dirty");
        assert!(matches!(e0, AccountEvent::Account(_)));
        let e1 = stream.next().await.expect("round1 order");
        match &e1 {
            AccountEvent::Order(o) => {
                assert_eq!(o.client_order_id.as_deref(), Some("0xcid1"));
                assert_eq!(o.instrument, "555");
            }
            other => panic!("期望 Order，得到 {other:?}"),
        }
        // 断线 → 重连重新鉴权并再推事件。
        let e2 = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("重连应产出")
            .expect("round2 head");
        assert!(matches!(e2, AccountEvent::Account(_)));
        let e3 = stream.next().await.expect("round2 order");
        assert!(matches!(e3, AccountEvent::Order(_)));
        assert!(subs.load(Ordering::SeqCst) >= 2, "重连必须重新鉴权订阅");
    }
}
