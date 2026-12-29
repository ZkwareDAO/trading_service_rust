//! 南向 WS：对接 strategy 客户端（strategy-client）。
//!
//! * 连接地址（已鉴权）：
//!   `ws://<south-addr>/ws?strategy_name=erp&nonce=<32hex>&signature=<64hex>`，
//!   其中 `signature = HMAC-SHA256(secret, strategy_name || nonce)`。
//! * 可选 `role`（不入签名）：省略/`strategy` = 既有在线策略连接（注册 StrategyHub、
//!   接收回报推送、可发全部命令）；`observer` = 只读观测连接（不注册 StrategyHub、
//!   不收推送、仅允许只读查询，退出零清理）；其他值升级前统一 401。
//! * **验证前置**：strategy_name / nonce / signature / role 在 WebSocket 升级之前
//!   全部校验（含 nonce 防重放）；非法请求统一返回 401，连握手都走不完，且不创建
//!   channel、不插入 registry、不 spawn 任务。详见 [`crate::south_auth`]。
//! * 在线策略握手通过后，连接即绑定到该策略身份并注册到 [`crate::hub::StrategyHub`]；
//!   observer 不注册 hub、不触碰 K 线订阅；后续报文不再重复验签，身份一律以握手
//!   绑定为准（报文内 strategy_name 不采信）。
//! * 回报推送复用同一个连接写端（[`crate::hub::SharedSink`]），不引入 channel。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};

use trading_core::protocol::{ClientEvent, SouthCommand};

use crate::hub::ClientSink;
use crate::service;
use crate::state::AppState;

/// 连接唯一 id 分配器（期权链订阅按连接登记/释放；进程内单调递增）。
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

fn next_conn_id() -> u64 {
    NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed)
}

/// 南向连接角色：由握手 URL 的可选 `role` 参数选定（不参与签名）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SouthRole {
    /// 既有在线策略连接：注册 StrategyHub、接收推送、可发全部命令。
    Strategy,
    /// 只读观测连接：不注册 StrategyHub、不收推送、仅允许只读查询命令。
    Observer,
}

/// 解析握手 `role`：省略或 `strategy` → 在线策略；`observer` → 只读观测；其余值拒绝。
fn parse_role(raw: Option<&str>) -> Option<SouthRole> {
    match raw {
        None => Some(SouthRole::Strategy),
        Some(value) => match value.trim() {
            "strategy" => Some(SouthRole::Strategy),
            "observer" => Some(SouthRole::Observer),
            _ => None,
        },
    }
}

/// 鉴权失败的统一应答：不区分原因、不回显策略名/签名等内部结构。
fn unauthorized() -> Response {
    (StatusCode::UNAUTHORIZED, "unauthorized").into_response()
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    // —— 升级前完成全部校验（验证前置 / 验证通过才分配资源）——
    // 先校验 role（非法值不消耗 nonce），再验身份与签名。
    let role = match parse_role(params.get("role").map(String::as_str)) {
        Some(role) => role,
        None => return unauthorized(),
    };
    let strategy = state.south_auth.authenticate(
        params
            .get("strategy_name")
            .or_else(|| params.get("strategy"))
            .map(String::as_str),
        params.get("nonce").map(String::as_str),
        params.get("signature").map(String::as_str),
    );
    let strategy = match strategy {
        Ok(name) => name,
        Err(_) => return unauthorized(),
    };

    ws.on_upgrade(move |socket| handle_socket(socket, state, strategy, role))
}

async fn handle_socket(socket: WebSocket, state: AppState, strategy: String, role: SouthRole) {
    match role {
        SouthRole::Strategy => handle_strategy_socket(socket, state, strategy).await,
        SouthRole::Observer => handle_observer_socket(socket, state, strategy).await,
    }
}

async fn handle_strategy_socket(socket: WebSocket, state: AppState, strategy: String) {
    tracing::info!(strategy = %strategy, "strategy connected (south)");

    let (raw_sink, mut stream) = socket.split();
    let sink: crate::hub::SharedSink = Arc::new(futures_util::lock::Mutex::new(raw_sink));
    let client = ClientSink::from_shared(Arc::clone(&sink));
    let conn_id = next_conn_id();
    let conn = service::SouthConn {
        id: conn_id,
        strategy: strategy.clone(),
        sink: client.clone(),
    };

    // 握手通过才注册连接；退出时凭 token 摘除，避免旧连接延迟清理误删重连的新连接。
    let token = state.hub.register(strategy.clone(), client.clone());

    while let Some(frame) = stream.next().await {
        let frame = match frame {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(strategy = %strategy, error = %e, "south ws read error, closing");
                break;
            }
        };
        match frame {
            Message::Text(text) => {
                let text = text.to_string();
                tracing::info!(strategy = %strategy, payload = %text, "south message received");
                handle_text(&state, &conn, text).await;
            }
            Message::Binary(bytes) => {
                if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                    tracing::info!(strategy = %strategy, payload = %text, "south binary received");
                    handle_text(&state, &conn, text).await;
                }
            }
            Message::Ping(ping) => {
                let mut g = sink.lock().await;
                let _ = g.send(Message::Pong(ping)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    state.hub.unregister_if(&strategy, token);
    // 断连一次摘除该策略的全部 K线订阅（与他人共享的 key 仅减员，归零退订交易所）。
    state.kline.disconnect(&strategy);
    // 释放该连接的期权链订阅与兴趣登记（不影响其他连接）。
    state.option_chain.disconnect(conn_id);
    tracing::info!(strategy = %strategy, "strategy disconnected (south)");
}

/// 只读观测连接：不注册 StrategyHub、不触碰 K 线订阅；退出仅结束本连接循环。
async fn handle_observer_socket(socket: WebSocket, state: AppState, strategy: String) {
    tracing::info!(strategy = %strategy, "observer connected (south)");

    let (raw_sink, mut stream) = socket.split();
    let sink: crate::hub::SharedSink = Arc::new(futures_util::lock::Mutex::new(raw_sink));
    let client = ClientSink::from_shared(Arc::clone(&sink));
    let conn_id = next_conn_id();
    let conn = service::SouthConn {
        id: conn_id,
        strategy: strategy.clone(),
        sink: client.clone(),
    };

    while let Some(frame) = stream.next().await {
        let frame = match frame {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(strategy = %strategy, error = %e, "observer ws read error, closing");
                break;
            }
        };
        match frame {
            Message::Text(text) => {
                let text = text.to_string();
                tracing::info!(strategy = %strategy, payload = %text, "observer message received");
                handle_observer_text(&state, &conn, text).await;
            }
            Message::Binary(bytes) => {
                if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                    tracing::info!(strategy = %strategy, payload = %text, "observer binary received");
                    handle_observer_text(&state, &conn, text).await;
                }
            }
            Message::Ping(ping) => {
                let mut g = sink.lock().await;
                let _ = g.send(Message::Pong(ping)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    // 观测连接不代表策略身份：不调 hub.unregister_if，也不调 kline.disconnect；
    // 仅释放本连接自己的期权链订阅。
    state.option_chain.disconnect(conn_id);
    tracing::info!(strategy = %strategy, "observer disconnected (south)");
}

async fn handle_text(state: &AppState, conn: &service::SouthConn, text: String) {
    let strategy = &conn.strategy;
    let cmd = match serde_json::from_str::<SouthCommand>(&text) {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(strategy = %strategy, error = %e, payload = %text, "bad south command");
            direct_reply(
                &conn.sink,
                &ClientEvent::error(format!("报文解析失败: {e}"), Some(strategy.to_string())),
            )
            .await;
            return;
        }
    };

    // 身份以握手绑定为准，直接路由到该策略；命令体里的 strategy_name 不再采信。
    service::dispatch(state.clone(), conn.clone(), cmd).await;
}

async fn handle_observer_text(state: &AppState, conn: &service::SouthConn, text: String) {
    let strategy = &conn.strategy;
    let cmd = match serde_json::from_str::<SouthCommand>(&text) {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(strategy = %strategy, error = %e, payload = %text, "bad observer command");
            direct_reply(
                &conn.sink,
                &ClientEvent::error(format!("报文解析失败: {e}"), Some(strategy.to_string())),
            )
            .await;
            return;
        }
    };

    // 身份以握手绑定为准；dispatch_observer 只放行只读查询并将应答直连本连接。
    service::dispatch_observer(state.clone(), conn.clone(), cmd).await;
}

/// 报文无法解析、尚无业务上下文时，直接往当前连接回一帧错误。
async fn direct_reply(sink: &ClientSink, event: &ClientEvent) {
    if let Ok(json) = serde_json::to_string(event) {
        let _ = sink.send_text(json).await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;
    use trading_exchange::market::DesiredSource;
    use trading_models::InstrumentType;

    use super::{parse_role, SouthRole};
    use crate::api::test_support::{app_with_accounts, serve_south_ws};

    type Ws = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;

    async fn next_text(ws: &mut Ws) -> serde_json::Value {
        let frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("等待帧超时")
            .expect("连接已结束")
            .expect("读帧失败");
        match frame {
            Message::Text(t) => serde_json::from_str(t.as_str()).expect("帧应为 JSON"),
            other => panic!("期望文本帧，实际 {other:?}"),
        }
    }

    #[test]
    fn parse_role_defaults_and_rejects_unknown() {
        assert_eq!(parse_role(None), Some(SouthRole::Strategy));
        assert_eq!(parse_role(Some("strategy")), Some(SouthRole::Strategy));
        assert_eq!(parse_role(Some(" observer ")), Some(SouthRole::Observer));
        assert_eq!(parse_role(Some("admin")), None);
        assert_eq!(parse_role(Some("")), None);
        assert_eq!(parse_role(Some("OBSERVER")), None);
    }

    /// observer 退出不摘在线策略的 K 线订阅与 hub 注册；在线策略断开才归零。
    #[tokio::test]
    async fn observer_exit_keeps_online_hub_and_kline_subscriptions() {
        let app = app_with_accounts("").await;
        let base = serve_south_ws(&app.state).await;
        let (mut online, _) = connect_async(format!("{base}?strategy_name=s1"))
            .await
            .expect("在线策略连接");
        online
            .send(Message::Text(
                r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu2512"],"interval":"1m"}"#
                    .into(),
            ))
            .await
            .expect("subscribe");
        assert_eq!(next_text(&mut online).await["type"], "ack");

        let symbols = || {
            app.state
                .kline
                .source_for("ctp", InstrumentType::Futures)
                .symbols()
        };
        assert_eq!(symbols(), vec!["cu2512".to_string()]);

        let (mut observer, _) = connect_async(format!("{base}?strategy_name=s1&role=observer"))
            .await
            .expect("observer 连接");
        observer.close(None).await.expect("observer 关闭");
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(
            symbols(),
            vec!["cu2512".to_string()],
            "observer 退出不得摘除在线策略 K 线订阅"
        );
        assert!(
            app.state
                .hub
                .send("s1", &serde_json::json!({"type": "probe"}))
                .await,
            "observer 退出不得摘除在线策略 hub 注册"
        );
        assert_eq!(next_text(&mut online).await["type"], "probe");

        online.close(None).await.expect("在线策略关闭");
        let mut deadline = 0;
        while !symbols().is_empty() && deadline < 60 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            deadline += 1;
        }
        assert!(symbols().is_empty(), "在线策略断开应清空其 K 线订阅");
        assert!(
            !app.state
                .hub
                .send("s1", &serde_json::json!({"type": "probe"}))
                .await,
            "在线策略断开应摘除 hub 注册"
        );
    }
}
