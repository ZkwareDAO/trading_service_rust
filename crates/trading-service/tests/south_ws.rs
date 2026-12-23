//! 南向 WS 接口契约测试（crate 级真实临时端口）。
//!
//! 覆盖：dev 旁路鉴权升级、严格 HMAC 验签失败/成功/nonce 重放、非法命令
//! 报文回错误帧；W28 只读 observer 与在线策略同名并存、只读白名单/写命令
//! 拒绝、多连接并发与退出回归。业务命令路由的正确性由 `tests/e2e` 场景与
//! service 单测覆盖。

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use store_core::MockClock;
use tempfile::TempDir;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use trading_core::kline::{KlineKey, KlineRegistry};
use trading_core::southauth;
use trading_models::{Order, OrderStatus, Side};

use trading_service::testkit::{
    app_with_accounts, serve_south_ws, NonceGuard, SouthAuth, NONCE_TTL,
};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

const ALICE_CSV: &str =
    "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n";

async fn connect_dev(base: &str, query: &str) -> Ws {
    connect_async(format!("{base}?{query}"))
        .await
        .expect("dev 旁路应允许无签名升级")
        .0
}

async fn send_json(ws: &mut Ws, value: serde_json::Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .expect("send command");
}

async fn send_raw(ws: &mut Ws, text: &str) {
    ws.send(Message::Text(text.to_string().into()))
        .await
        .expect("send raw");
}

async fn recv_json(ws: &mut Ws) -> serde_json::Value {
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

async fn assert_no_frame(ws: &mut Ws, ms: u64) {
    match tokio::time::timeout(Duration::from_millis(ms), ws.next()).await {
        Err(_) => {}
        Ok(Some(Ok(Message::Text(t)))) => panic!("不应收到帧，实际收到：{t}"),
        Ok(other) => panic!("不应收到帧/连接不应关闭，实际：{other:?}"),
    }
}

async fn close(ws: &mut Ws) {
    let _ = ws.close(None).await;
}

fn insert_new_order(app: &trading_service::testkit::AppLite, cid: &str) {
    let acct_id = app
        .state
        .resolve_trading_account("binance", "alice")
        .expect("alice 账户")
        .id;
    let mut order = Order::new(acct_id, cid, "binance", "BTCUSDT", Side::Buy);
    order.strategy_name = Some("s1".to_string());
    order.status = OrderStatus::New;
    app.state
        .store
        .order_repo()
        .expect("order repo")
        .insert(order)
        .expect("insert order");
}

fn kline_clients(registry: &KlineRegistry, venue: &str, symbol: &str) -> Vec<String> {
    registry.clients_for(&KlineKey::new(
        venue,
        trading_models::InstrumentType::Futures,
        symbol,
        "1m",
    ))
}

/// dev 旁路：只认 strategy_name，握手成功；非法报文回错误帧。
#[tokio::test]
async fn dev_bypass_upgrades_and_replies_error_frame_for_bad_command() {
    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), "").await;
    let base = serve_south_ws(&app.state).await;

    let (mut ws, _) = connect_async(format!("{base}?strategy_name=s1"))
        .await
        .expect("dev 旁路应允许无签名升级");

    ws.send(Message::Text("{not-json}".into()))
        .await
        .expect("send bad command");

    let frame = ws.next().await.expect("应有应答帧").expect("帧可读");
    let text = match frame {
        Message::Text(t) => t.to_string(),
        other => panic!("期望文本错误帧，实际 {other:?}"),
    };
    assert!(
        text.contains("报文解析失败"),
        "非法命令应回解析错误，实际：{text}"
    );
    let _ = ws.close(None).await;
}

/// 严格模式：无签名 / 错签名 / 重放 nonce 均 401，合法签名可升级。
#[tokio::test]
async fn strict_hmac_rejects_missing_bad_and_replayed_signatures() {
    const SECRET: &str = "shared-secret";

    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), "").await;
    // 换成严格鉴权的同一 AppState（字段 pub，克隆后仅替换鉴权门面）。
    let mut state = app.state.clone();
    let clock: Arc<dyn store_core::Clock> = Arc::new(MockClock::new(1_700_000_000_000));
    state.south_auth = SouthAuth::from_secret(SECRET, NonceGuard::new(clock, NONCE_TTL), false);
    let base = serve_south_ws(&state).await;

    // 缺 nonce/signature → 升级前拒绝。
    assert!(
        connect_async(format!("{base}?strategy_name=s1"))
            .await
            .is_err(),
        "严格模式缺签名必须 401"
    );

    // 错签名 → 拒绝。
    let nonce = southauth::generate_nonce();
    assert!(
        connect_async(format!(
            "{base}?strategy_name=s1&nonce={nonce}&signature=deadbeef"
        ))
        .await
        .is_err(),
        "错误签名必须 401"
    );

    // 合法签名 → 升级成功；同一 nonce 再连 = 重放 → 拒绝。
    let nonce = southauth::generate_nonce();
    let sig = southauth::sign(SECRET, "s1", &nonce);
    let url = format!("{base}?strategy_name=s1&nonce={nonce}&signature={sig}");
    let (mut ws, _) = connect_async(url.clone())
        .await
        .expect("合法签名应升级成功");
    assert!(
        connect_async(url).await.is_err(),
        "同一 nonce 重放必须被拒绝"
    );
    let _ = ws.close(None).await;
}

/// 严格模式 + role：带签名 observer 可升级并只读应答；非法 role 升级前 401；
/// 无 role 的既有签名握手保持向后兼容。
#[tokio::test]
async fn strict_signed_observer_upgrades_and_invalid_role_is_401() {
    const SECRET: &str = "shared-secret";

    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), "").await;
    let mut state = app.state.clone();
    let clock: Arc<dyn store_core::Clock> = Arc::new(MockClock::new(1_700_000_000_000));
    state.south_auth = SouthAuth::from_secret(SECRET, NonceGuard::new(clock, NONCE_TTL), false);
    let base = serve_south_ws(&state).await;

    let signed = |role: Option<&str>| {
        let nonce = southauth::generate_nonce();
        let sig = southauth::sign(SECRET, "s1", &nonce);
        let role_q = role.map(|r| format!("&role={r}")).unwrap_or_default();
        format!("{base}?strategy_name=s1&nonce={nonce}&signature={sig}{role_q}")
    };

    // 非法 role（哪怕签名正确）→ 升级前 401。
    assert!(
        connect_async(signed(Some("admin"))).await.is_err(),
        "非法 role 必须 401"
    );
    assert!(
        connect_async(signed(Some(""))).await.is_err(),
        "空 role 必须 401"
    );

    // 带签名 observer → 升级成功，只读命令直连回本人连接。
    let (mut observer, _) = connect_async(signed(Some("observer")))
        .await
        .expect("带签名 observer 应升级成功");
    send_json(
        &mut observer,
        serde_json::json!({"option": "get_positions"}),
    )
    .await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "positions", "observer 只读应答: {v}");
    close(&mut observer).await;

    // 无 role 签名连接（既有客户端）→ 行为不变。
    let (mut online, _) = connect_async(signed(None))
        .await
        .expect("无 role 签名连接应兼容升级");
    send_json(&mut online, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online).await;
    assert_eq!(v["type"], "positions", "在线策略应答: {v}");
    close(&mut online).await;
}

/// 在线策略与同名 observer 并存：observer 不覆盖 hub、不抢推送；查询各回本连接；
/// observer 退出不影响在线策略推送与重连。
#[tokio::test]
async fn observer_coexists_with_online_strategy_without_taking_over_push() {
    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), ALICE_CSV).await;
    let base = serve_south_ws(&app.state).await;
    let cid = "0x0000000000000000000000000000c001";
    insert_new_order(&app, cid);

    let mut online = connect_dev(&base, "strategy_name=s1").await;
    let mut observer = connect_dev(&base, "strategy_name=s1&role=observer").await;

    // observer 查单：应答只回 observer 连接，在线策略不可见。
    send_json(
        &mut observer,
        serde_json::json!({
            "option": "get_order",
            "exchange": "binance",
            "account": "alice",
            "client_order_id": cid,
        }),
    )
    .await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "order", "observer 应收到自己的查询应答: {v}");
    assert_eq!(v["client_order_id"], cid);
    assert_no_frame(&mut online, 200).await;

    // 在线策略查询：仍路由到在线连接（hub 未被 observer 覆盖），observer 不可见。
    send_json(&mut online, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online).await;
    assert_eq!(v["type"], "positions", "在线策略应答: {v}");
    assert_no_frame(&mut observer, 200).await;

    // 在线策略发 subscribe_kline：ack 作为 hub 推送只发在线连接，observer 不收。
    send_json(
        &mut online,
        serde_json::json!({
            "option": "subscribe_kline",
            "exchange": "ctp",
            "symbols": ["cu2512"],
            "interval": "1m",
        }),
    )
    .await;
    let v = recv_json(&mut online).await;
    assert_eq!(v["type"], "ack", "在线订阅应回 ack: {v}");
    assert_no_frame(&mut observer, 200).await;
    let registry = app.state.store.kline_registry();
    assert_eq!(
        kline_clients(&registry, "ctp", "cu2512"),
        vec!["s1".to_string()],
        "observer 不应进入 K 线订阅登记表"
    );

    // observer 退出：在线策略注册与 K 线订阅不受影响。
    close(&mut observer).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        kline_clients(&registry, "ctp", "cu2512"),
        vec!["s1".to_string()],
        "observer 退出不得摘除在线策略 K 线订阅"
    );
    send_json(&mut online, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online).await;
    assert_eq!(v["type"], "positions", "observer 退出后在线仍可收推送: {v}");

    // 在线策略可重连并继续收到 hub 推送。
    let mut online2 = connect_dev(&base, "strategy_name=s1").await;
    send_json(&mut online2, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online2).await;
    assert_eq!(v["type"], "positions", "在线重连后应答: {v}");

    // 在线策略全部退出后 K 线订阅归零。
    close(&mut online).await;
    close(&mut online2).await;
    let mut deadline = 0;
    while !kline_clients(&registry, "ctp", "cu2512").is_empty() && deadline < 60 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        deadline += 1;
    }
    assert!(
        kline_clients(&registry, "ctp", "cu2512").is_empty(),
        "在线策略断开后 K 线订阅应归零"
    );
}

/// observer 只允许四个只读查询；写/订阅/未知命令回 error 帧且无状态副作用。
#[tokio::test]
async fn observer_allows_readonly_commands_and_rejects_writes_without_side_effects() {
    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), ALICE_CSV).await;
    let base = serve_south_ws(&app.state).await;
    let cid = "0x0000000000000000000000000000c002";
    insert_new_order(&app, cid);
    let mut observer = connect_dev(&base, "strategy_name=s1&role=observer").await;

    // 四个只读端点全部可用，应答直连本 observer 连接。
    send_json(
        &mut observer,
        serde_json::json!({"option": "get_positions"}),
    )
    .await;
    assert_eq!(recv_json(&mut observer).await["type"], "positions");

    send_json(
        &mut observer,
        serde_json::json!({"option": "get_orders", "exchange": "binance", "account": "alice"}),
    )
    .await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "orders");
    assert_eq!(v["total"], 1);

    send_json(
        &mut observer,
        serde_json::json!({
            "option": "get_order",
            "exchange": "binance",
            "account": "alice",
            "client_order_id": cid,
        }),
    )
    .await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "order");
    assert_eq!(v["client_order_id"], cid);

    send_json(
        &mut observer,
        serde_json::json!({"option": "get_klines", "exchange": "binance", "symbol": "BTCUSDT"}),
    )
    .await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "kline_history");
    assert_eq!(v["status"], "OK");

    // 坏报文也直连回 observer（不进 hub）。
    send_raw(&mut observer, "{not-json}").await;
    let v = recv_json(&mut observer).await;
    assert_eq!(v["type"], "error");
    assert!(
        v["message"].as_str().unwrap_or("").contains("报文解析失败"),
        "坏报文应回解析错误: {v}"
    );

    // 写/订阅/别名/未知命令逐条拒绝：error 帧、文案含命令名且无副作用。
    let forbidden = [
        serde_json::json!({
            "option": "place_order",
            "exchange": "bogus",
            "account": "alice",
            "instrument": "BTCUSDT",
            "side": "long",
            "order_type": "market",
            "quantity": "0.01",
            "signal_id": "sig-w28",
        }),
        serde_json::json!({
            "option": "place",
            "exchange": "bogus",
            "account": "alice",
            "instrument": "BTCUSDT",
            "side": "long",
            "order_type": "market",
            "quantity": "0.01",
            "signal_id": "sig-w28b",
        }),
        serde_json::json!({"option": "cancel_order", "client_order_id": cid}),
        serde_json::json!({"option": "cancel", "client_order_id": cid}),
        serde_json::json!({"option": "create_rule"}),
        serde_json::json!({"option": "create_watch_rule"}),
        serde_json::json!({
            "option": "subscribe_kline",
            "exchange": "ctp",
            "symbols": ["cu2512"],
            "interval": "1m",
        }),
        serde_json::json!({
            "option": "subscribe_klines",
            "exchange": "ctp",
            "symbols": ["cu2512"],
            "interval": "1m",
        }),
        serde_json::json!({"option": "unsubscribe_kline", "exchange": "ctp", "symbols": ["cu2512"]}),
        serde_json::json!({"option": "unsubscribe_klines", "exchange": "ctp", "symbols": ["cu2512"]}),
        serde_json::json!({"option": "bogus_command"}),
    ];
    for cmd in forbidden {
        let option = cmd["option"].as_str().unwrap().to_string();
        send_json(&mut observer, cmd).await;
        let v = recv_json(&mut observer).await;
        assert_eq!(v["type"], "error", "命令 {option} 应回 error 帧: {v}");
        let msg = v["message"].as_str().unwrap_or("");
        assert!(
            msg.contains(&format!("只读观测连接不支持命令 `{option}`")),
            "命令 {option} 错误文案不符: {msg}"
        );
    }

    // 无副作用：未建 K 线订阅、未新增/改变订单、未建规则。
    let registry = app.state.store.kline_registry();
    assert!(
        kline_clients(&registry, "ctp", "cu2512").is_empty(),
        "被拒的 subscribe_kline 不得登记订阅"
    );
    let orders = app.state.store.order_repo().expect("order repo");
    assert_eq!(orders.list_active().len(), 1, "被拒写命令不得新增订单");
    assert_eq!(
        orders.get_by_cid(cid).expect("seed order").status,
        OrderStatus::New
    );
    assert!(
        app.state
            .store
            .rule_repo()
            .expect("rule repo")
            .list_active()
            .is_empty(),
        "被拒命令不得创建规则"
    );
    let _ = observer.close(None).await;
}

/// 并发多个同名 observer：各自命令直连各自连接；不顶替在线策略；退出后在线仍可用。
#[tokio::test]
async fn concurrent_observers_do_not_displace_online_strategy() {
    let dir = TempDir::new().expect("temp dir");
    let app = app_with_accounts(dir.path(), "").await;
    let base = serve_south_ws(&app.state).await;
    let mut online = connect_dev(&base, "strategy_name=s1").await;

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let base = base.clone();
        tasks.push(tokio::spawn(async move {
            let (mut ws, _) = connect_async(format!("{base}?strategy_name=s1&role=observer"))
                .await
                .expect("observer 连接");
            send_json(&mut ws, serde_json::json!({"option": "get_positions"})).await;
            let v = recv_json(&mut ws).await;
            let _ = ws.close(None).await;
            v
        }));
    }

    // 并发期间在线策略查询仍回在线连接（未被任一 observer 顶替）。
    send_json(&mut online, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online).await;
    assert_eq!(v["type"], "positions", "在线策略应答: {v}");

    for task in tasks {
        let v = task.await.expect("observer task panic");
        assert_eq!(v["type"], "positions", "observer 应收到自己的应答: {v}");
    }
    // 所有 observer 退出后，在线连接仍能正常收到应答。
    send_json(&mut online, serde_json::json!({"option": "get_positions"})).await;
    let v = recv_json(&mut online).await;
    assert_eq!(
        v["type"], "positions",
        "并发 observer 退出后在线仍可用: {v}"
    );
    let _ = online.close(None).await;
}
