//! 进程级黑盒 smoke：启动真实 `trading-service` 与 `xili-exchange` 二进制，
//! 只经 REST 验证进程/协议边界（启动、账户、下单成交、规则写入、停机恢复）。
//!
//! 业务语义场景在 `tests/e2e`（in-process + trading-sim）；xili 不推仓位快照，
//! 因此本目标不覆盖持仓流水线，只覆盖订单与进程边界。

mod support;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;

const EXCHANGE: &str = "xili";
const ACCOUNT: &str = "e2e";
const INSTRUMENT: &str = "BTCUSDT";

/// 轮询 GET，直到谓词成立或超时；失败时打印最后一次响应。
async fn wait_json(
    client: &support::RestClient,
    path: &str,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let v = client.get_json(path).await;
        if pred(&v) {
            return v;
        }
        if Instant::now() >= deadline {
            panic!("等待 `{path}` 超时；最后一次响应={v}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// POST 市价单并返回服务端生成的 client_order_id。
async fn place_market(client: &support::RestClient) -> String {
    let resp = client
        .post_json(
            "/api/v1/orders",
            json!({
                "exchange": EXCHANGE,
                "account": ACCOUNT,
                "instrument": INSTRUMENT,
                "instrument_type": "futures",
                "side": "buy",
                "order_type": "market",
                "quantity": 1
            }),
        )
        .await;
    assert_eq!(resp["code"], 0, "下单失败：{resp}");
    resp["data"]["client_order_id"]
        .as_str()
        .unwrap_or_else(|| panic!("下单响应缺少 client_order_id：{resp}"))
        .to_string()
}

fn filled_order_path(cid: &str) -> String {
    format!("/api/v1/orders?exchange={EXCHANGE}&account={ACCOUNT}&client_order_id={cid}")
}

/// 从一帧南向消息里取出涉及的 K线合约（单根/批量两种帧）。
fn kline_frame_symbols(v: &Value) -> Vec<&str> {
    match v["type"].as_str() {
        Some("kline_1m") => v["kline"]["symbol"].as_str().into_iter().collect(),
        Some("kline_1m_batch") => v["klines"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|k| k["symbol"].as_str())
            .collect(),
        _ => Vec::new(),
    }
}

/// 从一帧南向消息里取出 (合约, bar 起始毫秒)；用于验证多合约按同一时间轴推进。
fn kline_frame_points(v: &Value) -> Vec<(String, i64)> {
    let point = |k: &Value| {
        (
            k["symbol"].as_str().unwrap_or_default().to_string(),
            k["start_time"].as_i64().unwrap_or_default(),
        )
    };
    match v["type"].as_str() {
        Some("kline_1m") => vec![point(&v["kline"])],
        Some("kline_1m_batch") => v["klines"]
            .as_array()
            .into_iter()
            .flatten()
            .map(point)
            .collect(),
        _ => Vec::new(),
    }
}

/// 连南向 WS 并订阅指定行情，返回连接。
async fn subscribe(
    port: u16,
    strategy: &str,
    symbols: &[&str],
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://127.0.0.1:{port}/ws?strategy_name={strategy}");
    let (mut ws, _) = tokio_tungstenite::connect_async(&url)
        .await
        .unwrap_or_else(|e| panic!("连接南向 WS 失败：{e}"));
    ws.send(Message::Text(
        json!({
            "option": "subscribe_kline",
            "strategy_name": strategy,
            "exchange": EXCHANGE,
            "instrument_type": "futures",
            "symbols": symbols,
            "interval": "1m",
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap_or_else(|e| panic!("发送 subscribe_kline 失败：{e}"));
    ws
}

fn is_filled(v: &Value) -> bool {
    v["code"] == 0
        && v["data"]["list"]
            .as_array()
            .is_some_and(|list| list.iter().any(|o| o["status"] == "FILLED"))
}

#[tokio::test]
async fn boot_exposes_health_accounts_and_state() {
    // Arrange + Act：起真实二进制（内部会等到 /health 就绪）。
    let stack = support::TestStack::start().await;
    let client = stack.client();

    // Assert：健康探针、账户投影、状态摘要都可用。
    let health = client.get("/health").await;
    assert_eq!(health.status(), 200);

    let accounts = client
        .get_json(&format!(
            "/api/v1/accounts?exchange={EXCHANGE}&name={ACCOUNT}"
        ))
        .await;
    assert_eq!(accounts["code"], 0, "{accounts}");
    assert_eq!(
        accounts["data"]["list"].as_array().map(Vec::len),
        Some(1),
        "{accounts}"
    );

    let state = client.get_json("/api/v1/state").await;
    assert_eq!(state["code"], 0, "{state}");
    assert!(!state["data"].is_null(), "{state}");
}

#[tokio::test]
async fn market_order_fills() {
    // Arrange
    let stack = support::TestStack::start().await;
    let client = stack.client();

    // Act：经真实 REST 下市价单，xili 自动撮合。
    let cid = place_market(&client).await;

    // Assert：系统订单收敛到 FILLED。
    wait_json(&client, &filled_order_path(&cid), is_filled).await;
}

#[tokio::test]
async fn rule_upsert_is_visible_over_rest() {
    // Arrange
    let stack = support::TestStack::start().await;
    let client = stack.client();

    // Act：创建一条价格触发的开仓规则。
    let created = client
        .post_json(
            "/api/v1/rules",
            json!({
                "account": ACCOUNT,
                "exchange": EXCHANGE,
                "rule_type": "new",
                "instrument": INSTRUMENT,
                "instrument_type": "futures",
                "side": "buy",
                "condition_kind": "price",
                "operator": "<=",
                // 阈值取永不成立值：本用例只验证写入后可查回，
                // 不依赖 xili 当前是否具备行情推送。
                "value": 1,
                "action": "self",
                "order_type": "market",
                "quantity": 1
            }),
        )
        .await;
    assert_eq!(created["code"], 0, "创建规则失败：{created}");
    let id = created["data"]["id"]
        .as_u64()
        .unwrap_or_else(|| panic!("创建响应缺少 id：{created}"));

    // Assert：按 id 精确查回且条件字段一致。
    let listed = wait_json(
        &client,
        &format!("/api/v1/rules?exchange={EXCHANGE}&account={ACCOUNT}&id={id}"),
        |v| {
            v["data"]["list"]
                .as_array()
                .is_some_and(|list| !list.is_empty())
        },
    )
    .await;
    let rule = &listed["data"]["list"][0];
    assert_eq!(rule["id"], json!(id), "{listed}");
    assert_eq!(rule["condition_kind"], "price", "{listed}");
    assert_eq!(rule["rule_type"], "new", "{listed}");
}

#[tokio::test]
async fn graceful_shutdown_and_restart_recover_order() {
    // Arrange：第一阶段落一笔已成交订单。
    let mut stack = support::TestStack::start().await;
    let cid = place_market(&stack.client()).await;
    wait_json(&stack.client(), &filled_order_path(&cid), is_filled).await;

    // Act：SIGINT 优雅停机，再以同一数据目录重启服务。
    stack.stop_service_graceful().await;
    stack.start_service().await;

    // Assert：订单从落盘恢复，终态不倒退。
    wait_json(&stack.client(), &filled_order_path(&cid), is_filled).await;
}

/// 真实两进程链路：xili-exchange 读 Bar CSV / CTP tick 文件回放，trading-service
/// 主动连 `/market` 接收，并（经南向订阅）把定稿 K线推给策略；同时验证 tick
/// 已被服务接收、bar 已落 CSV。
#[tokio::test]
async fn market_files_replay_into_south_kline_and_csv() {
    let stack = support::TestStack::start_with_market().await;
    let mut ws = subscribe(stack.service_port(), "market_test", &["BTCUSDT", "cu2512"]).await;

    let mut seen_btc = false;
    let mut seen_ctp = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !(seen_btc && seen_ctp) && tokio::time::Instant::now() < deadline {
        let frame = match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(frame))) => frame,
            _ => continue,
        };
        let Message::Text(text) = frame else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let symbols = kline_frame_symbols(&v);
        for symbol in symbols {
            if symbol == "BTCUSDT" {
                seen_btc = true;
            }
            if symbol == "cu2512" {
                seen_ctp = true;
            }
        }
    }
    let log = stack.service_log();
    assert!(seen_btc, "未收到 BTCUSDT 加密货币 1m K线；服务日志={log}");
    assert!(seen_ctp, "未收到 cu2512 CTP tick 聚合 K线；服务日志={log}");
    assert!(
        log.contains("xili CTP tick received"),
        "服务未记录收到 CTP tick；服务日志={log}"
    );
    let csv = stack.data_dir().join("kline/xili/1m/20261130/BTCUSDT.csv");
    assert!(csv.exists(), "K线未落盘：{}", csv.display());
}

/// 品种前缀订阅：策略只订阅 `cu`，mock 展开为 cu2501/cu2512 并按共同分钟桶回放。
/// cu2501 只有 09:00 一根，cu2512 有 09:00 与 09:01 两根；09:01 只有 cu2512 有数据，
/// 不满足「所有合约该分钟都齐」，因此 09:01 整拍不推，只推 09:00 且两个合约同时出现。
#[tokio::test]
async fn product_prefix_subscription_replays_all_contracts() {
    let stack = support::TestStack::start_with_prefix_market().await;
    let mut ws = subscribe(stack.service_port(), "prefix_test", &["cu"]).await;

    let mut points: Vec<(String, i64)> = Vec::new();
    let ready = |points: &Vec<(String, i64)>| {
        points.iter().any(|(symbol, _)| symbol == "cu2501")
            && points.iter().any(|(symbol, _)| symbol == "cu2512")
    };
    // 收齐后再多观察一阵，确认 09:01 那拍确实没有被推上来。
    let collect_until = tokio::time::Instant::now() + Duration::from_secs(3);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline
        && (tokio::time::Instant::now() < collect_until || !ready(&points))
    {
        let frame = match tokio::time::timeout(Duration::from_millis(500), ws.next()).await {
            Ok(Some(Ok(frame))) => frame,
            _ => continue,
        };
        let Message::Text(text) = frame else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        for point in kline_frame_points(&v) {
            if !points.contains(&point) {
                points.push(point);
            }
        }
    }
    let log = stack.service_log();
    let cu2501: Vec<i64> = points
        .iter()
        .filter(|(symbol, _)| symbol == "cu2501")
        .map(|(_, start)| *start)
        .collect();
    let cu2512: Vec<i64> = points
        .iter()
        .filter(|(symbol, _)| symbol == "cu2512")
        .map(|(_, start)| *start)
        .collect();
    assert_eq!(
        cu2501,
        vec![1796000400000],
        "cu2501 应只有 09:00 一根；已收到={points:?}；服务日志={log}"
    );
    assert_eq!(
        cu2512,
        vec![1796000400000],
        "cu2512 只应在共同分钟桶 09:00 推一根（09:01 缺 cu2501 故整拍不推）；已收到={points:?}；服务日志={log}"
    );
}

/// 模拟所拒单路径：下单 REST 返回 accepted=false，服务必须收敛为 REJECTED 终态。
#[tokio::test]
async fn rejected_order_surfaces_as_rejected_status() {
    let stack = support::TestStack::start_with_reject_once().await;
    let cid = place_market(&stack.client()).await;
    let v = wait_json(&stack.client(), &filled_order_path(&cid), |v| {
        v["data"]["list"].as_array().is_some_and(|list| {
            list.iter()
                .any(|o| o["client_order_id"] == json!(cid) && o["status"] == json!("REJECTED"))
        })
    })
    .await;
    assert!(
        v["data"]["list"]
            .as_array()
            .is_some_and(|list| list.iter().any(|o| o["status"] == json!("REJECTED"))),
        "拒单未收敛为 REJECTED：{v}"
    );
}
