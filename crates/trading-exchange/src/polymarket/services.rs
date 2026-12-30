//! Polymarket「交易所级单例」共享服务：规则懒加载预热 + 公共行情流。
//!
//! 与 hyperliquid [`crate::hyperliquid::services`] 同位，但形态不同：
//! 预测市场标的数以万计且不断开新盘，**无全量规则同步意义**（deribit 懒加载
//! 先例）——规则按「行情兴趣集」逐标的 `GET /book` 预热进共享表，供
//! claim 前预检（tick 对齐/市价定价）与下单前置使用；公共行情独立 worker。

use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use serde_json::Value;
use trading_core::order_rule::OrderRuleTable;
use trading_core::quote::QuoteTable;
use trading_models::{InstrumentType, MarketKind, Venue};

use crate::polymarket::endpoint::Endpoints;
use crate::polymarket::market;
use crate::polymarket::rules;
use crate::polymarket::warm_gate::{self, ClosedTokens, FailureDecision};
use crate::port::{InterestKey, MarketInterest, QuoteObserver};

/// 规则预热周期：远小于行情变化尺度，快速补齐新兴趣标的规格。
const RULE_WARM_INTERVAL: Duration = Duration::from_secs(5);

/// `/book` 404 且带无盘口文案判终后的 reason 标识。
const TERMINAL_REASON_NOBOOK404: &str = "nobook404";

/// 启动交易所级共享服务（detached）。
pub(crate) fn spawn_shared(
    http: Client,
    endpoints: Endpoints,
    rules: Arc<OrderRuleTable>,
    quotes: Arc<QuoteTable>,
    interests: Arc<dyn MarketInterest>,
    observer: Option<Arc<dyn QuoteObserver>>,
) {
    // 预热循环与 Gamma 注入共用同一进程级终态/退避登记表。
    let closed = ClosedTokens::shared();
    spawn_rule_warm(
        http,
        endpoints.clone(),
        Arc::clone(&rules),
        Arc::clone(&interests),
        closed,
    );
    market::spawn_worker(endpoints, quotes, rules, interests, observer);
}

/// 规则预热循环：每轮把兴趣集中缺规则的 polymarket/spot 标的拉 `GET /book` 补进表。
fn spawn_rule_warm(
    http: Client,
    endpoints: Endpoints,
    table: Arc<OrderRuleTable>,
    interests: Arc<dyn MarketInterest>,
    closed: Arc<ClosedTokens>,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(RULE_WARM_INTERVAL);
        loop {
            tick.tick().await;
            let now_ms = chrono::Utc::now().timestamp_millis();
            warm_round(
                &http,
                &endpoints,
                &table,
                interests.as_ref(),
                &closed,
                now_ms,
            )
            .await;
        }
    });
}

/// 单轮预热观测计数（DEBUG 汇总与单测断言共用）。
#[derive(Debug, Default, PartialEq, Eq)]
struct WarmRoundStats {
    candidates: usize,
    terminal_skipped: usize,
    backoff_skipped: usize,
    attempted: usize,
}

/// 兴趣集内待预热 token 与被终态过滤的数量。
#[derive(Debug, Default, PartialEq, Eq)]
struct MissingTokens {
    tokens: Vec<String>,
    terminal_skipped: usize,
}

/// 单轮预热：终态不入队列、非终态失败按退避与 WARN 限频处置。
async fn warm_round(
    http: &Client,
    endpoints: &Endpoints,
    table: &OrderRuleTable,
    interests: &dyn MarketInterest,
    closed: &ClosedTokens,
    now_ms: i64,
) -> WarmRoundStats {
    let missing = missing_tokens(table, &interests.interests(), closed);
    let mut stats = WarmRoundStats {
        candidates: missing.tokens.len(),
        terminal_skipped: missing.terminal_skipped,
        backoff_skipped: 0,
        attempted: 0,
    };
    for token in missing.tokens {
        if !closed.retry_due(&token, now_ms) {
            stats.backoff_skipped += 1;
            continue;
        }
        stats.attempted += 1;
        match fetch_book(http, endpoints, &token).await {
            Ok(v) => match rules::parse_book(&token, &v, now_ms) {
                Ok(row) => {
                    // 盘口回来了：摘除终态/退避标记，正常市场不误伤。
                    closed.clear(&token);
                    table.put(row);
                }
                Err(e) => {
                    let decision = closed.record_failure(&token, "parse", now_ms);
                    log_failure(&token, "parse", &decision, now_ms, &e);
                }
            },
            Err(e) if e.is_terminal_404() => {
                let warn = closed.mark_terminal(&token, TERMINAL_REASON_NOBOOK404, now_ms);
                if warn {
                    tracing::warn!(
                        token,
                        reason = TERMINAL_REASON_NOBOOK404,
                        "polymarket 规则预热判终：/book 404 无盘口，移出预热队列"
                    );
                } else {
                    tracing::debug!(
                        token,
                        reason = TERMINAL_REASON_NOBOOK404,
                        "polymarket 规则预热终态重复命中（24h WARN 限频）"
                    );
                }
            }
            Err(e) => {
                let reason = e.reason();
                let decision = closed.record_failure(&token, &reason, now_ms);
                log_failure(&token, &reason, &decision, now_ms, &e);
            }
        }
    }
    tracing::debug!(
        candidates = stats.candidates,
        terminal_skipped = stats.terminal_skipped,
        backoff_skipped = stats.backoff_skipped,
        attempted = stats.attempted,
        "polymarket 规则预热本轮观测"
    );
    stats
}

fn log_failure(
    token: &str,
    reason: &str,
    decision: &FailureDecision,
    now_ms: i64,
    error: &dyn std::fmt::Display,
) {
    let retry_in_ms = decision.next_retry_ms.saturating_sub(now_ms);
    if decision.warn {
        tracing::warn!(
            token,
            reason,
            fails = decision.fails,
            retry_in_ms,
            error = %error,
            "polymarket 规则预热拉取失败"
        );
    } else {
        tracing::debug!(
            token,
            reason,
            fails = decision.fails,
            retry_in_ms,
            error = %error,
            "polymarket 规则预热拉取失败（24h WARN 限频）"
        );
    }
}

/// 兴趣集内缺规则行且未判终的 polymarket/spot 标的（去重排序）。
fn missing_tokens(
    table: &OrderRuleTable,
    keys: &[InterestKey],
    closed: &ClosedTokens,
) -> MissingTokens {
    let mut tokens: Vec<String> = keys
        .iter()
        .filter(|k| k.venue == Venue::Polymarket && k.kind == MarketKind::Spot)
        .map(|k| k.symbol.trim().to_string())
        .filter(|s| {
            !s.is_empty()
                && table
                    .get(&trading_models::OrderRuleKey::new(
                        "polymarket",
                        InstrumentType::Spot,
                        s,
                    ))
                    .is_none()
        })
        .collect();
    tokens.sort();
    tokens.dedup();
    let before = tokens.len();
    tokens.retain(|token| !closed.is_closed(token));
    MissingTokens {
        terminal_skipped: before - tokens.len(),
        tokens,
    }
}

/// `/book` 失败详情：保留 HTTP 状态与响应体，供终态判定与日志分级。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BookErr {
    pub(crate) status: Option<u16>,
    pub(crate) body: String,
    pub(crate) net: bool,
}

impl BookErr {
    /// 仅 404 且带「无盘口」文案判终；其它 404/4xx/5xx/网络/解析错走退避。
    pub(crate) fn is_terminal_404(&self) -> bool {
        self.status == Some(404) && self.body.contains(warm_gate::NO_ORDERBOOK_MARKER)
    }

    pub(crate) fn reason(&self) -> String {
        if self.net {
            "network".to_string()
        } else {
            match self.status {
                Some(code) if (200..300).contains(&code) => "decode".to_string(),
                Some(code) => format!("http-{code}"),
                None => "unknown".to_string(),
            }
        }
    }
}

impl std::fmt::Display for BookErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snippet: String = self.body.chars().take(200).collect();
        if self.net {
            write!(f, "polymarket /book 网络错误：{snippet}")
        } else {
            match self.status {
                Some(code) if (200..300).contains(&code) => {
                    write!(f, "polymarket /book 响应解析失败：{snippet}")
                }
                Some(code) => write!(f, "polymarket /book HTTP {code}：{snippet}"),
                None => write!(f, "polymarket /book 失败：{snippet}"),
            }
        }
    }
}

impl std::error::Error for BookErr {}

/// 公共盘口请求（无认证；规则懒加载与市价单盘口降级共用）。
pub(crate) async fn fetch_book(
    http: &Client,
    endpoints: &Endpoints,
    token: &str,
) -> Result<Value, BookErr> {
    let response = http
        .get(format!("{}/book", endpoints.rest))
        .query(&[("token_id", token)])
        .send()
        .await
        .map_err(|e| BookErr {
            status: None,
            body: e.to_string(),
            net: true,
        })?;
    let status = response.status().as_u16();
    let body = response.text().await.map_err(|e| BookErr {
        status: Some(status),
        body: e.to_string(),
        net: true,
    })?;
    if !(200..300).contains(&status) {
        return Err(BookErr {
            status: Some(status),
            body,
            net: false,
        });
    }
    serde_json::from_str::<Value>(&body).map_err(|e| BookErr {
        status: Some(status),
        body: e.to_string(),
        net: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port::MarketInterest;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use trading_models::OrderRuleKey;

    // 测试辅助桩：仅用于覆盖 MarketInterest 接口，部分用例未直接构造。
    #[allow(dead_code)]
    struct Fixed(Vec<InterestKey>);
    impl MarketInterest for Fixed {
        fn interests(&self) -> Vec<InterestKey> {
            self.0.clone()
        }
    }

    fn key(token: &str) -> InterestKey {
        InterestKey::new(Venue::Polymarket, MarketKind::Spot, token)
    }

    type BookResponder = dyn Fn(&str) -> (u16, String) + Send + Sync;

    /// 本地 mock `/book` server：记录逐次请求 token_id 与响应，零外网。
    async fn spawn_book_server(
        responder: impl Fn(&str) -> (u16, String) + Send + Sync + 'static,
    ) -> (Endpoints, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_task = Arc::clone(&seen);
        let responder: Arc<BookResponder> = Arc::new(responder);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let responder = Arc::clone(&responder);
                let seen = Arc::clone(&seen_task);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut byte = [0u8; 1];
                    loop {
                        if sock.read(&mut byte).await.unwrap_or(0) == 0 {
                            break;
                        }
                        buf.push(byte[0]);
                        if buf.ends_with(b"\r\n\r\n") || buf.len() > 16 * 1024 {
                            break;
                        }
                    }
                    let head = String::from_utf8_lossy(&buf);
                    let path = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or_default();
                    let token = path
                        .split_once("token_id=")
                        .map(|(_, rest)| rest.split('&').next().unwrap_or_default().to_string())
                        .unwrap_or_default();
                    seen.lock().unwrap().push(token.clone());
                    let (status, body) = responder(&token);
                    let reason = match status {
                        200 => "OK",
                        404 => "Not Found",
                        500 => "Internal Server Error",
                        _ => "Status",
                    };
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(response.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (
            Endpoints {
                rest: format!("http://{addr}"),
                data_rest: String::new(),
                ws: String::new(),
            },
            seen,
        )
    }

    #[test]
    fn missing_tokens_filters_venue_shape_dedup_and_present() {
        let table = OrderRuleTable::new();
        // 预置一个已知规则。
        table
            .put(rules::parse_book("known", &serde_json::json!({"tick_size": "0.01"}), 0).unwrap());
        let keys = vec![
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "a"),
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "a"),
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, "known"),
            InterestKey::new(Venue::Polymarket, MarketKind::Spot, " "),
            InterestKey::new(Venue::Deribit, MarketKind::Option, "BTC-1"),
        ];
        let gate = ClosedTokens::new();
        assert_eq!(
            missing_tokens(&table, &keys, &gate),
            MissingTokens {
                tokens: vec!["a".to_string()],
                terminal_skipped: 0,
            }
        );
    }

    #[test]
    fn terminal_tokens_do_not_enter_missing_queue() {
        let table = OrderRuleTable::new();
        let gate = ClosedTokens::new();
        assert!(gate.mark_closed("dead", "gamma-closed", 1));
        let keys = vec![key("dead"), key("live")];
        let missing = missing_tokens(&table, &keys, &gate);
        assert_eq!(missing.tokens, vec!["live".to_string()]);
        assert_eq!(missing.terminal_skipped, 1);
    }

    #[tokio::test]
    async fn book_404_with_marker_marks_terminal_and_second_round_makes_no_request() {
        let (endpoints, seen) = spawn_book_server(|_| {
            (
                404,
                r#"{"error":"No orderbook exists for the requested token id"}"#.to_string(),
            )
        })
        .await;
        let http = Client::new();
        let table = OrderRuleTable::new();
        let interests = Fixed(vec![key("closed-tok")]);
        let gate = ClosedTokens::new();

        let first = warm_round(&http, &endpoints, &table, &interests, &gate, 1_000_000).await;
        assert_eq!(first.candidates, 1);
        assert_eq!(first.attempted, 1);
        assert!(gate.is_closed("closed-tok"));
        assert_eq!(gate.reason_of("closed-tok").as_deref(), Some("nobook404"));
        assert_eq!(seen.lock().unwrap().len(), 1);

        let second = warm_round(&http, &endpoints, &table, &interests, &gate, 1_005_000).await;
        assert_eq!(second.candidates, 0);
        assert_eq!(second.terminal_skipped, 1);
        assert_eq!(second.attempted, 0);
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "终态 token 第二轮不得再请求 /book"
        );
    }

    #[tokio::test]
    async fn book_404_without_marker_backs_off_instead_of_terminal() {
        let (endpoints, seen) =
            spawn_book_server(|_| (404, r#"{"error":"not found"}"#.to_string())).await;
        let http = Client::new();
        let table = OrderRuleTable::new();
        let interests = Fixed(vec![key("plain-404")]);
        let gate = ClosedTokens::new();

        let first = warm_round(&http, &endpoints, &table, &interests, &gate, 1_000_000).await;
        assert_eq!(first.attempted, 1);
        assert!(!gate.is_closed("plain-404"));
        assert_eq!(gate.reason_of("plain-404").as_deref(), Some("http-404"));

        let skipped = warm_round(&http, &endpoints, &table, &interests, &gate, 1_004_999).await;
        assert_eq!(skipped.attempted, 0);
        assert_eq!(skipped.backoff_skipped, 1);
        assert_eq!(seen.lock().unwrap().len(), 1);

        let retried = warm_round(&http, &endpoints, &table, &interests, &gate, 1_005_000).await;
        assert_eq!(retried.attempted, 1);
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn non_terminal_failure_backoff_progresses_5s_30s_120s_in_rounds() {
        let (endpoints, seen) =
            spawn_book_server(|_| (500, r#"{"error":"boom"}"#.to_string())).await;
        let http = Client::new();
        let table = OrderRuleTable::new();
        let interests = Fixed(vec![key("flaky")]);
        let gate = ClosedTokens::new();

        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 0)
                .await
                .attempted,
            1
        );
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 4_999)
                .await
                .backoff_skipped,
            1
        );
        // 第二次失败：下一次退避 30s。
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 5_000)
                .await
                .attempted,
            1
        );
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 34_999)
                .await
                .backoff_skipped,
            1
        );
        // 第三次失败：退避封顶 120s。
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 35_000)
                .await
                .attempted,
            1
        );
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 154_999)
                .await
                .backoff_skipped,
            1
        );
        assert_eq!(
            warm_round(&http, &endpoints, &table, &interests, &gate, 155_000)
                .await
                .attempted,
            1
        );
        assert_eq!(seen.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn network_error_is_not_terminal_and_starts_backoff() {
        let endpoints = Endpoints {
            rest: "http://127.0.0.1:1".into(),
            data_rest: String::new(),
            ws: String::new(),
        };
        let gate = ClosedTokens::new();
        let interests = Fixed(vec![key("net-tok")]);
        let stats = warm_round(
            &Client::new(),
            &endpoints,
            &OrderRuleTable::new(),
            &interests,
            &gate,
            50_000,
        )
        .await;
        assert_eq!(stats.attempted, 1);
        assert!(!gate.is_closed("net-tok"));
        assert_eq!(gate.reason_of("net-tok").as_deref(), Some("network"));
        assert!(!gate.retry_due("net-tok", 54_999));
        assert!(gate.retry_due("net-tok", 55_000));
    }

    #[tokio::test]
    async fn successful_parse_book_clears_stale_mark_and_warms_normal_token() {
        let gate = Arc::new(ClosedTokens::new());
        let gate_in_server = Arc::clone(&gate);
        let (endpoints, seen) = spawn_book_server(move |_| {
            // 模拟拉取期间 Gamma 并发注入终态标记（误判保护竞态）。
            gate_in_server.mark_closed("race-tok", "gamma-closed", 1_000);
            (
                200,
                r#"{"tick_size":"0.01","min_order_size":"5"}"#.to_string(),
            )
        })
        .await;
        let table = OrderRuleTable::new();
        let interests = Fixed(vec![key("race-tok")]);

        let stats = warm_round(&Client::new(), &endpoints, &table, &interests, &gate, 2_000).await;
        assert_eq!(stats.candidates, 1);
        assert_eq!(stats.attempted, 1);
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert!(
            !gate.is_closed("race-tok"),
            "parse_book 成功必须摘除并发注入的终态标记"
        );
        assert!(table
            .get(&OrderRuleKey::new(
                "polymarket",
                InstrumentType::Spot,
                "race-tok"
            ))
            .is_some());

        // 正常新市场规则预热不受影响。
        let second = warm_round(&Client::new(), &endpoints, &table, &interests, &gate, 7_000).await;
        assert_eq!(second.candidates, 0, "规则补齐后不再进预热队列");
        assert_eq!(second.attempted, 0);
    }
}
