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
use crate::port::{InterestKey, MarketInterest, QuoteObserver};

/// 规则预热周期：远小于行情变化尺度，快速补齐新兴趣标的规格。
const RULE_WARM_INTERVAL: Duration = Duration::from_secs(5);

/// 启动交易所级共享服务（detached）。
pub(crate) fn spawn_shared(
    http: Client,
    endpoints: Endpoints,
    rules: Arc<OrderRuleTable>,
    quotes: Arc<QuoteTable>,
    interests: Arc<dyn MarketInterest>,
    observer: Option<Arc<dyn QuoteObserver>>,
) {
    spawn_rule_warm(
        http,
        endpoints.clone(),
        Arc::clone(&rules),
        Arc::clone(&interests),
    );
    market::spawn_worker(endpoints, quotes, rules, interests, observer);
}

/// 规则预热循环：每轮把兴趣集中缺规则的 polymarket/spot 标的拉 `GET /book` 补进表。
fn spawn_rule_warm(
    http: Client,
    endpoints: Endpoints,
    table: Arc<OrderRuleTable>,
    interests: Arc<dyn MarketInterest>,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(RULE_WARM_INTERVAL);
        loop {
            tick.tick().await;
            for token in missing_tokens(&table, &interests.interests()) {
                match fetch_book(&http, &endpoints, &token).await {
                    Ok(v) => {
                        let fetched = chrono::Utc::now().timestamp_millis();
                        match rules::parse_book(&token, &v, fetched) {
                            Ok(row) => table.put(row),
                            Err(e) => tracing::warn!(token, error = %e, "polymarket 规则解析失败"),
                        }
                    }
                    // 单标的失败只告警，等下轮（不阻断其余、不重连语义）。
                    Err(e) => tracing::warn!(token, error = %e, "polymarket 规则预热拉取失败"),
                }
            }
        }
    });
}

/// 兴趣集内缺规则行的 polymarket/spot 标的（去重排序）。
fn missing_tokens(table: &OrderRuleTable, keys: &[InterestKey]) -> Vec<String> {
    let mut out: Vec<String> = keys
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
    out.sort();
    out.dedup();
    out
}

/// 公共盘口请求（无认证；规则懒加载与市价单盘口降级共用）。
pub(crate) async fn fetch_book(
    http: &Client,
    endpoints: &Endpoints,
    token: &str,
) -> anyhow::Result<Value> {
    Ok(http
        .get(format!("{}/book", endpoints.rest))
        .query(&[("token_id", token)])
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port::MarketInterest;

    // 测试辅助桩：仅用于覆盖 MarketInterest 接口，部分用例未直接构造。
    #[allow(dead_code)]
    struct Fixed(Vec<InterestKey>);
    impl MarketInterest for Fixed {
        fn interests(&self) -> Vec<InterestKey> {
            self.0.clone()
        }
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
        assert_eq!(missing_tokens(&table, &keys), vec!["a".to_string()]);
    }
}
