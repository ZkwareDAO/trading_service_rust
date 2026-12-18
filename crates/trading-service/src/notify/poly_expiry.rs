use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::Mutex;

use super::message::{color_font, fixed, MONEY_SCALE};

pub(crate) const DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS: u64 = 7 * 24 * 60 * 60;
pub(crate) const DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS: u64 = 10_000;
pub(crate) const MAX_POLY_EXPIRY_TOTAL_BUDGET_MS: u64 = 10_000;
const GAMMA_MARKETS_URL: &str = "https://gamma-api.polymarket.com/markets";
const GAMMA_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const GAMMA_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(300);
const GAMMA_MAX_CONCURRENCY: usize = 4;

/// condition_id 去空白；EVM hex 统一小写，避免同一市场因大小写重复查询/计数。
pub(super) fn normalize_condition_id(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("0x") || trimmed.starts_with("0X") {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

/// 聚合输入保留 token/condition 与原始 PnL；重复 token 在汇总层去重。
#[derive(Debug, Clone)]
pub(super) struct ExpiryPosition {
    token_id: String,
    condition_id: Option<String>,
    unrealized_pnl: Option<Decimal>,
}

impl ExpiryPosition {
    pub(super) fn new(
        token_id: String,
        condition_id: Option<String>,
        unrealized_pnl: Option<Decimal>,
    ) -> Self {
        Self {
            token_id,
            condition_id,
            unrealized_pnl,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExpiryRow {
    date: Option<NaiveDate>,
    market_count: usize,
    unidentified_condition_tokens: usize,
    token_count: usize,
    missing_pnl: usize,
    pnl: Decimal,
}

#[derive(Default)]
struct MarketBucket {
    markets: HashSet<String>,
    unidentified_condition_tokens: usize,
    token_count: usize,
    missing_pnl: usize,
    pnl: Decimal,
}

impl MarketBucket {
    fn push(&mut self, condition_id: Option<String>, pnl: Option<Decimal>) {
        match condition_id {
            Some(condition_id) => {
                self.markets.insert(condition_id);
            }
            None => self.unidentified_condition_tokens += 1,
        }
        self.token_count += 1;
        match pnl {
            Some(value) => self.pnl += value,
            None => self.missing_pnl += 1,
        }
    }

    fn into_row(self, date: Option<NaiveDate>) -> ExpiryRow {
        ExpiryRow {
            date,
            market_count: self.markets.len(),
            unidentified_condition_tokens: self.unidentified_condition_tokens,
            token_count: self.token_count,
            missing_pnl: self.missing_pnl,
            pnl: self.pnl,
        }
    }
}

/// 按北京日期聚合；市场数按可识别 condition 去重，token 数按 token id 去重。
/// 缺 condition 的行保留 PnL 与 token 数，但不计入市场数。
pub(super) fn aggregate_expiry_positions(
    positions: &[ExpiryPosition],
    end_dates: &HashMap<String, DateTime<Utc>>,
) -> Vec<ExpiryRow> {
    let beijing = FixedOffset::east_opt(8 * 3600).expect("UTC+8 offset");
    let mut known = BTreeMap::<NaiveDate, MarketBucket>::new();
    let mut unknown = MarketBucket::default();
    let mut seen_tokens = HashSet::new();

    for position in positions {
        if !seen_tokens.insert(position.token_id.clone()) {
            continue;
        }
        let condition_id = position
            .condition_id
            .as_deref()
            .map(normalize_condition_id)
            .filter(|value| !value.is_empty());
        let date = condition_id
            .as_deref()
            .and_then(|id| end_dates.get(id))
            .map(|end| end.with_timezone(&beijing).date_naive());
        let bucket = match date {
            Some(date) => known.entry(date).or_default(),
            None => &mut unknown,
        };
        bucket.push(condition_id, position.unrealized_pnl);
    }

    let mut rows: Vec<_> = known
        .into_iter()
        .map(|(date, bucket)| bucket.into_row(Some(date)))
        .collect();
    if unknown.token_count > 0 {
        rows.push(unknown.into_row(None));
    }
    rows
}

pub(super) fn render_expiry_summary(rows: &[ExpiryRow]) -> String {
    let mut mmdd_counts = HashMap::<String, usize>::new();
    for row in rows.iter().filter_map(|row| row.date) {
        *mmdd_counts
            .entry(row.format("%m%d").to_string())
            .or_default() += 1;
    }

    let mut lines = vec!["**按到期日汇总（北京时间，PnL 单位 USDC）**".to_string()];
    for row in rows {
        let label = row
            .date
            .map(|date| {
                let mmdd = date.format("%m%d").to_string();
                if mmdd_counts.get(&mmdd).copied().unwrap_or(0) > 1 {
                    date.format("%Y-%m-%d").to_string()
                } else {
                    mmdd
                }
            })
            .unwrap_or_else(|| "到期日未知".to_string());
        let market_label = if row.unidentified_condition_tokens > 0 {
            if row.market_count == 0 {
                "市场数未知".to_string()
            } else {
                format!("可识别 {} 个市场（总市场数未知）", row.market_count)
            }
        } else {
            format!("{} 个市场", row.market_count)
        };
        let pnl = color_font(&fixed(row.pnl, MONEY_SCALE), row.pnl >= Decimal::ZERO);
        let mut line = format!(
            "{label}: {market_label} / {} 个 token，合计 PnL: {pnl}",
            row.token_count
        );
        if row.unidentified_condition_tokens > 0 {
            line.push_str(&format!(
                "（{} 个 token 缺 condition，未计入市场数）",
                row.unidentified_condition_tokens
            ));
        }
        if row.missing_pnl > 0 {
            line.push_str(&format!("（{} 个 token 缺 PnL，按 0 计）", row.missing_pnl));
        }
        lines.push(line);
    }
    lines.join("\n")
}

/// 只给 Polymarket 追加汇总；其他交易所保持原消息字符串完全不变。
pub(super) fn append_expiry_summary(content: &mut String, exchange: &str, rows: &[ExpiryRow]) {
    if exchange != "polymarket" || rows.is_empty() {
        return;
    }
    content.push_str("\n\n");
    content.push_str(&render_expiry_summary(rows));
}

#[derive(Clone)]
struct CachedEnd {
    end_at: Option<DateTime<Utc>>,
    fetched_at_ms: i64,
    ttl_ms: i64,
}

/// condition_id → Gamma endDate 的进程内缓存；失败/无效响应不覆盖旧值。
pub(super) struct GammaExpiryResolver {
    http: reqwest::Client,
    base_url: String,
    ttl: Duration,
    total_budget: Duration,
    cache: Mutex<HashMap<String, CachedEnd>>,
}

#[derive(Deserialize)]
struct GammaMarket {
    #[serde(rename = "conditionId", default)]
    condition_id: Option<String>,
    #[serde(rename = "endDate", default)]
    end_date: Option<String>,
}

enum GammaFetch {
    Found(DateTime<Utc>),
    Empty,
    Invalid,
}

impl GammaExpiryResolver {
    pub(super) fn new(ttl: Duration) -> Self {
        Self {
            http: reqwest::Client::new(),
            base_url: GAMMA_MARKETS_URL.to_string(),
            ttl,
            total_budget: Duration::from_millis(DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS),
            cache: Mutex::new(HashMap::new()),
        }
    }

    #[cfg(test)]
    fn for_test(base_url: String, ttl: Duration) -> Self {
        let mut resolver = Self::new(ttl);
        resolver.base_url = format!("{base_url}/markets");
        resolver
    }

    pub(super) fn with_total_budget(mut self, total_budget: Duration) -> Self {
        self.total_budget = total_budget;
        self
    }

    /// 有界并发查询一批 condition；总 deadline 到点后取消剩余请求，只返回已完成项。
    pub(super) async fn resolve_many(
        &self,
        condition_ids: impl IntoIterator<Item = String>,
    ) -> HashMap<String, DateTime<Utc>> {
        let ids = condition_ids
            .into_iter()
            .map(|id| normalize_condition_id(&id))
            .filter(|id| !id.is_empty())
            .collect::<BTreeSet<_>>();
        let mut ends = HashMap::new();
        let work = async {
            let mut stream = futures_util::stream::iter(ids)
                .map(|condition_id| async move {
                    let now_ms = Utc::now().timestamp_millis();
                    let end_at = self.resolve_at(&condition_id, now_ms).await;
                    (condition_id, end_at)
                })
                .buffer_unordered(GAMMA_MAX_CONCURRENCY);
            while let Some((condition_id, end_at)) = stream.next().await {
                if let Some(end_at) = end_at {
                    ends.insert(condition_id, end_at);
                }
            }
        };
        if tokio::time::timeout(self.total_budget, work).await.is_err() {
            tracing::warn!(
                budget_ms = self.total_budget.as_millis() as u64,
                "Polymarket Gamma 批量查询达到总 deadline，剩余 condition 归为未知"
            );
        }
        ends
    }

    async fn resolve_at(&self, condition_id: &str, now_ms: i64) -> Option<DateTime<Utc>> {
        let condition_id = normalize_condition_id(condition_id);
        let cached = self.cache.lock().await.get(&condition_id).cloned();
        if let Some(entry) = &cached {
            if now_ms.saturating_sub(entry.fetched_at_ms) < entry.ttl_ms {
                return entry.end_at;
            }
        }

        match self.fetch_end_at(&condition_id).await {
            Ok(GammaFetch::Found(end_at)) => {
                self.cache.lock().await.insert(
                    condition_id,
                    CachedEnd {
                        end_at: Some(end_at),
                        fetched_at_ms: now_ms,
                        ttl_ms: i64::try_from(self.ttl.as_millis()).unwrap_or(i64::MAX),
                    },
                );
                Some(end_at)
            }
            Ok(GammaFetch::Empty) => {
                self.cache.lock().await.insert(
                    condition_id,
                    CachedEnd {
                        end_at: None,
                        fetched_at_ms: now_ms,
                        ttl_ms: i64::try_from(GAMMA_NEGATIVE_CACHE_TTL.as_millis())
                            .unwrap_or(i64::MAX),
                    },
                );
                None
            }
            Ok(GammaFetch::Invalid) => None,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "Polymarket Gamma 到期日查询失败，本轮归为未知且保留旧缓存"
                );
                None
            }
        }
    }

    async fn fetch_end_at(&self, condition_id: &str) -> anyhow::Result<GammaFetch> {
        let markets = self
            .http
            .get(&self.base_url)
            .query(&[("condition_ids", condition_id)])
            .timeout(GAMMA_REQUEST_TIMEOUT.min(self.total_budget))
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<GammaMarket>>()
            .await?;
        if markets.is_empty() {
            return Ok(GammaFetch::Empty);
        }
        let end_at = markets
            .into_iter()
            .filter(|market| {
                market
                    .condition_id
                    .as_deref()
                    .map(normalize_condition_id)
                    .as_deref()
                    == Some(condition_id)
            })
            .filter_map(|market| market.end_date)
            .find_map(|raw| DateTime::parse_from_rfc3339(&raw).ok())
            .map(|value| value.with_timezone(&Utc));
        Ok(end_at.map_or(GammaFetch::Invalid, GammaFetch::Found))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::extract::{Query, State};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::{Json, Router};
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use serde_json::json;

    use super::*;

    fn dec(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn end_at(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn position(token: &str, condition: Option<&str>, pnl: Option<Decimal>) -> ExpiryPosition {
        ExpiryPosition::new(token.to_string(), condition.map(str::to_string), pnl)
    }

    fn ends(entries: &[(&str, &str)]) -> HashMap<String, DateTime<Utc>> {
        entries
            .iter()
            .map(|(condition, value)| ((*condition).to_string(), end_at(value)))
            .collect()
    }

    #[test]
    fn beijing_midnight_crossing_groups_by_local_date_and_sorts() {
        let positions = vec![
            position("tok-1", Some("c1"), Some(dec("1"))),
            position("tok-2", Some("c2"), Some(dec("2"))),
        ];
        let end_dates = ends(&[
            ("c1", "2026-12-18T15:59:59Z"),
            ("c2", "2026-12-18T16:00:00Z"),
        ]);

        let rows = aggregate_expiry_positions(&positions, &end_dates);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].date.unwrap().format("%m%d").to_string(), "1218");
        assert_eq!(rows[1].date.unwrap().format("%m%d").to_string(), "1219");
    }

    #[test]
    fn yes_no_tokens_merge_into_one_market_and_sum_pnl() {
        let positions = vec![
            position("yes", Some("c1"), Some(dec("1.25"))),
            position("no", Some("c1"), Some(dec("-0.25"))),
            position("other", Some("c2"), Some(dec("3"))),
        ];
        let end_dates = ends(&[
            ("c1", "2026-12-18T12:00:00Z"),
            ("c2", "2026-12-18T13:00:00Z"),
        ]);

        let rows = aggregate_expiry_positions(&positions, &end_dates);

        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.market_count, 2);
        assert_eq!(row.token_count, 3);
        assert_eq!(row.pnl, dec("4.00"));
        assert_eq!(row.missing_pnl, 0);
    }

    #[test]
    fn missing_pnl_counts_once_and_duplicate_token_does_not_double_count() {
        let positions = vec![
            position("yes", Some("c1"), Some(dec("2.5"))),
            position("no", Some("c1"), None),
            position("yes", Some("c1"), Some(dec("2.5"))),
        ];
        let end_dates = ends(&[("c1", "2026-12-18T12:00:00Z")]);

        let rows = aggregate_expiry_positions(&positions, &end_dates);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].market_count, 1);
        assert_eq!(rows[0].token_count, 2);
        assert_eq!(rows[0].pnl, dec("2.5"));
        assert_eq!(rows[0].missing_pnl, 1);
        let text = render_expiry_summary(&rows);
        assert!(text.contains("1 个 token 缺 PnL，按 0 计"), "{text}");
        assert!(text.contains("1 个市场 / 2 个 token"), "{text}");
    }

    #[test]
    fn unknown_expiry_is_last_and_missing_condition_does_not_disappear() {
        let positions = vec![
            position("known", Some("c1"), Some(dec("1"))),
            position("unknown", Some("c2"), Some(dec("2"))),
            position("no-condition", None, Some(dec("3"))),
        ];
        let end_dates = ends(&[("c1", "2026-12-18T12:00:00Z")]);

        let rows = aggregate_expiry_positions(&positions, &end_dates);

        assert_eq!(rows.len(), 2);
        assert!(rows[0].date.is_some());
        assert!(rows[1].date.is_none());
        assert_eq!(rows[1].market_count, 1);
        assert_eq!(rows[1].unidentified_condition_tokens, 1);
        assert_eq!(rows[1].token_count, 2);
        assert_eq!(rows[1].pnl, dec("5"));
        let text = render_expiry_summary(&rows);
        assert!(text.find("1218").unwrap() < text.find("到期日未知").unwrap());
        assert!(text.contains("总市场数未知"), "{text}");
        assert!(text.contains("1 个 token 缺 condition"), "{text}");
    }

    #[test]
    fn yes_no_without_condition_are_not_counted_as_markets() {
        let positions = vec![
            position("yes", None, Some(dec("1.5"))),
            position("no", Some("   "), Some(dec("-0.5"))),
        ];

        let rows = aggregate_expiry_positions(&positions, &HashMap::new());

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].market_count, 0);
        assert_eq!(rows[0].unidentified_condition_tokens, 2);
        assert_eq!(rows[0].token_count, 2);
        assert_eq!(rows[0].pnl, dec("1"));
        let text = render_expiry_summary(&rows);
        assert!(text.contains("市场数未知"), "{text}");
        assert!(
            text.contains("2 个 token 缺 condition，未计入市场数"),
            "{text}"
        );
    }

    #[test]
    fn same_mmdd_in_different_years_is_disambiguated_with_year() {
        let positions = vec![
            position("c26", Some("c26"), Some(dec("1"))),
            position("c27", Some("c27"), Some(dec("2"))),
        ];
        let end_dates = ends(&[
            ("c26", "2026-12-18T12:00:00Z"),
            ("c27", "2027-12-18T12:00:00Z"),
        ]);

        let rows = aggregate_expiry_positions(&positions, &end_dates);
        let text = render_expiry_summary(&rows);

        assert!(text.contains("2026-12-18:"), "{text}");
        assert!(text.contains("2027-12-18:"), "{text}");
        assert!(!text.contains("1218:"), "{text}");
    }

    #[test]
    fn non_polymarket_content_is_byte_for_byte_unchanged() {
        use crate::notify::message::{render_position_report, LeverageDisplay, PositionReportItem};

        let item = PositionReportItem {
            instrument: "BTCUSDT",
            side: trading_models::Side::Buy,
            market_price: dec("50000"),
            entry_price: dec("49000"),
            quantity: dec("0.1"),
            leverage: Some(LeverageDisplay::Multiple(3)),
            pnl: dec("100"),
            roi: dec("0.02"),
        };
        let original = render_position_report("acct", "binance", &[item]);
        let positions = vec![position("yes", Some("c1"), Some(dec("1")))];
        let rows = aggregate_expiry_positions(&positions, &ends(&[("c1", "2026-12-18T12:00:00Z")]));
        let mut content = original.clone();

        append_expiry_summary(&mut content, "binance", &rows);

        assert_eq!(content, original);
        assert!(!content.contains("按到期日汇总"));
    }

    async fn spawn_gamma() -> (String, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/markets",
                get(
                    |State(calls): State<Arc<AtomicUsize>>,
                     Query(query): Query<HashMap<String, String>>| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let condition = query.get("condition_ids").map(String::as_str);
                        gamma_response(condition)
                    },
                ),
            )
            .with_state(Arc::clone(&calls));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), calls)
    }

    fn gamma_response(condition: Option<&str>) -> Response {
        if matches!(condition, Some("fail" | "fail-new")) {
            return (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "mock gamma failure"})),
            )
                .into_response();
        }
        if condition == Some("missing") {
            return Json(json!([{}])).into_response();
        }
        if condition == Some("empty") {
            return Json(json!([])).into_response();
        }
        if condition == Some("bad-date") {
            return Json(json!([{
                "conditionId": "bad-date",
                "endDate": "not-an-rfc3339-date"
            }]))
            .into_response();
        }
        if condition == Some("no-match") {
            return Json(json!([{
                "conditionId": "another-market",
                "endDate": "2026-12-18T16:00:00Z"
            }]))
            .into_response();
        }
        if condition == Some("multi") {
            return Json(json!([
                {"conditionId": "other-market", "endDate": "2020-01-01T00:00:00Z"},
                {"conditionId": "multi", "endDate": "2026-12-19T16:00:00Z"}
            ]))
            .into_response();
        }
        if condition == Some("0xabc") {
            return Json(json!([{
                "conditionId": "0xABC",
                "endDate": "2026-12-20T16:00:00Z"
            }]))
            .into_response();
        }
        Json(json!([{"conditionId": "c1", "endDate": "2026-12-18T16:00:00Z"}])).into_response()
    }

    #[tokio::test]
    async fn resolver_cache_hits_until_ttl_expires() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        let first = resolver.resolve_at("c1", 1_000).await;
        let second = resolver.resolve_at("c1", 60_999).await;
        assert_eq!(first, Some(end_at("2026-12-18T16:00:00Z")));
        assert_eq!(second, first);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let expired = resolver.resolve_at("c1", 61_000).await;
        assert_eq!(expired, first);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn gamma_failure_degrades_unknown_and_keeps_old_cache() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));
        let cached = CachedEnd {
            end_at: Some(end_at("2026-12-18T16:00:00Z")),
            fetched_at_ms: 1,
            ttl_ms: 60_000,
        };
        resolver
            .cache
            .lock()
            .await
            .insert("fail".to_string(), cached.clone());

        let degraded = resolver.resolve_at("fail", 100_000).await;
        assert_eq!(degraded, None, "查询失败当轮必须归为未知");
        assert!(
            resolver.cache.lock().await.contains_key("fail"),
            "失败不得清空已有缓存"
        );

        assert_eq!(resolver.resolve_at("missing", 1_000).await, None);
        assert_eq!(resolver.resolve_at("missing", 2_000).await, None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "缺 conditionId 的无效响应不得长缓存"
        );

        assert_eq!(resolver.resolve_at("fail-new", 1_000).await, None);
    }

    #[tokio::test]
    async fn empty_array_uses_five_minute_negative_cache() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        assert_eq!(resolver.resolve_at("empty", 1_000).await, None);
        assert_eq!(resolver.resolve_at("empty", 2_000).await, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        assert_eq!(resolver.resolve_at("empty", 301_000).await, None);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn invalid_date_and_no_match_are_not_long_cached() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        for condition in ["bad-date", "no-match"] {
            assert_eq!(resolver.resolve_at(condition, 1_000).await, None);
            assert_eq!(resolver.resolve_at(condition, 2_000).await, None);
        }

        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn response_selects_matching_condition_and_normalizes_evm_hex() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        let selected = resolver.resolve_at("multi", 1_000).await;
        assert_eq!(selected, Some(end_at("2026-12-19T16:00:00Z")));
        assert_eq!(resolver.resolve_at("multi", 2_000).await, selected);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let normalized = resolver.resolve_at(" 0xAbC ", 3_000).await;
        assert_eq!(normalized, Some(end_at("2026-12-20T16:00:00Z")));
        assert!(resolver.cache.lock().await.contains_key("0xabc"));
        assert_eq!(resolver.resolve_at("0XABC", 4_000).await, normalized);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    async fn spawn_delayed_gamma() -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let current = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let state = Arc::new((
            Arc::clone(&calls),
            Arc::clone(&current),
            Arc::clone(&max_in_flight),
        ));
        let app = Router::new()
            .route(
                "/markets",
                get(
                    |State(state): State<
                        Arc<(Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>)>,
                    >,
                     Query(query): Query<HashMap<String, String>>| async move {
                        let condition = query
                            .get("condition_ids")
                            .cloned()
                            .unwrap_or_else(|| "unknown".to_string());
                        state.0.fetch_add(1, Ordering::SeqCst);
                        let previous = state.1.fetch_add(1, Ordering::SeqCst);
                        state.2.fetch_max(previous + 1, Ordering::SeqCst);
                        if condition.starts_with("slow") {
                            tokio::time::sleep(Duration::from_secs(5)).await;
                        } else if condition != "fast" {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        state.1.fetch_sub(1, Ordering::SeqCst);
                        Json(json!([{
                            "conditionId": condition,
                            "endDate": "2026-12-18T16:00:00Z"
                        }]))
                        .into_response()
                    },
                ),
            )
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), calls, max_in_flight)
    }

    #[tokio::test]
    async fn resolve_many_caps_concurrency_at_four() {
        let (base, calls, max_in_flight) = spawn_delayed_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60))
            .with_total_budget(Duration::from_secs(2));
        let ids = (0..12).map(|index| format!("c{index}")).collect::<Vec<_>>();

        let ends = resolver.resolve_many(ids).await;

        assert_eq!(ends.len(), 12);
        assert_eq!(calls.load(Ordering::SeqCst), 12);
        assert!(
            max_in_flight.load(Ordering::SeqCst) <= 4,
            "最大并发不得超过 4"
        );
    }

    #[tokio::test]
    async fn resolve_many_deadline_cancels_slow_conditions_and_keeps_partial() {
        let (base, _calls, _max) = spawn_delayed_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60))
            .with_total_budget(Duration::from_millis(80));
        let mut ids = vec!["fast".to_string()];
        ids.extend((0..12).map(|index| format!("slow-{index}")));

        let started = tokio::time::Instant::now();
        let ends = resolver.resolve_many(ids).await;

        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(ends.len(), 1, "只保留 deadline 前完成的查询");
        assert!(ends.contains_key("fast"));
    }
}
