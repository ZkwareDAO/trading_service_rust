use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chrono::{DateTime, FixedOffset, NaiveDate, Utc};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::Mutex;
use trading_exchange::polymarket::warm_gate::ClosedTokens;

use super::message::{color_font, fixed, MONEY_SCALE};

pub(crate) const DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS: u64 = 7 * 24 * 60 * 60;
pub(crate) const DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS: u64 = 10_000;
pub(crate) const MAX_POLY_EXPIRY_TOTAL_BUDGET_MS: u64 = 10_000;
const GAMMA_MARKETS_URL: &str = "https://gamma-api.polymarket.com/markets";
const GAMMA_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const GAMMA_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(300);
const GAMMA_MAX_CONCURRENCY: usize = 4;
const GAMMA_MAX_BATCH_SIZE: usize = 10;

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

/// Polymarket 定时播报正文：标题 + 按到期日汇总段，不含逐 token 明细。
/// 无有效汇总行时返回空串，调用方据此跳过发送，避免只发标题。
pub(super) fn render_polymarket_expiry_report(user_name: &str, rows: &[ExpiryRow]) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let summary = render_expiry_summary(rows);
    format!("## 仓位播报 ({user_name} - polymarket)\n\n{summary}")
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
    /// 可选预热终态表句柄：接入后 Gamma 判终 token 注入规则预热过滤。
    closed: OnceLock<Arc<ClosedTokens>>,
}

#[derive(Deserialize)]
struct GammaMarket {
    #[serde(rename = "conditionId", default)]
    condition_id: Option<String>,
    #[serde(rename = "endDate", default)]
    end_date: Option<String>,
    #[serde(rename = "clobTokenIds", alias = "clob_token_ids", default)]
    clob_token_ids: Option<serde_json::Value>,
    #[serde(default)]
    closed: Option<bool>,
    #[serde(rename = "acceptingOrders", alias = "accepting_orders", default)]
    accepting_orders: Option<bool>,
    #[serde(rename = "resolutionStatus", alias = "resolution_status", default)]
    resolution_status: Option<String>,
}

impl GammaMarket {
    /// 终态判定：closed=true / acceptingOrders=false / resolutionStatus=resolved。
    fn terminal_reason(&self) -> Option<&'static str> {
        if self.closed == Some(true) {
            return Some("gamma-closed");
        }
        if self.accepting_orders == Some(false) {
            return Some("gamma-acceptingOrders");
        }
        if self
            .resolution_status
            .as_deref()
            .is_some_and(|status| status.trim().eq_ignore_ascii_case("resolved"))
        {
            return Some("gamma-resolutionStatus");
        }
        None
    }

    /// `clobTokenIds` 兼容字符串化 JSON 数组与原生数组两种响应形态。
    fn clob_tokens(&self) -> Vec<String> {
        let Some(value) = self.clob_token_ids.as_ref() else {
            return Vec::new();
        };
        let tokens: Vec<String> = match value {
            serde_json::Value::Array(items) => items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect(),
            serde_json::Value::String(raw) => serde_json::from_str(raw).unwrap_or_default(),
            _ => Vec::new(),
        };
        tokens
            .into_iter()
            .map(|token| token.trim().to_string())
            .filter(|token| !token.is_empty())
            .collect()
    }
}

impl GammaExpiryResolver {
    pub(super) fn new(ttl: Duration) -> Self {
        Self {
            http: reqwest::Client::new(),
            base_url: GAMMA_MARKETS_URL.to_string(),
            ttl,
            total_budget: Duration::from_millis(DEFAULT_POLY_EXPIRY_TOTAL_BUDGET_MS),
            cache: Mutex::new(HashMap::new()),
            closed: OnceLock::new(),
        }
    }

    /// 接入预热终态表（仅首次生效）；未接入时 Gamma 路径不产生副作用。
    pub(super) fn attach_closed_tokens(&self, closed: Arc<ClosedTokens>) {
        let _ = self.closed.set(closed);
    }

    #[cfg(test)]
    pub(super) fn for_test(base_url: String, ttl: Duration) -> Self {
        let mut resolver = Self::new(ttl);
        resolver.base_url = format!("{base_url}/markets");
        resolver
    }

    pub(super) fn with_total_budget(mut self, total_budget: Duration) -> Self {
        self.total_budget = total_budget;
        self
    }

    fn positive_ttl_ms(&self) -> i64 {
        i64::try_from(self.ttl.as_millis()).unwrap_or(i64::MAX)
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
        if ids.is_empty() {
            return HashMap::new();
        }
        let now_ms = Utc::now().timestamp_millis();
        let mut ends = HashMap::new();
        let work = self.resolve_ids_at(&ids, now_ms, &mut ends);
        if tokio::time::timeout(self.total_budget, work).await.is_err() {
            tracing::warn!(
                budget_ms = self.total_budget.as_millis() as u64,
                "Polymarket Gamma 批量查询达到总 deadline，剩余 condition 归为未知"
            );
        }
        ends
    }

    #[cfg(test)]
    async fn resolve_at(&self, condition_id: &str, now_ms: i64) -> Option<DateTime<Utc>> {
        let condition_id = normalize_condition_id(condition_id);
        if condition_id.is_empty() {
            return None;
        }
        let ids = BTreeSet::from([condition_id.clone()]);
        let mut ends = HashMap::new();
        self.resolve_ids_at(&ids, now_ms, &mut ends).await;
        ends.get(&condition_id).copied()
    }

    async fn resolve_ids_at(
        &self,
        ids: &BTreeSet<String>,
        now_ms: i64,
        ends: &mut HashMap<String, DateTime<Utc>>,
    ) {
        let mut misses = Vec::new();
        {
            let cache = self.cache.lock().await;
            for condition_id in ids {
                if let Some(entry) = cache.get(condition_id) {
                    if now_ms.saturating_sub(entry.fetched_at_ms) < entry.ttl_ms {
                        if let Some(end_at) = entry.end_at {
                            ends.insert(condition_id.clone(), end_at);
                        }
                        continue;
                    }
                }
                misses.push(condition_id.clone());
            }
        }
        if misses.is_empty() {
            return;
        }
        let batches = misses
            .chunks(GAMMA_MAX_BATCH_SIZE)
            .map(<[String]>::to_vec)
            .collect::<Vec<_>>();
        let mut stream = futures_util::stream::iter(batches)
            .map(|batch| async move { self.resolve_batch(&batch, now_ms).await })
            .buffer_unordered(GAMMA_MAX_CONCURRENCY);
        while let Some(found) = stream.next().await {
            ends.extend(found);
        }
    }

    /// 单批最多 10 个 condition：先查活跃市场，缺失项再查 `closed=true`。
    /// Gamma 默认不返回已关闭市场，而持仓可能仍在已到期市场中。
    async fn resolve_batch(&self, batch: &[String], now_ms: i64) -> HashMap<String, DateTime<Utc>> {
        let mut found = HashMap::new();
        let active_markets = match self.fetch_markets(batch, false).await {
            Ok(markets) => markets,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "Polymarket Gamma 到期日查询失败，本轮归为未知且保留旧缓存"
                );
                return found;
            }
        };
        let active_empty = active_markets.is_empty();
        let missing = self
            .apply_markets(batch, &active_markets, now_ms, &mut found)
            .await;
        if missing.is_empty() {
            return found;
        }
        let closed_markets = match self.fetch_markets(&missing, true).await {
            Ok(markets) => markets,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "Polymarket Gamma 已关闭市场到期日查询失败，本轮归为未知且保留旧缓存"
                );
                return found;
            }
        };
        let closed_empty = closed_markets.is_empty();
        let still_missing = self
            .apply_markets(&missing, &closed_markets, now_ms, &mut found)
            .await;
        if active_empty && closed_empty {
            let ttl_ms = i64::try_from(GAMMA_NEGATIVE_CACHE_TTL.as_millis()).unwrap_or(i64::MAX);
            let mut cache = self.cache.lock().await;
            for condition_id in still_missing {
                cache.insert(
                    condition_id,
                    CachedEnd {
                        end_at: None,
                        fetched_at_ms: now_ms,
                        ttl_ms,
                    },
                );
            }
        }
        found
    }

    /// 精确匹配请求的 conditionId；有匹配但 endDate 缺失/非法时不缓存、不回退，
    /// 返回未在当前响应中找到的 condition 供下一轮查询。
    async fn apply_markets(
        &self,
        requested: &[String],
        markets: &[GammaMarket],
        now_ms: i64,
        found: &mut HashMap<String, DateTime<Utc>>,
    ) -> Vec<String> {
        self.inject_terminal_tokens(markets, now_ms);
        let mut by_condition = HashMap::<String, Vec<&GammaMarket>>::new();
        for market in markets {
            let Some(condition_id) = market
                .condition_id
                .as_deref()
                .map(normalize_condition_id)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            by_condition.entry(condition_id).or_default().push(market);
        }
        let mut missing = Vec::new();
        let mut cache = self.cache.lock().await;
        let positive_ttl_ms = self.positive_ttl_ms();
        for condition_id in requested {
            let Some(matched) = by_condition.get(condition_id) else {
                missing.push(condition_id.clone());
                continue;
            };
            let end_at = matched
                .iter()
                .filter_map(|market| market.end_date.as_deref())
                .find_map(|raw| DateTime::parse_from_rfc3339(raw).ok())
                .map(|value| value.with_timezone(&Utc));
            if let Some(end_at) = end_at {
                cache.insert(
                    condition_id.clone(),
                    CachedEnd {
                        end_at: Some(end_at),
                        fetched_at_ms: now_ms,
                        ttl_ms: positive_ttl_ms,
                    },
                );
                found.insert(condition_id.clone(), end_at);
            }
        }
        missing
    }

    /// 命中终态字段的 market 把 `clobTokenIds` 逐个注入预热终态表。
    fn inject_terminal_tokens(&self, markets: &[GammaMarket], now_ms: i64) {
        let Some(closed) = self.closed.get() else {
            return;
        };
        for market in markets {
            let Some(reason) = market.terminal_reason() else {
                continue;
            };
            for token in market.clob_tokens() {
                if closed.mark_closed(&token, reason, now_ms) {
                    tracing::debug!(
                        token = %token,
                        reason,
                        "Polymarket Gamma 判终 token 注入预热过滤表"
                    );
                }
            }
        }
    }

    async fn fetch_markets(
        &self,
        condition_ids: &[String],
        closed_only: bool,
    ) -> anyhow::Result<Vec<GammaMarket>> {
        let mut query = condition_ids
            .iter()
            .map(|condition_id| ("condition_ids", condition_id.clone()))
            .collect::<Vec<_>>();
        query.push((
            "closed",
            if closed_only { "true" } else { "false" }.to_string(),
        ));
        let markets = self
            .http
            .get(&self.base_url)
            .query(&query)
            .timeout(GAMMA_REQUEST_TIMEOUT.min(self.total_budget))
            .send()
            .await?
            .error_for_status()?
            .json::<Vec<GammaMarket>>()
            .await?;
        Ok(markets)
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
    use trading_exchange::polymarket::warm_gate::ClosedTokens;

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
    fn polymarket_report_renders_only_expiry_summary_with_known_and_unknown() {
        let positions = vec![
            position("tok-yes", Some("c1"), Some(dec("1.25"))),
            position("tok-no", Some("c1"), Some(dec("-0.25"))),
            position("tok-c2", Some("c2"), Some(dec("2"))),
            position("tok-nocond", None, Some(dec("3"))),
        ];
        let end_dates = ends(&[("c1", "2026-12-18T12:00:00Z")]);
        let rows = aggregate_expiry_positions(&positions, &end_dates);

        let text = render_polymarket_expiry_report("pm1", &rows);

        assert_eq!(
            text,
            "## 仓位播报 (pm1 - polymarket)\n\n\
             **按到期日汇总（北京时间，PnL 单位 USDC）**\n\
             1218: 1 个市场 / 2 个 token，合计 PnL: <font color=\"info\">1.000000</font>\n\
             到期日未知: 可识别 1 个市场（总市场数未知） / 2 个 token，合计 PnL: <font color=\"info\">5.000000</font>（1 个 token 缺 condition，未计入市场数）"
        );
        for forbidden in [
            "tok-yes",
            "tok-no",
            "tok-c2",
            "tok-nocond",
            "c1",
            "c2",
            "方向",
            "市场价",
            "成本价",
            "代币数量",
            "盈亏金额",
            "盈亏百分比",
        ] {
            assert!(
                !text.contains(forbidden),
                "不得出现逐 token 明细 {forbidden}: {text}"
            );
        }
    }

    #[test]
    fn polymarket_report_unknown_only_still_renders_summary() {
        let positions = vec![position("tok", Some("c2"), None)];
        let rows = aggregate_expiry_positions(&positions, &HashMap::new());

        let text = render_polymarket_expiry_report("pm1", &rows);

        assert_eq!(
            text,
            "## 仓位播报 (pm1 - polymarket)\n\n\
             **按到期日汇总（北京时间，PnL 单位 USDC）**\n\
             到期日未知: 1 个市场 / 1 个 token，合计 PnL: <font color=\"info\">0.000000</font>（1 个 token 缺 PnL，按 0 计）"
        );
    }

    #[test]
    fn polymarket_report_empty_rows_returns_empty_for_skip() {
        assert_eq!(render_polymarket_expiry_report("pm1", &[]), "");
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
        if condition == Some("closed-market") {
            return Json(json!([{
                "conditionId": "closed-market",
                "endDate": "2026-12-20T16:00:00Z",
                "closed": true,
                "acceptingOrders": false,
                "clobTokenIds": "[\"tok-closed-yes\", \"tok-closed-no\"]"
            }]))
            .into_response();
        }
        if condition == Some("accepting-off") {
            return Json(json!([{
                "conditionId": "accepting-off",
                "endDate": "2026-12-20T16:00:00Z",
                "closed": false,
                "acceptingOrders": false,
                "clobTokenIds": ["tok-acc-yes", "tok-acc-no"]
            }]))
            .into_response();
        }
        if condition == Some("resolved-market") {
            return Json(json!([{
                "conditionId": "resolved-market",
                "endDate": "2026-12-20T16:00:00Z",
                "closed": false,
                "acceptingOrders": true,
                "resolutionStatus": "resolved",
                "clobTokenIds": "[\"tok-res-yes\"]"
            }]))
            .into_response();
        }
        if condition == Some("snake-market") {
            return Json(json!([{
                "conditionId": "snake-market",
                "endDate": "2026-12-20T16:00:00Z",
                "closed": false,
                "accepting_orders": false,
                "resolution_status": "resolved",
                "clob_token_ids": "[\"tok-snake-yes\"]"
            }]))
            .into_response();
        }
        if condition == Some("active-market") {
            return Json(json!([{
                "conditionId": "active-market",
                "endDate": "2026-12-21T16:00:00Z",
                "closed": false,
                "acceptingOrders": true,
                "resolutionStatus": "proposed",
                "clobTokenIds": "[\"tok-active-yes\", \"tok-active-no\"]"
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
            5,
            "缺 conditionId 的无效响应不得长缓存（active/closed 各一次，共 5 次）"
        );

        assert_eq!(resolver.resolve_at("fail-new", 1_000).await, None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            6,
            "传输失败不触发 closed 回退，也不写缓存"
        );
    }

    #[tokio::test]
    async fn empty_array_uses_five_minute_negative_cache() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        assert_eq!(resolver.resolve_at("empty", 1_000).await, None);
        assert_eq!(resolver.resolve_at("empty", 2_000).await, None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "需确认活跃与已关闭市场都不存在后才写短负缓存"
        );

        assert_eq!(resolver.resolve_at("empty", 301_000).await, None);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn invalid_date_and_no_match_are_not_long_cached() {
        let (base, calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));

        for condition in ["bad-date", "no-match"] {
            assert_eq!(resolver.resolve_at(condition, 1_000).await, None);
            assert_eq!(resolver.resolve_at(condition, 2_000).await, None);
        }

        assert_eq!(calls.load(Ordering::SeqCst), 6);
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

    #[tokio::test]
    async fn gamma_terminal_fields_inject_closed_tokens_with_snake_camel_fallback() {
        let (base, _calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));
        let closed = Arc::new(ClosedTokens::new());
        resolver.attach_closed_tokens(Arc::clone(&closed));

        for condition in [
            "closed-market",
            "accepting-off",
            "resolved-market",
            "snake-market",
        ] {
            assert_eq!(
                resolver.resolve_at(condition, 1_000).await,
                Some(end_at("2026-12-20T16:00:00Z")),
                "新增字段不得影响到期日解析：{condition}"
            );
        }

        assert_eq!(
            closed.reason_of("tok-closed-yes").as_deref(),
            Some("gamma-closed")
        );
        assert_eq!(
            closed.reason_of("tok-closed-no").as_deref(),
            Some("gamma-closed")
        );

        assert_eq!(
            closed.reason_of("tok-acc-yes").as_deref(),
            Some("gamma-acceptingOrders")
        );
        assert_eq!(
            closed.reason_of("tok-acc-no").as_deref(),
            Some("gamma-acceptingOrders")
        );

        assert_eq!(
            closed.reason_of("tok-res-yes").as_deref(),
            Some("gamma-resolutionStatus")
        );

        // snake_case 别名兜底：字段名大小写变体也能判终。
        assert_eq!(
            closed.reason_of("tok-snake-yes").as_deref(),
            Some("gamma-acceptingOrders")
        );
    }

    #[tokio::test]
    async fn gamma_active_market_does_not_mark_tokens_closed() {
        let (base, _calls) = spawn_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));
        let closed = Arc::new(ClosedTokens::new());
        resolver.attach_closed_tokens(Arc::clone(&closed));

        assert_eq!(
            resolver.resolve_at("active-market", 1_000).await,
            Some(end_at("2026-12-21T16:00:00Z"))
        );
        assert!(!closed.is_closed("tok-active-yes"));
        assert!(!closed.is_closed("tok-active-no"));
        assert_eq!(closed.reason_of("tok-active-yes"), None);
    }

    // 测试辅助：Gamma 桩共享状态（调用数/并发数/峰值并发数）。
    type GammaState = Arc<(Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>)>;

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
                    |State(state): State<GammaState>,
                     axum::extract::RawQuery(query): axum::extract::RawQuery| async move {
                        let conditions = query
                            .as_deref()
                            .unwrap_or_default()
                            .split('&')
                            .filter_map(|pair| pair.strip_prefix("condition_ids="))
                            .map(str::to_string)
                            .collect::<Vec<_>>();
                        let conditions = if conditions.is_empty() {
                            vec!["unknown".to_string()]
                        } else {
                            conditions
                        };
                        state.0.fetch_add(1, Ordering::SeqCst);
                        let previous = state.1.fetch_add(1, Ordering::SeqCst);
                        state.2.fetch_max(previous + 1, Ordering::SeqCst);
                        if conditions
                            .iter()
                            .any(|condition| condition.starts_with("slow"))
                        {
                            tokio::time::sleep(Duration::from_secs(5)).await;
                        } else if conditions
                            .iter()
                            .any(|condition| !condition.ends_with("fast"))
                        {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        state.1.fetch_sub(1, Ordering::SeqCst);
                        let markets = conditions
                            .into_iter()
                            .map(|condition| {
                                json!({
                                    "conditionId": condition,
                                    "endDate": "2026-12-18T16:00:00Z"
                                })
                            })
                            .collect::<Vec<_>>();
                        Json(json!(markets)).into_response()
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
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "12 个 condition 应按每批最多 10 个合并为 2 个请求"
        );
        assert!(
            max_in_flight.load(Ordering::SeqCst) <= 4,
            "最大并发批次不得超过 4"
        );
    }

    #[tokio::test]
    async fn resolve_many_deadline_cancels_slow_conditions_and_keeps_partial() {
        let (base, _calls, _max) = spawn_delayed_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60))
            .with_total_budget(Duration::from_millis(80));
        let mut ids = (0..10)
            .map(|index| format!("slow-{index:02}"))
            .collect::<Vec<_>>();
        ids.push("z-fast".to_string());

        let started = tokio::time::Instant::now();
        let ends = resolver.resolve_many(ids).await;

        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(ends.len(), 1, "只保留 deadline 前完成的查询");
        assert!(ends.contains_key("z-fast"));
    }

    async fn spawn_closed_aware_gamma() -> (String, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/markets",
                get(
                    |State(calls): State<Arc<AtomicUsize>>,
                     axum::extract::RawQuery(query): axum::extract::RawQuery| async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let raw = query.unwrap_or_default();
                        let closed_only = raw.split('&').any(|pair| pair == "closed=true");
                        let markets = raw
                            .split('&')
                            .filter_map(|pair| pair.strip_prefix("condition_ids="))
                            .filter(|condition| condition.starts_with("closed-") == closed_only)
                            .map(|condition| {
                                json!({
                                    "conditionId": condition,
                                    "endDate": "2026-12-18T16:00:00Z"
                                })
                            })
                            .collect::<Vec<_>>();
                        Json(json!(markets)).into_response()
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

    #[tokio::test]
    async fn resolve_many_queries_closed_markets_for_missing_conditions() {
        let (base, calls) = spawn_closed_aware_gamma().await;
        let resolver = GammaExpiryResolver::for_test(base, Duration::from_secs(60));
        let ids = vec!["active-1".to_string(), "closed-1".to_string()];

        let ends = resolver.resolve_many(ids.clone()).await;

        assert_eq!(ends.len(), 2);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "活跃批量响应缺少 closed-1，需再发一次仅含缺失项的 closed=true 批量"
        );
        let cached = resolver.resolve_many(ids).await;
        assert_eq!(cached.len(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "命中缓存后不得再请求");

        let closed_only = resolver.resolve_many(vec!["closed-2".to_string()]).await;
        assert_eq!(closed_only.len(), 1);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            4,
            "纯 closed 批次先查活跃为空后再回退 closed=true"
        );
    }
}
