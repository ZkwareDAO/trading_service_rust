//! 仓位定时播报与告警（**纯通知、无业务操作**）。
//!
//! 每 1h 三个动作：播报 C 发 `position` 档（[`NotifyKind::PositionReport`]），
//! ROI 告警与未设规则告警发 `risk` 档（[`NotifyKind::RoiAlert`] /
//! [`NotifyKind::NoRuleAlert`]）：
//! 1. **播报 C**：按交易所档案取数——交易所快照账户经注册表拉 `get_positions`，
//!    本地仓位账户（CTP，持仓查询无实时 mark）直接读已重估的活跃仓位——
//!    按账户渲染一条 markdown；
//! 2. **告警 1**：档案登记阈值的交易所，活跃仓位 `roi <= 阈值`（默认 -0.20）；
//! 3. **告警 2**：仅 deribit、ctp（且档案登记阈值），按「账户 × 标的」查是否存在
//!    active 的 risk 类型规则（规则按 position_id 绑定仓位），未覆盖者播报。
//!
//! 与 [`super::NotifyHub`] 同风格：fire-and-forget，任何失败只 `warn!`，
//! 绝不影响交易路径；URL 未配置则整轮静默（零外联）。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;
use trading_exchange::api::{OrderPositionSide, PositionInfo, PositionSnapshot};
use trading_exchange::registry::ExchangeRegistry;
use trading_models::Side;
use trading_store::positions::PositionRepo;
use trading_store::rules::RuleRepo;
use trading_store::{AccountBrief, AccountManager};

use super::channel::{FeishuTier, NotifyKind};
use super::message::{
    render_no_rule_positions, render_position_report, render_roi_alert, LeverageDisplay,
    NoRuleItem, PositionReportItem,
};
use super::poly_expiry::{
    aggregate_expiry_positions, render_polymarket_expiry_report, ExpiryPosition, ExpiryRow,
    GammaExpiryResolver, DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS,
};
use super::profile::{NotifyProfiles, ReportLeverageLine, ReportSource};
use super::NotifyHub;

/// 默认 ROI 告警阈值：-20%（比率口径）。
pub fn default_roi_alert_threshold() -> Decimal {
    Decimal::new(-20, 2)
}

/// 告警分组：`(account_id, exchange)` → 活跃仓位引用（BTreeMap 稳定排序）。
type AlertGroups<'a> = BTreeMap<(u64, String), Vec<&'a trading_models::Position>>;

/// 告警 2 的「已覆盖」索引：活跃 risk 规则按**仓位 id** 绑定（risk 规则的
/// `instrument` 恒为空，见 `service.rs` 建规则口径），故优先以
/// `(account_id, position_id)` 匹配持仓；仅 `position_id == 0` 且带标的的
/// 历史/其他形态才回退按 `(account_id, instrument)` 匹配。
#[derive(Default)]
struct RuleCoverage {
    /// 按仓位绑定的规则：`(account_id, position_id)`。
    positions: HashSet<(u64, u64)>,
    /// 按标的兜底的规则：`(account_id, instrument)`。
    instruments: HashSet<(u64, String)>,
}

impl RuleCoverage {
    /// 从活跃规则构建覆盖索引（非 risk 类型不参与）。
    fn from_risk_rules(rules: &[trading_models::WatchRule]) -> Self {
        let mut coverage = Self::default();
        for rule in rules {
            if rule.rule_type != trading_models::WatchRuleType::Risk {
                continue;
            }
            if rule.position_id != 0 {
                coverage
                    .positions
                    .insert((rule.account_id, rule.position_id));
            } else if !rule.instrument.is_empty() {
                coverage
                    .instruments
                    .insert((rule.account_id, rule.instrument.clone()));
            }
        }
        coverage
    }

    /// 该活跃仓位是否已被某条 risk 规则覆盖。
    fn covers(&self, p: &trading_models::Position) -> bool {
        self.positions.contains(&(p.account_id, p.id))
            || self
                .instruments
                .contains(&(p.account_id, p.instrument.clone()))
    }
}

/// 告警 1 过滤 + 分组（纯函数）：仅档案带阈值的交易所参与，`roi <= threshold`
/// 进入；按 `(account_id, exchange)` 分组，BTreeMap 保证稳定顺序。
///
/// 注意：`position.roi` 统一为保证金口径（pnl/占用保证金），各所语义一致。
fn roi_alert_groups<'a>(
    active: &'a [trading_models::Position],
    profiles: &NotifyProfiles,
) -> AlertGroups<'a> {
    let mut groups = AlertGroups::new();
    for p in active {
        let Some(threshold) = profiles.get(&p.exchange).alert_threshold else {
            continue;
        };
        // 严格大于才跳过：恰好等于阈值也要告警。
        if p.roi > threshold {
            continue;
        }
        groups
            .entry((p.account_id, p.exchange.clone()))
            .or_default()
            .push(p);
    }
    groups
}

/// 告警 2 允许的交易所白名单（精准匹配；`ctp-leg` 等来源不参与）。
fn in_no_rule_alert_scope(exchange: &str) -> bool {
    exchange == "deribit" || exchange == "ctp"
}

/// 告警 2 过滤 + 分组（纯函数）：仅 deribit/ctp 且档案登记阈值（Some）的交易所参与；
/// 已被 active risk 规则覆盖的持仓（按 position_id 优先、instrument 兜底）跳过；
/// 同账户同交易所同标的只保留一条。
fn no_rule_alert_groups<'a>(
    active: &'a [trading_models::Position],
    coverage: &RuleCoverage,
    profiles: &NotifyProfiles,
) -> AlertGroups<'a> {
    let mut groups = AlertGroups::new();
    for p in active {
        if !in_no_rule_alert_scope(&p.exchange) {
            continue;
        }
        // 参与告警仍要求档案登记阈值：deribit/ctp 未登记阈值也不参与。
        if profiles.get(&p.exchange).alert_threshold.is_none() {
            continue;
        }
        if coverage.covers(p) {
            continue;
        }
        let items = groups
            .entry((p.account_id, p.exchange.clone()))
            .or_default();
        if !items.iter().any(|i| i.instrument == p.instrument) {
            items.push(p);
        }
    }
    groups
}

/// 距下一个整点的毫秒数（整点对齐用）：如 10:30:00 → 30 分钟。
/// 恰在整点（余 0）时按「下一整点」处理，返回整 1h，避免 sleep(0) 与
/// interval 首 tick 重叠成连发两轮。
pub(crate) fn millis_until_next_hour(now_ms: i64) -> u64 {
    const HOUR_MS: i64 = 3_600_000;
    let into_hour = now_ms.rem_euclid(HOUR_MS);
    let delta = if into_hour == 0 {
        HOUR_MS
    } else {
        HOUR_MS - into_hour
    };
    delta as u64
}

/// 仓位播报 / 告警依赖（均为廉价 clone 句柄）。
#[derive(Clone)]
pub struct PositionReporter {
    hub: NotifyHub,
    registry: Arc<ExchangeRegistry>,
    accounts: AccountManager,
    positions: PositionRepo,
    rules: RuleRepo,
    poly_expiry: Arc<GammaExpiryResolver>,
}

impl PositionReporter {
    pub fn new(
        hub: NotifyHub,
        registry: Arc<ExchangeRegistry>,
        accounts: AccountManager,
        positions: PositionRepo,
        rules: RuleRepo,
    ) -> Self {
        Self {
            hub,
            registry,
            accounts,
            positions,
            rules,
            poly_expiry: Arc::new(GammaExpiryResolver::new(Duration::from_secs(
                DEFAULT_POLY_EXPIRY_CACHE_TTL_SECS,
            ))),
        }
    }

    pub fn with_polymarket_expiry_config(mut self, ttl: Duration, total_budget: Duration) -> Self {
        self.poly_expiry = Arc::new(GammaExpiryResolver::new(ttl).with_total_budget(total_budget));
        self
    }

    /// 注入 Polymarket 预热终态表：Gamma 判终 token 与规则预热共享同一登记。
    pub fn with_closed_tokens(
        self,
        closed: Arc<trading_exchange::polymarket::warm_gate::ClosedTokens>,
    ) -> Self {
        self.poly_expiry.attach_closed_tokens(closed);
        self
    }

    /// 启动 1h 定时任务；**整点对齐**（对齐 Go 版 crontab 语义）：
    /// 先睡到下一个整点再跑首轮，此后每小时整点一轮（重启不漂移）。
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let wait = millis_until_next_hour(chrono::Utc::now().timestamp_millis());
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let mut ticker = tokio::time::interval(Duration::from_secs(3600));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                self.run_once().await;
            }
        })
    }

    /// 单轮：播报 C（逐账户拉交易所）+ 告警 1/2（本地内存过滤）。
    async fn run_once(&self) {
        self.report_all_accounts().await;
        self.alert_roi_below_threshold();
        self.alert_positions_without_rule();
    }

    // ---- 播报 C：逐账户拉取交易所真实持仓 ----

    /// 遍历活动账户，按档案选择取数来源并播报；单账户失败只 warn，不中断其余。
    async fn report_all_accounts(&self) {
        let tier = NotifyKind::PositionReport.tier();
        let Some(url) = self.hub.tier_url(tier, "仓位定时播报") else {
            return;
        };
        // 本轮本地仓位快照：多 CTP 账户共用，避免逐账户整表克隆，也保证同一轮口径一致。
        let active = self.positions.list_active();
        for brief in self.accounts.list_active_briefs() {
            let profile = self.hub.profile(&brief.exchange);
            match profile.report_source {
                ReportSource::ExchangeSnapshot => {
                    self.report_exchange_snapshot(tier, url, &brief).await
                }
                ReportSource::LocalPositions => {
                    self.report_local_positions(tier, url, &brief, profile.report_leverage, &active)
                }
            }
        }
    }

    /// 交易所快照播报：逐产品拉取只读持仓；Polymarket 仅发按到期日汇总，
    /// 其余交易所保持逐仓明细。
    async fn report_exchange_snapshot(&self, tier: FeishuTier, url: &str, brief: &AccountBrief) {
        // 各所 build_api 按产品路由：binance/HL 仅 futures、deribit 仅 option。
        // 播报要覆盖多产品账户，逐产品尝试（不支持的所/产品报错即跳过）。
        let products: &[&str] = match brief.exchange.as_str() {
            "deribit" => &["option"],
            // polymarket 份额是现货式持仓（outcome token）。
            "polymarket" => &["spot"],
            // binance/HL 当前仅永续；后续接入现货在此追加。
            _ => &["futures"],
        };
        for product in products {
            // 单账户/单产品失败只 warn，不中断其余。
            let Ok(api) = self
                .registry
                .connect(&brief.exchange, Some(product), &brief.name)
            else {
                tracing::warn!(account = %brief.name, exchange = %brief.exchange, product, "仓位播报：构建交易所主体失败，跳过该产品");
                continue;
            };
            match api.get_position_snapshot().await {
                Ok(snapshot) if !snapshot.positions.is_empty() => {
                    // Polymarket 只发标题 + 按到期日汇总，不逐 token 输出明细。
                    if brief.exchange == "polymarket" {
                        let rows = self.poly_expiry_rows(&snapshot).await;
                        let content = render_polymarket_expiry_report(&brief.name, &rows);
                        if content.is_empty() {
                            tracing::debug!(account = %brief.name, "仓位播报：Polymarket 无有效到期日汇总，跳过");
                            continue;
                        }
                        self.send(
                            tier,
                            url,
                            content,
                            &format!("{} - {}", brief.name, brief.exchange),
                        );
                        continue;
                    }
                    let items: Vec<PositionReportItem> = snapshot
                        .positions
                        .iter()
                        .filter_map(report_item_from_info)
                        .collect();
                    if items.is_empty() {
                        continue;
                    }
                    let content = render_position_report(&brief.name, &brief.exchange, &items);
                    self.send(
                        tier,
                        url,
                        content,
                        &format!("{} - {}", brief.name, brief.exchange),
                    );
                }
                Ok(_) => tracing::debug!(account = %brief.name, "仓位播报：无持仓，跳过"),
                Err(e) => {
                    tracing::warn!(account = %brief.name, exchange = %brief.exchange, error = %e, "仓位播报：拉取持仓失败，跳过该账户");
                }
            }
        }
    }

    /// 解析本轮 Polymarket 到期日并聚合；任何 Gamma 失败都在 resolver 内降级。
    async fn poly_expiry_rows(&self, snapshot: &PositionSnapshot) -> Vec<ExpiryRow> {
        let mut condition_by_token = HashMap::new();
        let mut conditions = BTreeSet::new();
        for meta in &snapshot.market_meta {
            let condition_id = super::poly_expiry::normalize_condition_id(&meta.condition_id);
            if condition_id.is_empty() {
                continue;
            }
            condition_by_token
                .entry(meta.token_id.clone())
                .or_insert_with(|| condition_id.clone());
            conditions.insert(condition_id);
        }

        let end_dates = self.poly_expiry.resolve_many(conditions).await;

        let positions = snapshot
            .positions
            .iter()
            .map(|position| {
                ExpiryPosition::new(
                    position.instrument.clone(),
                    condition_by_token.get(&position.instrument).cloned(),
                    position.unrealized_pnl,
                )
            })
            .collect::<Vec<_>>();
        aggregate_expiry_positions(&positions, &end_dates)
    }

    /// 本地仓位播报：CTP 持仓查询无实时 mark，走已由行情驱动重估的活跃仓位。
    fn report_local_positions(
        &self,
        tier: FeishuTier,
        url: &str,
        brief: &AccountBrief,
        leverage_line: ReportLeverageLine,
        active: &[trading_models::Position],
    ) {
        let Some(account_id) = self.accounts.account_id_by_name(&brief.name) else {
            tracing::warn!(account = %brief.name, "仓位播报：账户名查不到 id，跳过");
            return;
        };
        let items = local_report_items(account_id, &brief.exchange, leverage_line, active);
        if items.is_empty() {
            tracing::debug!(account = %brief.name, "仓位播报：无本地持仓，跳过");
            return;
        }
        let content = render_position_report(&brief.name, &brief.exchange, &items);
        self.send(
            tier,
            url,
            content,
            &format!("{} - {}", brief.name, brief.exchange),
        );
    }

    // ---- 告警 1：档案登记的交易所 ROI 低于阈值 ----

    /// 本地活跃仓位按档案阈值过滤，按 `(账户, 交易所)` 聚合渲染告警。
    fn alert_roi_below_threshold(&self) {
        let tier = NotifyKind::RoiAlert.tier();
        let Some(url) = self.hub.tier_url(tier, "告警仓位") else {
            return;
        };
        let active = self.positions.list_active();
        for ((account_id, exchange), positions) in roi_alert_groups(&active, &self.hub.profiles) {
            let account = self.account_name(account_id);
            let leverage_line = self.hub.profile(&exchange).report_leverage;
            let items: Vec<PositionReportItem> = positions
                .iter()
                .map(|p| report_item_from_local(p, leverage_line))
                .collect();
            let content = render_roi_alert(&account, &exchange, &items);
            self.send(
                tier,
                url,
                content,
                &format!("告警仓位({account} - {exchange})"),
            );
        }
    }

    // ---- 告警 2：deribit/ctp 未设置 active risk 规则的仓位 ----

    /// 按「账户 × 仓位」维度：活跃仓位若不存在任何 active 的 risk 类型规则，
    /// 则播报（同标的多仓位只报一次）；交易所范围仅限 deribit、ctp（且档案登记阈值）。
    fn alert_positions_without_rule(&self) {
        let tier = NotifyKind::NoRuleAlert.tier();
        let Some(url) = self.hub.tier_url(tier, "未设置盯盘规则仓位") else {
            return;
        };
        // active risk 规则覆盖索引：risk 规则按 position_id 绑定仓位（instrument 为空）。
        let coverage = RuleCoverage::from_risk_rules(&self.rules.list_active());

        // 过滤与「同标的去重」均只依据合约名，不改变筛选/聚合口径。
        let active = self.positions.list_active();
        for ((account_id, exchange), positions) in
            no_rule_alert_groups(&active, &coverage, &self.hub.profiles)
        {
            let account = self.account_name(account_id);
            let items: Vec<NoRuleItem> = positions
                .iter()
                .map(|p| NoRuleItem {
                    instrument: &p.instrument,
                    roi: p.roi,
                })
                .collect();
            let content = render_no_rule_positions(&account, &exchange, &items);
            self.send(
                tier,
                url,
                content,
                &format!("未设置盯盘规则仓位({account} - {exchange})"),
            );
        }
    }

    /// 账户 id → 名称（查不到降级为 id 字符串）。
    fn account_name(&self, account_id: u64) -> String {
        self.accounts
            .account_by_id(account_id)
            .map(|b| b.name)
            .unwrap_or_else(|| account_id.to_string())
    }

    /// fire-and-forget 分段发送；失败只 `warn!`（NotifyHub 内部消化）。
    fn send(&self, tier: FeishuTier, url: &str, content: String, label: &str) {
        let hub = self.hub.clone();
        let url = url.to_string();
        let label = label.to_string();
        tokio::spawn(async move {
            hub.post_markdown_chunked(tier, &url, &content, &label)
                .await;
        });
    }
}

// =====================================================================
// 归一化：交易所快照 / 本地仓位 → 播报条目
// =====================================================================

/// ROI 现算：`(mark-entry)/entry × 杠杆(0按1)`，空单反向；entry=0 安全返回 0。
fn calc_roi(entry: Decimal, mark: Decimal, leverage: u64, side: Side) -> Decimal {
    if entry.is_zero() || mark.is_zero() {
        return Decimal::ZERO;
    }
    let leverage = if leverage == 0 { 1 } else { leverage };
    let price_ratio = if side == Side::Sell {
        (entry - mark) / entry
    } else {
        (mark - entry) / entry
    };
    price_ratio * Decimal::from(leverage)
}

/// 带符号数量 + 持仓侧 → 仓位方向（数量恒正；单向模式负数量=空单）。
fn side_of(signed: Decimal, position_side: OrderPositionSide) -> Side {
    let is_short = matches!(position_side, OrderPositionSide::Short) || signed < Decimal::ZERO;
    if is_short {
        Side::Sell
    } else {
        Side::Buy
    }
}

/// 交易所快照 → 播报条目：数量恒正、ROI 现算（Go reporter 口径）。
fn report_item_from_info(p: &PositionInfo) -> Option<PositionReportItem<'_>> {
    let side = side_of(p.signed_quantity, p.position_side);
    let market_price = p.mark_price?;
    let leverage = p.leverage.unwrap_or(0);
    Some(PositionReportItem {
        instrument: &p.instrument,
        side,
        market_price,
        entry_price: p.entry_price,
        quantity: p.signed_quantity.abs(),
        // 交易所快照口径与改造前一致：仅 >0 显示「杠杆倍数」。
        leverage: (leverage > 0).then_some(LeverageDisplay::Multiple(leverage)),
        pnl: p.unrealized_pnl.unwrap_or(Decimal::ZERO),
        roi: calc_roi(p.entry_price, market_price, leverage, side),
    })
}

/// 本地活跃仓位 → 播报条目：ROI 直接取本地行情驱动重估值（与告警同源）。
fn report_item_from_local(
    p: &trading_models::Position,
    leverage_line: ReportLeverageLine,
) -> PositionReportItem<'_> {
    PositionReportItem {
        instrument: &p.instrument,
        side: p.side,
        market_price: p.current_price,
        entry_price: p.pos_price,
        quantity: p.quantity,
        leverage: leverage_display(p, leverage_line),
        pnl: p.pnl_value,
        roi: p.roi,
    }
}

/// 按档案选择杠杆行：交易所倍数 / 保证金比例（比率 = margin / 名义价值）。
///
/// 分母（`pos_price × quantity × multiplier`）≤0 或 margin ≤0 时返回 None，
/// 渲染层省略该行，绝不除零。
fn leverage_display(
    p: &trading_models::Position,
    line: ReportLeverageLine,
) -> Option<LeverageDisplay> {
    match line {
        ReportLeverageLine::ExchangeMultiple => {
            (p.leverage > 0).then_some(LeverageDisplay::Multiple(p.leverage))
        }
        ReportLeverageLine::MarginRatio => {
            if p.margin <= Decimal::ZERO {
                return None;
            }
            let notional = p
                .pos_price
                .checked_mul(p.quantity)
                .and_then(|v| v.checked_mul(p.multiplier))
                .unwrap_or(Decimal::ZERO);
            if notional <= Decimal::ZERO {
                return None;
            }
            p.margin
                .checked_div(notional)
                .map(LeverageDisplay::MarginRatio)
        }
    }
}

/// 本地活跃仓位 → 指定账户 + 交易所的播报条目（CTP 等无实时 mark 的所）。
fn local_report_items<'a>(
    account_id: u64,
    exchange: &str,
    leverage_line: ReportLeverageLine,
    active: &'a [trading_models::Position],
) -> Vec<PositionReportItem<'a>> {
    active
        .iter()
        .filter(|p| p.account_id == account_id && p.exchange == exchange)
        .map(|p| report_item_from_local(p, leverage_line))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::str::FromStr;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    // ---- 纯函数：side_of / calc_roi / 整点对齐 ----

    #[test]
    fn millis_until_next_hour_aligns_to_wall_clock_hour() {
        // 10:30:00.000 → 30 分钟。
        assert_eq!(
            millis_until_next_hour(3_600_000 * 10 + 1_800_000),
            1_800_000
        );
        // 10:59:59.999 → 1ms。
        assert_eq!(millis_until_next_hour(3_600_000 * 11 - 1), 1);
        // 恰在整点：返回整 1h（避免 sleep(0) 与首 tick 连发两轮）。
        assert_eq!(millis_until_next_hour(3_600_000 * 10), 3_600_000);
        // 跨天/毫秒带小数（timestamp_millis 含余数）。
        assert_eq!(
            millis_until_next_hour(3_600_000 * 25 + 1_234),
            3_600_000 - 1_234
        );
    }

    #[test]
    fn side_of_maps_signed_qty_and_position_side() {
        // 单向负数量 = 空单；hedge SHORT = 空单；正数量 = 多单。
        assert_eq!(side_of(dec("-1"), OrderPositionSide::Both), Side::Sell);
        assert_eq!(side_of(dec("1"), OrderPositionSide::Both), Side::Buy);
        assert_eq!(side_of(dec("1"), OrderPositionSide::Short), Side::Sell);
        assert_eq!(side_of(dec("1"), OrderPositionSide::Long), Side::Buy);
    }

    #[test]
    fn calc_roi_long_short_and_leverage_one_fallback() {
        // 多单：(mark-entry)/entry × 杠杆。
        assert_eq!(calc_roi(dec("100"), dec("110"), 10, Side::Buy), dec("1"));
        // 空单反向：(entry-mark)/entry。
        assert_eq!(calc_roi(dec("100"), dec("90"), 10, Side::Sell), dec("1"));
        // 期权杠杆 0 按 1 倍。
        assert_eq!(calc_roi(dec("0.1"), dec("0.11"), 0, Side::Buy), dec("0.1"));
        // entry=0 安全 0。
        assert_eq!(calc_roi(dec("0"), dec("1"), 1, Side::Buy), Decimal::ZERO);
    }

    // ---- Task 3：本地仓位播报（CTP）----

    /// 构造一个本地合约仓位（成本/现价/保证金/杠杆可调）。
    fn position(exchange: &str, instrument: &str, account_id: u64) -> trading_models::Position {
        let mut p = trading_models::Position::new(account_id, exchange, instrument, Side::Buy);
        p.instrument_type = trading_models::InstrumentType::Futures;
        p.pos_price = dec("4000");
        p.current_price = dec("4100");
        p.quantity = dec("1");
        p.multiplier = dec("10");
        p.margin = dec("4000");
        p.leverage = 10;
        p.pnl_value = dec("100");
        p.roi = dec("0.025");
        p
    }

    #[test]
    fn local_report_items_filters_by_account_and_exchange() {
        // 只取目标账户 + 目标交易所的活跃仓位。
        let active = vec![
            position("ctp", "rb2612", 1),
            position("ctp", "rb2612", 2),
            position("binance", "BTCUSDT", 1),
        ];
        let items = local_report_items(1, "ctp", ReportLeverageLine::MarginRatio, &active);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].instrument, "rb2612");
    }

    #[test]
    fn local_report_items_margin_ratio_uses_margin_over_notional() {
        // 保证金 4000 / 名义 4000×1×10=40000 = 10%。
        let active = vec![position("ctp", "rb2612", 1)];
        let items = local_report_items(1, "ctp", ReportLeverageLine::MarginRatio, &active);
        assert_eq!(
            items[0].leverage,
            Some(crate::notify::message::LeverageDisplay::MarginRatio(dec(
                "0.1"
            )))
        );
    }

    #[test]
    fn local_report_items_margin_ratio_omitted_when_denominator_or_margin_zero() {
        // 分母 ≤0 或 margin ≤0：省略该行（None），不产生除零/荒谬比例。
        let mut no_margin = position("ctp", "rb2612", 1);
        no_margin.margin = Decimal::ZERO;
        let active = [no_margin];
        let items = local_report_items(1, "ctp", ReportLeverageLine::MarginRatio, &active);
        assert_eq!(items[0].leverage, None);

        let mut no_price = position("ctp", "rb2612", 1);
        no_price.pos_price = Decimal::ZERO;
        let active = [no_price];
        let items = local_report_items(1, "ctp", ReportLeverageLine::MarginRatio, &active);
        assert_eq!(items[0].leverage, None);
    }

    #[test]
    fn local_report_items_exchange_multiple_preserves_leverage_line() {
        let mut p = position("ctp", "rb2612", 1);
        p.leverage = 7;
        let active = [p];
        let items = local_report_items(1, "ctp", ReportLeverageLine::ExchangeMultiple, &active);
        assert_eq!(
            items[0].leverage,
            Some(crate::notify::message::LeverageDisplay::Multiple(7))
        );

        // 杠杆 0（无杠杆）：省略行。
        let mut zero = position("ctp", "rb2612", 1);
        zero.leverage = 0;
        let active = [zero];
        let items = local_report_items(1, "ctp", ReportLeverageLine::ExchangeMultiple, &active);
        assert_eq!(items[0].leverage, None);
    }

    // ---- Task 4：档案驱动告警（ROI 阈值 / 未设规则）----

    fn profiles(deribit: &str, ctp: &str) -> super::super::profile::NotifyProfiles {
        super::super::profile::NotifyProfiles::from_config(dec(deribit), dec(ctp), None)
    }

    fn profiles_with_polymarket(
        deribit: &str,
        ctp: &str,
        polymarket: Option<&str>,
    ) -> super::super::profile::NotifyProfiles {
        super::super::profile::NotifyProfiles::from_config(
            dec(deribit),
            dec(ctp),
            polymarket.map(dec),
        )
    }

    fn pos_with_roi(exchange: &str, instrument: &str, roi: &str) -> trading_models::Position {
        let mut p = position(exchange, instrument, 1);
        p.roi = dec(roi);
        p
    }

    #[test]
    fn roi_alert_groups_uses_per_venue_threshold_and_groups_by_exchange() {
        // deribit/ctp 各 1 条越阈值；ctp 未越阈值与未登记交易所（binance）均不出现。
        let active = vec![
            pos_with_roi("deribit", "BTC-P", "-0.25"),
            pos_with_roi("ctp", "rb2612", "-0.25"),
            pos_with_roi("ctp", "rb2701", "-0.05"),
            pos_with_roi("binance", "BTCUSDT", "-0.90"),
        ];
        let groups = roi_alert_groups(&active, &profiles("-0.20", "-0.20"));

        assert_eq!(groups.len(), 2, "实际: {groups:?}");
        assert_eq!(groups[&(1u64, "deribit".to_string())].len(), 1);
        let ctp = &groups[&(1u64, "ctp".to_string())];
        assert_eq!(ctp.len(), 1);
        assert_eq!(ctp[0].instrument, "rb2612");
    }

    #[test]
    fn roi_alert_groups_thresholds_are_independent() {
        // CTP roi=-0.30：阈值 -0.20 时告警，阈值 -0.50 时不告警（deribit 阈值不影响）。
        let active = vec![pos_with_roi("ctp", "rb2612", "-0.30")];
        assert!(roi_alert_groups(&active, &profiles("-0.20", "-0.50")).is_empty());
        assert_eq!(
            roi_alert_groups(&active, &profiles("-0.20", "-0.20")).len(),
            1
        );

        // deribit 同理：roi=-0.15 在阈值 -0.10 时告警、-0.20 时不告警。
        let active = vec![pos_with_roi("deribit", "BTC-P", "-0.15")];
        assert_eq!(
            roi_alert_groups(&active, &profiles("-0.10", "-0.20")).len(),
            1
        );
        assert!(roi_alert_groups(&active, &profiles("-0.20", "-0.20")).is_empty());
    }

    #[test]
    fn roi_alert_groups_boundary_equal_threshold_alerts() {
        // 语义为 roi <= 阈值（严格大于才跳过）：恰好等于阈值也告警。
        let active = vec![pos_with_roi("ctp", "rb2612", "-0.20")];
        let groups = roi_alert_groups(&active, &profiles("-0.20", "-0.20"));
        assert_eq!(groups[&(1u64, "ctp".to_string())].len(), 1);
    }

    /// 构造一条最小规则：只填覆盖判断所需字段（类型/账户/仓位 id/标的）。
    fn watch_rule(
        rule_type: trading_models::WatchRuleType,
        account_id: u64,
        position_id: u64,
        instrument: &str,
    ) -> trading_models::WatchRule {
        trading_models::WatchRule {
            id: 0,
            position_id,
            rule_type,
            condition_kind: trading_models::WatchConditionKind::Roi,
            condition_instrument: None,
            operator: ">=".to_string(),
            value: dec("0.1"),
            action: "self".to_string(),
            status: trading_models::WatchRuleStatus::Active,
            exchange: String::new(),
            account_id,
            instrument: instrument.to_string(),
            instrument_type: trading_models::InstrumentType::Futures,
            side: Side::Buy,
            price: Decimal::ZERO,
            quantity: Decimal::ZERO,
            order_type: trading_models::OrderType::Market,
            quantity_pct: Decimal::ONE,
            leverage: 1,
            order_cash: Decimal::ZERO,
            deleted: false,
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn no_rule_alert_groups_filters_by_alert_profile_and_dedups_instrument() {
        // deribit 已被规则覆盖 → 跳过；binance 未登记、polymarket 有阈值档案但不在白名单
        // → 均跳过；ctp 同账户同标的两条仓位 → 只报一次。
        let coverage = RuleCoverage::from_risk_rules(&[watch_rule(
            trading_models::WatchRuleType::Risk,
            1,
            0,
            "BTC-P",
        )]);
        let active = vec![
            position("deribit", "BTC-P", 1),
            position("binance", "BTCUSDT", 1),
            position("polymarket", "1075", 1),
            position("ctp-leg", "rb2612", 1),
            position("ctp", "rb2612", 1),
            position("ctp", "rb2612", 1),
        ];
        let groups = no_rule_alert_groups(&active, &coverage, &profiles("-0.20", "-0.20"));

        assert_eq!(groups.len(), 1, "实际: {groups:?}");
        let ctp = &groups[&(1u64, "ctp".to_string())];
        assert_eq!(ctp.len(), 1);
        assert_eq!(ctp[0].instrument, "rb2612");
    }

    #[test]
    fn no_rule_alert_groups_only_deribit_and_ctp_participate() {
        // 告警 2 仅限 deribit、ctp：其余交易所即使未设规则也不播报。
        let coverage = RuleCoverage::from_risk_rules(&[]);
        let active = vec![
            position("deribit", "BTC-P", 1),
            position("ctp", "rb2612", 1),
            position("polymarket", "1075", 1),
            position("ctp-leg", "TA701", 1),
            position("binance", "BTCUSDT", 1),
            position("unknown-venue", "X", 1),
        ];
        let groups = no_rule_alert_groups(&active, &coverage, &profiles("-0.20", "-0.20"));

        assert_eq!(groups.len(), 2, "实际: {groups:?}");
        assert_eq!(groups[&(1u64, "deribit".to_string())].len(), 1);
        assert_eq!(groups[&(1u64, "ctp".to_string())].len(), 1);
    }

    #[test]
    fn no_rule_alert_groups_position_bound_risk_rule_covers_by_position_id() {
        // 生产形态：risk 规则 instrument 为空、按 position_id 绑定 → 覆盖同 id 仓位。
        let mut p = position("ctp", "TA701", 1);
        p.id = 601;
        let coverage = RuleCoverage::from_risk_rules(&[watch_rule(
            trading_models::WatchRuleType::Risk,
            1,
            601,
            "",
        )]);
        let active = [p];
        let groups = no_rule_alert_groups(&active, &coverage, &profiles("-0.20", "-0.20"));
        assert!(groups.is_empty(), "绑定 id 相同应沉默，实际: {groups:?}");
    }

    #[test]
    fn no_rule_alert_groups_bound_rule_does_not_cover_other_position() {
        // 规则绑定 id=601，持仓 id=602 → 仍播报。
        let mut p = position("ctp", "TA701", 1);
        p.id = 602;
        let coverage = RuleCoverage::from_risk_rules(&[watch_rule(
            trading_models::WatchRuleType::Risk,
            1,
            601,
            "",
        )]);
        let active = [p];
        let groups = no_rule_alert_groups(&active, &coverage, &profiles("-0.20", "-0.20"));
        assert_eq!(groups[&(1u64, "ctp".to_string())].len(), 1);
    }

    #[test]
    fn no_rule_alert_groups_open_rule_does_not_cover_position() {
        // new 开仓条件单（带 instrument）不是盯盘规则 → 仓照常播报。
        let coverage = RuleCoverage::from_risk_rules(&[watch_rule(
            trading_models::WatchRuleType::New,
            1,
            0,
            "TA703",
        )]);
        let active = [position("ctp", "TA701", 1)];
        let groups = no_rule_alert_groups(&active, &coverage, &profiles("-0.20", "-0.20"));
        assert_eq!(groups[&(1u64, "ctp".to_string())].len(), 1);
    }

    #[test]
    fn rule_coverage_empty_instrument_and_zero_position_covers_nothing() {
        // position_id=0 且 instrument 为空 → 不产生覆盖（防误吞全部仓位）。
        let coverage = RuleCoverage::from_risk_rules(&[watch_rule(
            trading_models::WatchRuleType::Risk,
            1,
            0,
            "",
        )]);
        let p = position("ctp", "TA701", 1);
        assert!(!coverage.covers(&p));
    }

    #[test]
    fn report_item_from_info_abs_quantity_and_computed_roi() {
        // Arrange：binance 单向空仓（负数量、无杠杆字段缺省）。
        let info = PositionInfo {
            instrument: "ETHUSDT".to_string(),
            instrument_type: trading_models::InstrumentType::Futures,
            position_side: OrderPositionSide::Both,
            signed_quantity: dec("-0.5"),
            entry_price: dec("3000"),
            mark_price: Some(dec("2970")),
            unrealized_pnl: Some(dec("15")),
            leverage: Some(5),
            multiplier: None,
            notional: None,
            margin: None,
            update_ms: None,
        };
        // Act & Assert：数量取绝对值、方向空单、ROI=(3000-2970)/3000×5=0.05。
        let item = report_item_from_info(&info).unwrap();
        assert_eq!(item.side, Side::Sell);
        assert_eq!(item.quantity, dec("0.5"));
        assert_eq!(item.roi, dec("0.05"));
    }

    // ---- W6：Polymarket 三类消息（开/平仓成交、ROI 告警、仓位播报）----
    // 断言落 --bins 单测层（实现plan §5 裁定 v1.1）：mock webhook sink 收
    // 渲染后的 markdown，验证「登记 NotifyProfiles/products 即出消息」，
    // 证明通知路径零 polymarket 机制特判。

    use std::sync::Mutex as StdMutex;

    /// 起本地 webhook mock sink：记录每个 POST 的原始 body，应答飞书成功形。
    async fn spawn_sink() -> (String, Arc<StdMutex<Vec<String>>>) {
        let got = Arc::new(StdMutex::new(Vec::<String>::new()));
        let app = axum::Router::new()
            .route(
                "/",
                axum::routing::post(
                    |axum::extract::State(g): axum::extract::State<Arc<StdMutex<Vec<String>>>>,
                     body: String| async move {
                        g.lock().unwrap().push(body);
                        r#"{"code":0,"msg":"ok"}"#
                    },
                ),
            )
            .with_state(Arc::clone(&got));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), got)
    }

    /// 等 sink 收到至少 n 条（fire-and-forget 投递有异步窗口）。
    async fn wait_frames(got: &Arc<StdMutex<Vec<String>>>, n: usize) {
        for _ in 0..200 {
            if got.lock().unwrap().len() >= n {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("sink 超时未收到 {n} 条，实际 {}", got.lock().unwrap().len());
    }

    /// 取飞书交互卡片正文（`card.elements[0].text.content`），按卡片 markdown 口径对照。
    fn markdown_content(body: &str) -> String {
        let v: serde_json::Value = serde_json::from_str(body).expect("飞书请求体应为 JSON");
        v["card"]["elements"][0]["text"]["content"]
            .as_str()
            .expect("卡片正文应为 div/lark_md 字符串")
            .to_string()
    }

    /// stub provider：polymarket 名下返回固定份额持仓（播报 C 的交易所侧仿真）。
    struct PmStubProvider;
    struct PmStubApi;

    #[async_trait::async_trait]
    impl trading_exchange::api::ExchangeApi for PmStubApi {
        fn exchange(&self) -> &str {
            "polymarket"
        }
        async fn place_order(
            &self,
            _: &trading_exchange::api::PlaceOrderRequest,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn cancel_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn query_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> trading_exchange::api::OrderLookup {
            trading_exchange::api::OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![PositionInfo {
                instrument: "1075".into(),
                instrument_type: trading_models::InstrumentType::Spot,
                position_side: OrderPositionSide::Both,
                signed_quantity: dec("100"),
                entry_price: dec("0.42"),
                mark_price: Some(dec("0.49")),
                unrealized_pnl: Some(dec("7")),
                leverage: Some(1),
                multiplier: None,
                notional: Some(dec("49")),
                margin: Some(dec("42")),
                update_ms: None,
            }])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(
            &self,
            _: &str,
        ) -> anyhow::Result<trading_exchange::api::ReferencePrice> {
            anyhow::bail!("stub")
        }
    }

    impl trading_exchange::provider::VenueProvider for PmStubProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange.trim() == "polymarket"
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn trading_exchange::api::ExchangeApi>> {
            Ok(Arc::new(PmStubApi))
        }
    }

    /// 非 Polymarket 交易所快照 stub：固定返回一条持仓，用于逐字节对照。
    struct SnapshotStubProvider {
        exchange: &'static str,
        position: PositionInfo,
    }

    struct SnapshotStubApi {
        exchange: &'static str,
        position: PositionInfo,
    }

    #[async_trait::async_trait]
    impl trading_exchange::api::ExchangeApi for SnapshotStubApi {
        fn exchange(&self) -> &str {
            self.exchange
        }
        async fn place_order(
            &self,
            _: &trading_exchange::api::PlaceOrderRequest,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn cancel_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn query_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> trading_exchange::api::OrderLookup {
            trading_exchange::api::OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![self.position.clone()])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(
            &self,
            _: &str,
        ) -> anyhow::Result<trading_exchange::api::ReferencePrice> {
            anyhow::bail!("stub")
        }
    }

    impl trading_exchange::provider::VenueProvider for SnapshotStubProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange.trim() == self.exchange
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn trading_exchange::api::ExchangeApi>> {
            Ok(Arc::new(SnapshotStubApi {
                exchange: self.exchange,
                position: self.position.clone(),
            }))
        }
    }

    /// 测试装配：polymarket 账户 + 注入 sink URL 的 NotifyHub + stub 注册表。
    async fn pm_reporter(
        polymarket_roi: Option<&str>,
    ) -> (
        PositionReporter,
        Arc<StdMutex<Vec<String>>>,
        trading_store::positions::PositionRepo,
        TestAppKeep,
    ) {
        let app =
            crate::api::test_support::app_with_accounts("0,pm1,polymarket,0xaaa,0,0,0\n").await;
        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), url.clone(), url.clone());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            app.state.store.position_repo().unwrap(),
            app.state.store.rule_repo().unwrap(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles_with_polymarket("-0.20", "-0.20", polymarket_roi)),
        );
        let registry = Arc::new(
            trading_exchange::registry::ExchangeRegistry::from_providers(vec![Arc::new(
                PmStubProvider,
            )]),
        );
        let positions = app.state.store.position_repo().unwrap();
        let reporter = PositionReporter::new(
            hub,
            registry,
            app.state.accounts.inner().clone(),
            positions.clone(),
            app.state.store.rule_repo().unwrap(),
        );
        (reporter, got, positions, TestAppKeep(app))
    }

    /// 包装 TestApp 防临时目录提前清理。
    struct TestAppKeep(crate::api::test_support::TestApp);

    /// 播报 C：经 stub get_positions 拉份额 → Position 通道出 markdown。
    /// W13：Polymarket 定时播报只保留标题 + 按到期日汇总，不再逐 token 明细。
    #[tokio::test]
    async fn pm_broadcast_report_delivers_markdown() {
        let (reporter, got, _repo, _keep) = pm_reporter(None).await;
        reporter.run_once().await;
        wait_frames(&got, 1).await;
        let first = got.lock().unwrap()[0].clone();
        // 飞书交互卡片包体 + 标题带账户与所名 + 只有按到期日汇总。
        assert!(
            first.contains("\"msg_type\":\"interactive\""),
            "报文原文：{first}"
        );
        assert_eq!(
            markdown_content(&first),
            "**仓位播报 (pm1 - polymarket)**\n\n\
             **按到期日汇总（北京时间，PnL 单位 USDC）**\n\
             到期日未知: 市场数未知 / 1 个 token，合计 PnL: <font color='green'>7.000000</font>（1 个 token 缺 condition，未计入市场数）"
        );
        for forbidden in [
            "1075",
            "方向",
            "市场价",
            "成本价",
            "代币数量",
            "盈亏金额",
            "盈亏百分比",
        ] {
            assert!(
                !first.contains(forbidden),
                "不得出现逐仓明细字段 {forbidden}：{first}"
            );
        }
    }

    /// 非 Polymarket（binance 交易所快照）播报逐字节不变：仍是逐仓明细，不追加汇总。
    #[tokio::test]
    async fn non_pm_exchange_snapshot_broadcast_is_byte_for_byte_unchanged() {
        let app = crate::api::test_support::app_with_accounts("0,bn1,binance,0xbbb,0,0,0\n").await;
        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), url.clone(), url.clone());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            app.state.store.position_repo().unwrap(),
            app.state.store.rule_repo().unwrap(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles("-0.20", "-0.20")),
        );
        let registry = Arc::new(
            trading_exchange::registry::ExchangeRegistry::from_providers(vec![Arc::new(
                SnapshotStubProvider {
                    exchange: "binance",
                    position: PositionInfo {
                        instrument: "BTCUSDT".into(),
                        instrument_type: trading_models::InstrumentType::Futures,
                        position_side: OrderPositionSide::Both,
                        signed_quantity: dec("2"),
                        entry_price: dec("100"),
                        mark_price: Some(dec("101")),
                        unrealized_pnl: Some(dec("2")),
                        leverage: Some(1),
                        multiplier: None,
                        notional: None,
                        margin: None,
                        update_ms: None,
                    },
                },
            )]),
        );
        let reporter = PositionReporter::new(
            hub,
            registry,
            app.state.accounts.inner().clone(),
            app.state.store.position_repo().unwrap(),
            app.state.store.rule_repo().unwrap(),
        );

        reporter.report_all_accounts().await;
        wait_frames(&got, 1).await;

        let first = got.lock().unwrap()[0].clone();
        assert_eq!(
            markdown_content(&first),
            "**仓位播报 (bn1 - binance)**\n\n\
             **BTCUSDT**\n\
             方向: <font color='green'>多单</font>\n\
             市场价: 101.000000\n\
             成本价: 100.000000\n\
             代币数量: 2.0000\n\
             杠杆倍数: 1\n\
             盈亏金额: <font color='green'>2.000000</font>\n\
             盈亏百分比: <font color='green'>+1.00%</font>"
        );
        assert!(!first.contains("按到期日汇总"), "报文原文：{first}");
        drop(app);
    }

    /// 非 Polymarket（CTP 本地仓位）播报逐字节不变：保证金比例行 + 逐仓明细。
    #[tokio::test]
    async fn non_pm_local_positions_broadcast_is_byte_for_byte_unchanged() {
        let app = crate::api::test_support::app_with_accounts("0,ctp1,ctp,0xccc,0,0,0\n").await;
        let account_id = app
            .state
            .accounts
            .inner()
            .account_id_by_name("ctp1")
            .expect("账户名应能查到 id");
        let positions = app.state.store.position_repo().unwrap();
        let mut p = trading_models::Position::new(account_id, "ctp", "rb2612", Side::Buy);
        p.quantity = dec("1");
        p.pos_price = dec("4000");
        p.current_price = dec("4100");
        p.multiplier = dec("10");
        p.margin = dec("4000");
        p.leverage = 10;
        positions
            .apply_diffs(trading_models::diff_positions(vec![p], vec![], 1))
            .unwrap();

        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), url.clone(), url.clone());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            positions.clone(),
            app.state.store.rule_repo().unwrap(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles("-0.20", "-0.20")),
        );
        let registry =
            Arc::new(trading_exchange::registry::ExchangeRegistry::from_providers(vec![]));
        let reporter = PositionReporter::new(
            hub,
            registry,
            app.state.accounts.inner().clone(),
            positions,
            app.state.store.rule_repo().unwrap(),
        );

        reporter.report_all_accounts().await;
        wait_frames(&got, 1).await;

        let first = got.lock().unwrap()[0].clone();
        assert_eq!(
            markdown_content(&first),
            "**仓位播报 (ctp1 - ctp)**\n\n\
             **rb2612**\n\
             方向: <font color='green'>多单</font>\n\
             市场价: 4100.000000\n\
             成本价: 4000.000000\n\
             代币数量: 1.0000\n\
             保证金比例: 10.00%\n\
             盈亏金额: <font color='green'>1000.000000</font>\n\
             盈亏百分比: <font color='green'>+25.00%</font>"
        );
        assert!(!first.contains("按到期日汇总"), "报文原文：{first}");
        drop(app);
    }

    /// 缺档可见降级：position/risk 档未配置时 run_once 不外发，但记录首轮 WARN。
    #[tokio::test]
    async fn run_once_missing_tiers_record_warn_instead_of_silent_return() {
        let (mut reporter, got, _repo, _keep) = pm_reporter(None).await;
        reporter.hub.channels = super::super::FeishuUrls::new(
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        );
        reporter.run_once().await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(got.lock().unwrap().is_empty());
        let now = chrono::Utc::now().timestamp_millis();
        // 首轮已把缺档档位记入 WARN 限频表，再查应命中 Throttled。
        assert_eq!(
            reporter
                .hub
                .channels
                .lookup_or_record_missing(NotifyKind::PositionReport.tier(), now),
            Err(super::super::channel::MissingTierAction::Throttled)
        );
        assert_eq!(
            reporter
                .hub
                .channels
                .lookup_or_record_missing(NotifyKind::RoiAlert.tier(), now),
            Err(super::super::channel::MissingTierAction::Throttled)
        );
    }

    /// 告警 1：显式配置 polymarket 阈值 -20% 且本地仓位 roi 越阈值 → 告警 markdown。
    #[tokio::test]
    async fn pm_roi_alert_uses_registered_exchange_label() {
        let (reporter, got, repo, _keep) = pm_reporter(Some("-0.20")).await;
        // 直接落一条已重估的活跃仓位（roi 字段即告警判定输入，与引擎同源）。
        let mut p = trading_models::Position::new(1, "polymarket", "1075", Side::Buy);
        p.quantity = dec("100");
        p.pos_price = dec("0.42");
        p.current_price = dec("0.30");
        p.roi = dec("-0.285714");
        p.leverage = 1;
        repo.apply_diffs(trading_models::diff_positions(vec![p], vec![], 1))
            .unwrap();

        reporter.run_once().await;
        // 播报 C + 告警 1 共两帧；polymarket 不再出「未设置盯盘规则仓位」告警。
        wait_frames(&got, 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let bodies = got.lock().unwrap();
        assert_eq!(bodies.len(), 2, "实际：{bodies:?}");
        let hit = bodies
            .iter()
            .any(|b| b.contains("告警仓位") && b.contains("polymarket"));
        assert!(hit, "应见 polymarket 口径 ROI 告警，实际：{bodies:?}");
        assert!(
            !bodies.iter().any(|b| b.contains("未设置盯盘规则仓位")),
            "polymarket 不应触发未设规则告警，实际：{bodies:?}"
        );
    }

    /// 告警 1 独立开关：未配置 polymarket 阈值时，深度亏损也只播报、不发 ROI 告警。
    #[tokio::test]
    async fn pm_roi_alert_is_silent_when_polymarket_threshold_unset() {
        let (reporter, got, repo, _keep) = pm_reporter(None).await;
        let mut p = trading_models::Position::new(1, "polymarket", "1075", Side::Buy);
        p.quantity = dec("100");
        p.pos_price = dec("0.42");
        p.current_price = dec("0.30");
        p.roi = dec("-0.285714");
        p.leverage = 1;
        repo.apply_diffs(trading_models::diff_positions(vec![p], vec![], 1))
            .unwrap();

        reporter.run_once().await;
        // 仅播报 C 一帧；未配置阈值不得出现告警 1。
        wait_frames(&got, 1).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let bodies = got.lock().unwrap();
        assert_eq!(bodies.len(), 1, "实际：{bodies:?}");
        assert!(
            !bodies.iter().any(|b| b.contains("告警仓位")),
            "未配置 polymarket 阈值不应触发 ROI 告警，实际：{bodies:?}"
        );
    }

    /// 开/平仓成交：spot 形状订单走既有渲染（现货文案 + 合约代币行），
    /// 成交通知不新增 polymarket 分支即出正确消息。
    #[tokio::test]
    async fn pm_fill_notifications_render_spot_wording() {
        let (_reporter, _got, _repo, keep) = pm_reporter(None).await;
        let app = &keep.0;
        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), String::new(), String::new());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            app.state.store.position_repo().unwrap(),
            app.state.store.rule_repo().unwrap(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles("-0.20", "-0.20")),
        );
        // 开仓成交单（spot + token id）。
        let mut open = trading_models::Order::new(1, "0xc1", "polymarket", "1075", Side::Buy);
        open.status = trading_models::OrderStatus::Filled;
        open.instrument_type = trading_models::InstrumentType::Spot;
        open.filled_price = dec("0.42");
        open.filled_quantity = dec("100");
        open.strategy_name = Some("s1".into());
        hub.deliver(&open).await;
        // 风控平仓成交单（reduce_only → Close 通道 + 盈亏行）。
        let mut close = open.clone();
        close.client_order_id = "0xc2".into();
        close.side = Side::Sell;
        close.reduce_only = true;
        hub.deliver(&close).await;

        wait_frames(&got, 2).await;
        let bodies = got.lock().unwrap();
        let open_msg = bodies
            .iter()
            .find(|b| b.contains("SpotOrder"))
            .expect("开仓成交应走既有 SpotOrder 文案");
        assert!(open_msg.contains("1075") && open_msg.contains("现货"));
        let close_msg = bodies
            .iter()
            .find(|b| b.contains("新风控下单"))
            .expect("平仓成交应走既有风控平仓文案");
        assert!(close_msg.contains("平仓价格"));
    }

    // ---- W13 mock 场景回归（item 99：脱敏合成数据，仅本机 mock sink/Gamma）----

    fn w13_markdown_content(body: &str) -> String {
        let v: serde_json::Value = serde_json::from_str(body).expect("飞书请求体应为 JSON");
        v["card"]["elements"][0]["text"]["content"]
            .as_str()
            .expect("卡片正文应为 div/lark_md 字符串")
            .to_string()
    }

    /// 本机 mock Gamma：按 condition_ids 返回配置的 endDate（closed=true 时为空）。
    async fn w13_spawn_gamma_map(
        dates: std::collections::HashMap<String, String>,
    ) -> (String, Arc<StdMutex<Vec<String>>>) {
        type State = (
            std::collections::HashMap<String, String>,
            Arc<StdMutex<Vec<String>>>,
        );
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let state: State = (dates, Arc::clone(&calls));
        let app = axum::Router::new()
            .route(
                "/markets",
                axum::routing::get(
                    |axum::extract::State(st): axum::extract::State<State>,
                     axum::extract::RawQuery(query): axum::extract::RawQuery| async move {
                        let raw = query.unwrap_or_default();
                        let ids: Vec<String> = raw
                            .split('&')
                            .filter_map(|pair| pair.strip_prefix("condition_ids="))
                            .map(str::to_string)
                            .collect();
                        st.1.lock().unwrap().extend(ids.iter().cloned());
                        let closed = raw.split('&').any(|pair| pair == "closed=true");
                        let markets: Vec<serde_json::Value> = if closed {
                            Vec::new()
                        } else {
                            ids.iter()
                                .filter_map(|id| {
                                    st.0.get(id).map(|end| {
                                        serde_json::json!({
                                            "conditionId": id,
                                            "endDate": end,
                                        })
                                    })
                                })
                                .collect()
                        };
                        axum::Json(serde_json::json!(markets))
                    },
                ),
            )
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), calls)
    }

    struct W13PmSnapProvider {
        snapshot: PositionSnapshot,
    }

    struct W13PmSnapApi {
        snapshot: PositionSnapshot,
    }

    #[async_trait::async_trait]
    impl trading_exchange::api::ExchangeApi for W13PmSnapApi {
        fn exchange(&self) -> &str {
            "polymarket"
        }
        async fn place_order(
            &self,
            _: &trading_exchange::api::PlaceOrderRequest,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn cancel_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> anyhow::Result<trading_exchange::api::OrderAck> {
            anyhow::bail!("stub")
        }
        async fn query_order(
            &self,
            _: &str,
            _: &trading_exchange::api::OrderRef,
        ) -> trading_exchange::api::OrderLookup {
            trading_exchange::api::OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(self.snapshot.positions.clone())
        }
        async fn get_position_snapshot(&self) -> anyhow::Result<PositionSnapshot> {
            Ok(self.snapshot.clone())
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(
            &self,
            _: &str,
        ) -> anyhow::Result<trading_exchange::api::ReferencePrice> {
            anyhow::bail!("stub")
        }
    }

    impl trading_exchange::provider::VenueProvider for W13PmSnapProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange.trim() == "polymarket"
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn trading_exchange::api::ExchangeApi>> {
            Ok(Arc::new(W13PmSnapApi {
                snapshot: self.snapshot.clone(),
            }))
        }
    }

    /// mock 回归：Polymarket 多到期日（0110/0115 + 跨北京零点 0116）、同市场
    /// YES/NO 多 token 合并、部分缺 mark_price、缺 condition 未知行，经真实
    /// `report_all_accounts` + mock Gamma + 本机 webhook sink 只发标题 + 汇总。
    #[tokio::test]
    async fn w13_pm_multi_expiry_broadcast_matches_mock_matrix() {
        let app =
            crate::api::test_support::app_with_accounts("0,pm1,polymarket,0xaaa,0,0,0\n").await;
        let (url, got) = spawn_sink().await;
        let gamma_dates = std::collections::HashMap::from([
            (
                "0xcond0110a".to_string(),
                "2027-01-10T15:59:59Z".to_string(),
            ),
            (
                "0xcond0110b".to_string(),
                "2027-01-10T02:30:00Z".to_string(),
            ),
            (
                "0xcond0115a".to_string(),
                "2027-01-15T15:59:59Z".to_string(),
            ),
            (
                "0xcond0115x".to_string(),
                "2027-01-15T16:00:00Z".to_string(),
            ),
        ]);
        let (gamma_base, gamma_calls) = w13_spawn_gamma_map(gamma_dates).await;

        let pm_item =
            |token: &str, qty: &str, entry: &str, mark: Option<&str>, pnl: &str| PositionInfo {
                instrument: token.to_string(),
                instrument_type: trading_models::InstrumentType::Spot,
                position_side: OrderPositionSide::Both,
                signed_quantity: dec(qty),
                entry_price: dec(entry),
                mark_price: mark.map(dec),
                unrealized_pnl: Some(dec(pnl)),
                leverage: Some(1),
                multiplier: None,
                notional: None,
                margin: None,
                update_ms: None,
            };
        let pm_meta = |token: &str, condition: &str| trading_exchange::api::PositionMarketMeta {
            token_id: token.to_string(),
            condition_id: condition.to_string(),
        };
        let snapshot = PositionSnapshot {
            positions: vec![
                pm_item(
                    "pm-yes-0110a",
                    "134284.99",
                    "0.3033",
                    Some("0.3200"),
                    "2245.50",
                ),
                pm_item(
                    "pm-no-0110a",
                    "40728.94",
                    "0.6800",
                    Some("0.6700"),
                    "-407.29",
                ),
                pm_item("pm-0110b", "15000", "0.4200", None, "0"),
                pm_item("pm-0115a", "9328.949", "0.1500", Some("0.1900"), "373.16"),
                pm_item("pm-0115x", "5000", "0.5500", Some("0.5000"), "-250.00"),
                pm_item("pm-nocond", "3000", "0.5000", Some("0.4800"), "3.5"),
            ],
            market_meta: vec![
                pm_meta("pm-yes-0110a", "0xcond0110a"),
                pm_meta("pm-no-0110a", "0xcond0110a"),
                pm_meta("pm-0110b", "0xcond0110b"),
                pm_meta("pm-0115a", "0xcond0115a"),
                pm_meta("pm-0115x", "0xcond0115x"),
            ],
        };

        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), url.clone(), url.clone());
        let positions = app.state.store.position_repo().unwrap();
        let rules = app.state.store.rule_repo().unwrap();
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            positions.clone(),
            rules.clone(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles("-0.20", "-0.20")),
        );
        let registry = Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
            W13PmSnapProvider { snapshot },
        )]));
        let mut reporter = PositionReporter::new(
            hub,
            registry,
            app.state.accounts.inner().clone(),
            positions,
            rules,
        );
        reporter.poly_expiry = Arc::new(
            GammaExpiryResolver::for_test(gamma_base, std::time::Duration::from_secs(60))
                .with_total_budget(std::time::Duration::from_secs(2)),
        );

        reporter.report_all_accounts().await;
        wait_frames(&got, 1).await;

        let first = got.lock().unwrap()[0].clone();
        let text = w13_markdown_content(&first);
        assert_eq!(
            text,
            "**仓位播报 (pm1 - polymarket)**\n\n\
             **按到期日汇总（北京时间，PnL 单位 USDC）**\n\
             0110: 2 个市场 / 3 个 token，合计 PnL: <font color='green'>1838.210000</font>\n\
             0115: 1 个市场 / 1 个 token，合计 PnL: <font color='green'>373.160000</font>\n\
             0116: 1 个市场 / 1 个 token，合计 PnL: <font color='red'>-250.000000</font>\n\
             到期日未知: 市场数未知 / 1 个 token，合计 PnL: <font color='green'>3.500000</font>（1 个 token 缺 condition，未计入市场数）"
        );
        for forbidden in [
            "pm-yes-0110a",
            "pm-no-0110a",
            "pm-0110b",
            "pm-0115a",
            "pm-0115x",
            "pm-nocond",
            "方向",
            "市场价",
            "成本价",
            "代币数量",
            "盈亏金额",
            "盈亏百分比",
        ] {
            assert!(!text.contains(forbidden), "不得出现 {forbidden}：{text}");
        }
        let mut calls = gamma_calls.lock().unwrap().clone();
        calls.sort();
        assert_eq!(
            calls,
            vec![
                "0xcond0110a".to_string(),
                "0xcond0110b".to_string(),
                "0xcond0115a".to_string(),
                "0xcond0115x".to_string(),
            ]
        );
        drop(app);
    }

    /// mock 回归：非 Polymarket 与告警路径不受 W13 影响；未登记/ctp-leg 不告警。
    #[tokio::test]
    async fn w13_run_once_keeps_non_pm_alerts_and_skips_unregistered_venues() {
        let app = crate::api::test_support::app_with_accounts(
            "0,der1,deribit,0xaaa,0,0,0\n\
             0,ctp1,ctp,0xbbb,0,0,0\n\
             0,bn1,binance,0xccc,0,0,0\n\
             0,leg1,ctp-leg,0xddd,0,0,0\n",
        )
        .await;
        let positions = app.state.store.position_repo().unwrap();
        let rules = app.state.store.rule_repo().unwrap();
        let accounts = app.state.accounts.inner().clone();
        let der_id = accounts.account_id_by_name("der1").unwrap();
        let ctp_id = accounts.account_id_by_name("ctp1").unwrap();
        let bn_id = accounts.account_id_by_name("bn1").unwrap();

        // deribit：roi=-0.25（保证金 0 时重估保留输入 roi）→ 告警 1 + 告警 2。
        let mut der =
            trading_models::Position::new(der_id, "deribit", "BTC-27MAR26-100000-C", Side::Buy);
        der.instrument_type = trading_models::InstrumentType::Futures;
        der.quantity = dec("12");
        der.pos_price = dec("0.0525");
        der.current_price = dec("0.0712");
        der.multiplier = dec("1");
        der.leverage = 0;
        der.roi = dec("-0.25");
        // ctp：roi = -6000/10700 ≈ -0.56 → 本地播报 + 告警 1 + 告警 2。
        let mut ctp = trading_models::Position::new(ctp_id, "ctp", "rb2612", Side::Buy);
        ctp.instrument_type = trading_models::InstrumentType::Futures;
        ctp.quantity = dec("10");
        ctp.pos_price = dec("3560");
        ctp.current_price = dec("3500");
        ctp.multiplier = dec("10");
        ctp.margin = dec("10700");
        ctp.leverage = 10;
        // binance：roi=-0.90，但档案未登记阈值 → 不告警、不播报。
        let mut bn = trading_models::Position::new(bn_id, "binance", "BTCUSDT", Side::Buy);
        bn.instrument_type = trading_models::InstrumentType::Futures;
        bn.quantity = dec("1");
        bn.pos_price = dec("100");
        bn.current_price = dec("10");
        bn.multiplier = dec("1");
        bn.margin = dec("100");
        bn.leverage = 1;
        // ctp-leg 物理腿仓位：阈值 None → 不告警、不混入 ctp 本地播报。
        let mut leg = trading_models::Position::new(ctp_id, "ctp-leg", "leg-inst", Side::Buy);
        leg.instrument_type = trading_models::InstrumentType::Futures;
        leg.quantity = dec("1");
        leg.pos_price = dec("100");
        leg.current_price = dec("10");
        leg.multiplier = dec("1");
        leg.margin = dec("100");
        leg.leverage = 1;
        positions
            .apply_diffs(trading_models::diff_positions(
                vec![der, ctp, bn, leg],
                vec![],
                1,
            ))
            .unwrap();

        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(String::new(), url.clone(), url.clone(), url.clone());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            positions.clone(),
            rules.clone(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(profiles("-0.20", "-0.20")),
        );
        let registry = Arc::new(ExchangeRegistry::from_providers(vec![]));
        let reporter = PositionReporter::new(
            hub,
            registry,
            app.state.accounts.inner().clone(),
            positions,
            rules,
        );

        reporter.run_once().await;
        wait_frames(&got, 5).await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let bodies = got.lock().unwrap().clone();
        assert_eq!(bodies.len(), 5, "实际投递：{bodies:?}");
        let texts: Vec<String> = bodies.iter().map(|b| w13_markdown_content(b)).collect();
        let find = |prefix: &str| -> String {
            texts
                .iter()
                .find(|t| t.starts_with(prefix))
                .unwrap_or_else(|| panic!("缺少消息 {prefix}：{texts:?}"))
                .clone()
        };
        let broadcast = find("**仓位播报 (ctp1 - ctp)**");
        assert!(broadcast.contains("rb2612"), "{broadcast}");
        assert!(broadcast.contains("保证金比例: 3.01%"), "{broadcast}");
        let alert1_der = find("**告警仓位(der1 - deribit)**");
        assert!(
            alert1_der.contains("盈亏百分比: <font color='red'>-25.00%</font>"),
            "{alert1_der}"
        );
        let alert1_ctp = find("**告警仓位(ctp1 - ctp)**");
        assert!(alert1_ctp.contains("rb2612"), "{alert1_ctp}");
        let alert2_der = find("**未设置盯盘规则仓位(der1 - deribit)**");
        assert!(alert2_der.contains("BTC-27MAR26-100000-C"), "{alert2_der}");
        let alert2_ctp = find("**未设置盯盘规则仓位(ctp1 - ctp)**");
        assert!(alert2_ctp.contains("rb2612"), "{alert2_ctp}");
        for text in &texts {
            assert!(!text.contains("binance"), "binance 不应告警/播报：{text}");
            assert!(!text.contains("ctp-leg"), "ctp-leg 不应告警/播报：{text}");
            assert!(!text.contains("leg-inst"), "ctp-leg 仓位不应混入：{text}");
            assert!(!text.contains("BTCUSDT"), "binance 仓位不应混入：{text}");
        }
        drop(app);
    }
}
