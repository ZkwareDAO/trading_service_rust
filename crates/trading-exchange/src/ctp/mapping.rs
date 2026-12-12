//! 统一订单/持仓 → CTP 领域请求/快照的纯映射（无网络、无时钟）。
//!
//! 上游统一领域模型（`Side + reduce_only`）在此折算为 CTP 的
//! `Direction + Offset`；CTP 的多/空分仓、今/昨仓差异不向上游泄漏。

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::api::{BalanceInfo, OrderPositionSide, PositionInfo};
use crate::ctp::core::event::{
    OrderSnapshot, PositionSnapshot, TradeSnapshot, TradingAccountSnapshot,
};
use crate::ctp::core::types::{Direction, Offset};
use trading_models::{InstrumentType, OrderStatus};

/// 保证金补齐差额日志的相对容差：避免浮点尾差（如 5527.2 vs 5527.200000001）刷日志。
const MARGIN_SHORTFALL_REL_TOL: f64 = 1e-6;

/// 柜台资金账户快照 → 统一余额快照。
///
/// CTP 以人民币结算，币种缺失时兜底 CNY；金额为柜台 f64。权益/可用为
/// **必填语义**，NaN/Inf/超出 Decimal 范围时显式报错，绝不落成 0 余额；
/// 占用保证金/持仓盈亏为可选，转换失败按"未知"（None）处理。
pub fn balance_info_from_snapshot(
    snapshot: &TradingAccountSnapshot,
) -> anyhow::Result<BalanceInfo> {
    let currency = match snapshot.currency_id.trim() {
        "" => "CNY".to_string(),
        c => c.to_string(),
    };
    let equity = Decimal::try_from(snapshot.balance)
        .map_err(|e| anyhow::anyhow!("CTP 资金账户 balance 无法转 Decimal: {e}"))?;
    let available = Decimal::try_from(snapshot.available)
        .map_err(|e| anyhow::anyhow!("CTP 资金账户 available 无法转 Decimal: {e}"))?;
    Ok(BalanceInfo {
        currency,
        equity,
        available,
        margin_used: Decimal::try_from(snapshot.curr_margin).ok(),
        unrealized_pnl: Decimal::try_from(snapshot.position_profit).ok(),
        // CTP 资金账户不带毫秒时间戳：None 表示"柜台查询当刻"，不做伪时间。
        update_ms: None,
    })
}

/// 统一 `Side`（买/卖）→ CTP `Direction`。
/// reduce_only 只影响开平标志，不改变方向语义。
pub fn direction_from_side(side: trading_models::Side) -> Direction {
    match side {
        trading_models::Side::Buy => Direction::Buy,
        trading_models::Side::Sell => Direction::Sell,
    }
}

/// 手数：统一领域数量（Decimal）→ CTP 整数手数。
///
/// CTP 手数为整数（1 手 = 1 张）；非正数或非整数返回 None，由调用方拒单。
pub fn volume_to_i32(quantity: Decimal) -> Option<i32> {
    if quantity <= Decimal::ZERO || quantity.fract() != Decimal::ZERO {
        return None;
    }
    // 此处值已是正整数（fract==0），但 Decimal 内部仍可能带 scale
    // （如百分比平仓算出的 2.0 = 20×10^-1）。必须按 scale 还原成整数，
    // 不能取 mantissa()——那会把 2.0 放大成 20 手。TryFrom<Decimal> for i32
    // 按 scale 还原；超 i32 范围返回 None 拒单。
    i32::try_from(quantity).ok()
}

/// 价格：Decimal → f64（CTP 字段口径）；非有限或非正返回 None。
pub fn price_to_f64(price: Decimal) -> Option<f64> {
    let v = price.to_f64()?;
    if v.is_finite() && v > 0.0 {
        Some(v)
    } else {
        None
    }
}

/// CTP 委托快照 → 统一订单状态。
///
/// * `AllTraded` → Filled；`Cancelled` → Canceled；
/// * `NoTradeQueueing`/`NoTradeNotQueueing`/`NotTouched`/`Touched` → New；
/// * `PartTraded*` → Partial；
/// * `Unknown`/未知 → Unknown。
pub fn status_from_snapshot(s: crate::ctp::core::types::OrderStatus) -> OrderStatus {
    use crate::ctp::core::types::OrderStatus as C;
    match s {
        C::AllTraded => OrderStatus::Filled,
        C::Cancelled => OrderStatus::Canceled,
        C::PartTradedQueueing | C::PartTradedNotQueueing => OrderStatus::Partial,
        C::NoTradeQueueing | C::NoTradeNotQueueing | C::NotTouched | C::Touched => OrderStatus::New,
        C::Unknown => OrderStatus::Unknown,
    }
}

/// 委托快照 → 统一订单状态行（供订单流推进内存状态机）。
///
/// `client_order_id` 即 CTP `OrderRef`（本会话内唯一、下单时自产）；
/// `exchange_order_id` 取 `OrderSysID`（受理后才有，可能为空）。
pub fn order_state_from_snapshot(s: &OrderSnapshot) -> crate::api::OrderState {
    crate::api::OrderState {
        client_order_id: Some(s.order_ref.clone()),
        exchange_order_id: if s.order_sys_id.trim().is_empty() {
            None
        } else {
            Some(s.order_sys_id.clone())
        },
        instrument: s.instrument.clone(),
        status: status_from_snapshot(s.status),
        filled_quantity: Decimal::from(s.volume_traded.max(0)),
        average_price: None,
        position_side: OrderPositionSide::Both,
        // 开平标志已知才透传（缺失 → None，通知层据此不播，避免误标开/平）。
        venue_extra: s.offset.map(|offset| crate::api::VenueOrderExtra {
            direction: match s.direction {
                Direction::Buy => trading_models::Side::Buy,
                Direction::Sell => trading_models::Side::Sell,
            },
            reduce_only: offset != Offset::Open,
            amount: Decimal::from(s.volume_total.max(0)),
            limit_price: Decimal::from_f64_retain(s.limit_price).unwrap_or_default(),
        }),
    }
}

/// 成交快照 → 统一订单状态行。
///
/// CTP 成交回报是**逐笔增量**，`cumulative_filled` 由消费方负责累计；
/// 状态恒为 Partial（终态由委托回报收敛），均价缺省 None 不覆盖内存有效值。
pub fn order_state_from_trade(
    t: &TradeSnapshot,
    cumulative_filled: Decimal,
    // 截至本笔的成交均价（VWAP = Σ成交额 ÷ Σ成交量）；非正视为无价。
    average_price: f64,
) -> crate::api::OrderState {
    // 成交回报（OnRtnTrade）是 CTP 唯一带真实成交价的事件——委托回报
    // （OnRtnOrder）只有委托价。必须把成交均价带给上游，否则订单 filled_price
    // 为 0，成交通知价格/平仓盈亏与 ROI 全部算错。
    let average_price =
        rust_decimal::Decimal::from_f64_retain(average_price).filter(|p| *p > Decimal::ZERO);
    crate::api::OrderState {
        client_order_id: Some(t.order_ref.clone()),
        exchange_order_id: if t.order_sys_id.trim().is_empty() {
            None
        } else {
            Some(t.order_sys_id.clone())
        },
        instrument: t.instrument.clone(),
        status: OrderStatus::Partial,
        filled_quantity: cumulative_filled,
        average_price,
        position_side: OrderPositionSide::Both,
        venue_extra: None,
    }
}

/// 同一 `(合约, 持仓方向)` 分片聚合结果：整合持仓行 + 今/昨路由明细。
///
/// 上期所等柜台会把同一仓位按今仓/昨仓回**两行**（投机仓）；上游持久层一个
/// (账户,交易所,合约,方向) 只有一条整合 Position，故必须先在 ctp 包内聚合成
/// 一条 [`PositionInfo`]，今/昨明细 (`today`/`yesterday`) 仅喂会话内存
/// `PositionDir` 供平今/平昨路由，不落盘。
pub struct MergedPosition {
    /// 聚合后的统一持仓行（总手数、手数加权合并单价、保证金之和）。
    pub info: PositionInfo,
    /// 今仓手数（Σ TodayPosition）。
    pub today: i32,
    /// 昨仓手数（Σ YdPosition）。
    pub yesterday: i32,
}

/// 同 `(合约, 持仓方向)` 的若干持仓分片 → 一条整合持仓行 + 今/昨明细。
///
/// CTP 自然多/空分行：`direction='2'`（买/多）→ 正数量的 BOTH 行，
/// `'3'`（卖/空）→ 负数量的 BOTH 行（`signed_quantity` 符号表达净多空，
/// 与 Binance 单向持仓同构；对账 key 靠符号区分）。调用方须按
/// `(instrument, direction)` 分桶后逐组调用。
///
/// **量纲**：`PositionCost`/`OpenCost` 都是总持仓成本 = 单价 × 乘数 × 手数（可加）。
/// 今仓行+昨仓行是同一仓位的不相交分片，故：
/// * 总手数 `N = Σ position`（剔除 position=0 空壳行）；
/// * 总成本 `C = Σ cost_basis(row)`，即逐行 `OpenCost` 优先、缺失回退
///   `PositionCost`（见 [`cost_basis`]）——`OpenCost` 不随结算重算，成本价跨日稳定；
/// * 合并开仓单价 `entry = C / (N × multiplier)`——**先求和再除**
///   （手数加权；绝不可先算各行单价再平均）；
/// * 占用保证金：`UseMargin > 0` 的行取柜台值；`UseMargin <= 0` 的有效分片按
///   `该行 PositionCost × 方向合约保证金率`（`long_margin_ratio`/`short_margin_ratio`）
///   补齐（整组全 0 等价于旧兜底）；柜台和已覆盖全组估算时不追加，详见
///   [`effective_total_margin`]；比率也缺失则为 0（不退化为全额成本）；
/// * `today = Σ TodayPosition`、`yesterday = Σ YdPosition`（喂 PositionDir）。
///
/// 现价/pnl/roi/notional 适配层不计算（`mark_price=None`、`unrealized_pnl=None`），
/// 交引擎用 QuoteTable 现价对合并后的一条统一重估。
///
/// 任一前置不满足返回 None（该组被过滤，绝不产出错误量纲价）：过滤后无有效行
/// （数量皆 0/方向未知）、或乘数缺失/非正（合约目录尚未预热时宁可漏一批，
/// 待下轮对账补齐）。
pub fn merge_position_snapshots(
    group: &[PositionSnapshot],
    volume_multiple: i32,
    long_margin_ratio: f64,
    short_margin_ratio: f64,
) -> Option<MergedPosition> {
    merge_position_group(
        group,
        volume_multiple,
        // 期货：成本基准与期权同口径，逐行 OpenCost 优先、缺失回退 PositionCost。
        // 不用逐日盯市 PositionCost：昨仓按昨结算价重算会让成本价跨日跳变。
        |valid| valid.iter().map(|p| cost_basis(p)).sum(),
        // 期货：柜台正数分片 + 缺失分片按成本×方向比率补齐（防重复记账）。
        |valid| {
            Some(effective_total_margin(
                valid,
                long_margin_ratio,
                short_margin_ratio,
            ))
        },
    )
}

/// 期权持仓聚合：与期货共用同一条聚合实现，仅保证金口径不同。
///
/// * 成本：与期货同口径（逐行 `OpenCost` 优先、缺失回退 `PositionCost`，见
///   [`cost_basis`]），仍“先求和再除”：`entry = Σ成本 / (总手数 × 乘数)`。
/// * 保证金：只取各行正 `UseMargin` 之和，**不做**“成本 × 方向保证金率”估算；
///   结果 <= 0 时输出 `None`，由仓位引擎按 OpenCost（买方权利金成本）兜底。
///
/// 其余（乘数校验、空壳行过滤、今/昨明细、量纲）与 [`merge_position_snapshots`] 一致。
pub fn merge_option_position_snapshots(
    group: &[PositionSnapshot],
    volume_multiple: i32,
) -> Option<MergedPosition> {
    merge_position_group(
        group,
        volume_multiple,
        |valid| valid.iter().map(|p| cost_basis(p)).sum(),
        option_total_margin,
    )
}

/// `OpenCost` 有效性口径（有限且严格为正）：成本价选择与 venue 告警共用。
pub(crate) fn open_cost_is_valid(p: &PositionSnapshot) -> bool {
    p.open_cost.is_finite() && p.open_cost > 0.0
}

/// 成本基准（期货/期权共用）：最初开仓成本有效则用之，否则回退逐日盯市成本。
///
/// `OpenCost` 不随结算重算，故用它折算的成本价跨日稳定；柜台偶有缺测
/// （0/负/NaN）时逐行回退 `PositionCost`，保证仍能产出量纲正确的单价。
fn cost_basis(p: &PositionSnapshot) -> f64 {
    if open_cost_is_valid(p) {
        p.open_cost
    } else {
        p.position_cost
    }
}

/// 期权占用保证金：只取各行正 `UseMargin` 之和；无有效值时返回 `None`
/// （交引擎兜底，绝不用结算成本×比率臆造买方保证金）。
fn option_total_margin(rows: &[&PositionSnapshot]) -> Option<f64> {
    let total: f64 = rows
        .iter()
        .map(|p| p.use_margin)
        .filter(|m| m.is_finite() && *m > 0.0)
        .sum();
    (total > 0.0).then_some(total)
}

/// 持仓分片聚合的共用实现：成本与保证金口径由调用方以闭包注入。
///
/// 乘数缺失/非法、过滤后无有效行、或总手数 <= 0 时返回 `None`（宁漏一批，
/// 待下轮对账补齐）。`total_margin_of` 返回 `None` 表示该口径下保证金不可用，
/// 输出的 `PositionInfo.margin` 随之为 `None`（由上层按成本兜底）。
fn merge_position_group(
    group: &[PositionSnapshot],
    volume_multiple: i32,
    total_cost_of: impl FnOnce(&[&PositionSnapshot]) -> f64,
    total_margin_of: impl FnOnce(&[&PositionSnapshot]) -> Option<f64>,
) -> Option<MergedPosition> {
    // 乘数缺失/非法：整组不产出（避免退化为"每手成本"污染单价口径）。
    if volume_multiple <= 0 {
        return None;
    }
    // 剔除空壳行；同组 (合约,方向) 一致由调用方分桶保证，这里取首个有效行为代表。
    let valid: Vec<&PositionSnapshot> = group
        .iter()
        .filter(|p| p.position != 0 && matches!(p.direction, '2' | '3'))
        .collect();
    let head = *valid.first()?;
    // 手数饱和求和：柜台畸形大值下 debug 构建也不得因 i32 溢出在会话线程 panic
    // （同方向今/昨分片通常仅 1~2 行，饱和上限现实中不可达）。
    let saturating_sum = |f: fn(&PositionSnapshot) -> i32| {
        valid.iter().fold(0_i32, |acc, p| acc.saturating_add(f(p)))
    };
    let total = saturating_sum(|p| p.position);
    if total <= 0 {
        return None;
    }
    let total_cost = total_cost_of(&valid);
    let total_margin = total_margin_of(&valid);
    let today = saturating_sum(|p| p.today_position.max(0));
    let yesterday = saturating_sum(|p| p.yd_position.max(0));
    let signed = match head.direction {
        '2' => Decimal::from(total),
        '3' => -Decimal::from(total),
        _ => return None,
    };
    // 合并单价 = 总成本之和 / (总手数 × 乘数)；total>0、mult>0 故 denom 必为正。
    let denom = f64::from(total) * f64::from(volume_multiple);
    let entry = Decimal::try_from(total_cost / denom).unwrap_or_default();
    Some(MergedPosition {
        info: PositionInfo {
            instrument: head.instrument.clone(),
            instrument_type: InstrumentType::Futures,
            position_side: OrderPositionSide::Both,
            signed_quantity: signed,
            entry_price: entry,
            mark_price: None,
            // 盈亏交宿主用统一公式（单价 × 乘数）重算，不直接采用柜台汇总值，保证口径单一。
            unrealized_pnl: None,
            leverage: None,
            multiplier: Some(Decimal::from(volume_multiple)),
            notional: None,
            margin: total_margin.and_then(|m| Decimal::try_from(m).ok()),
            update_ms: None,
        },
        today,
        yesterday,
    })
}

/// 单条持仓快照 → 统一持仓行（单价口径）；[`merge_position_snapshots`] 的单行特例。
///
/// 语义与聚合路径完全一致（同一实现），数量为 0/方向未知/乘数缺失非正时返回 None。
/// `long_margin_ratio`/`short_margin_ratio` 为合约多/空保证金率（UseMargin=0 兜底用）。
pub fn position_info_from_snapshot(
    p: &PositionSnapshot,
    volume_multiple: i32,
    long_margin_ratio: f64,
    short_margin_ratio: f64,
) -> Option<PositionInfo> {
    merge_position_snapshots(
        std::slice::from_ref(p),
        volume_multiple,
        long_margin_ratio,
        short_margin_ratio,
    )
    .map(|m| m.info)
}

/// 计算同 `(合约,方向)` 持仓分片的**有效占用保证金**（纯 f64 算术，不触 FFI/目录）。
///
/// 柜台会把同一仓位拆成今/昨等多行，`UseMargin` 可能只记在其中一行：
/// * 每行 `UseMargin > 0`：原样计入（柜台权威值，绝不覆盖）；
/// * `UseMargin <= 0`（含负/NaN）：若该行 `PositionCost` 与方向比率有效，
///   按 `PositionCost × 方向比率` 补齐——避免部分分片为 0 时少算保证金、
///   放大 `roi = pnl/margin`；
/// * 整组全 0：结果即 `Σ cost×ratio`，与旧兜底一致；
/// * **防重复记账**：正数和已 ≥ 全组 `Σcost×ratio` 时不再追加补齐
///   （柜台把整组保证金记在一行时不会翻倍）；
/// * 成本/比率缺失的行补 0；比率全缺失时保留柜台和，绝不退化为全额名义成本。
///
/// 方向逐行取自 `PosiDirection`：`'2'` 多→`long_ratio`，`'3'` 空→`short_ratio`。
///
/// 前置条件：`rows` 须是已过滤的有效持仓行（`position != 0` 且方向为 `'2'`/`'3'`），
/// 由唯一调用方 [`merge_position_snapshots`] 的 `valid` 过滤保证，本函数不再重复该过滤。
fn effective_total_margin(rows: &[&PositionSnapshot], long_ratio: f64, short_ratio: f64) -> f64 {
    // 「有限且严格为正」：成本/比率/柜台保证金共用同一有效性口径。
    let positive = |v: f64| v.is_finite() && v > 0.0;
    // 柜台值不可信（0/负/NaN）的行按成本×比率补齐。
    let is_missing = |p: &PositionSnapshot| !positive(p.use_margin);
    let ratio_of = |p: &PositionSnapshot| match p.direction {
        '2' => long_ratio,
        '3' => short_ratio,
        _ => 0.0,
    };
    let estimate = |p: &PositionSnapshot| {
        let ratio = ratio_of(p);
        if positive(p.position_cost) && positive(ratio) {
            p.position_cost * ratio
        } else {
            0.0
        }
    };
    // 全组「成本 × 方向比率」估算（比率缺失的行贡献 0）。
    let expected: f64 = rows.iter().map(|p| estimate(p)).sum();
    // 柜台可信的占用保证金之和（负数/NaN 不计）。
    let counter: f64 = rows
        .iter()
        .map(|p| p.use_margin)
        .filter(|m| positive(*m))
        .sum();
    // 柜台整组缺失（或全部非法）：按全组估算兜底。
    if counter <= 0.0 {
        return expected;
    }
    // 无缺失行，或柜台和已覆盖全组估算：以柜台为准，绝不追加。
    if !rows.iter().any(|p| is_missing(p)) || expected <= counter {
        return counter;
    }
    // 部分分片缺失：只补缺失行，且总量不超过全组估算（防整组记账重复计算）。
    let supplement: f64 = rows
        .iter()
        .filter(|p| is_missing(p))
        .map(|p| estimate(p))
        .sum();
    let total = counter + supplement;
    // 正数分片也可能少算：补齐后仍显著低于全组估算时打印差额与原始分片，
    // 便于发现“部分正数少算”的变体（相对容差避免浮点尾差刷日志）。
    let shortfall = expected - total;
    if shortfall > expected.abs().max(1.0) * MARGIN_SHORTFALL_REL_TOL {
        let shards: Vec<_> = rows
            .iter()
            .map(|p| {
                (
                    p.position,
                    p.today_position,
                    p.yd_position,
                    p.position_cost,
                    p.use_margin,
                )
            })
            .collect();
        tracing::debug!(
            counter,
            supplement,
            expected,
            shortfall,
            shards = ?shards,
            "CTP 保证金补齐后仍低于成本×比率估算"
        );
    }
    total.min(expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ctp::core::types::OrderStatus as CtpStatus;
    use trading_models::Side;

    #[test]
    fn trading_account_snapshot_maps_to_balance_info() {
        // Arrange：柜台资金账户快照（人民币）。
        let s = crate::ctp::core::event::TradingAccountSnapshot {
            balance: 100_000.5,
            available: 80_000.25,
            curr_margin: 20_000.25,
            position_profit: -500.0,
            currency_id: "CNY".into(),
        };

        // Act
        let b = balance_info_from_snapshot(&s).expect("有限金额应可转换");

        // Assert：四项金额与币种逐项映射；CTP 无毫秒时间戳 → None。
        assert_eq!(b.currency, "CNY");
        assert_eq!(b.equity, Decimal::try_from(100_000.5).unwrap());
        assert_eq!(b.available, Decimal::try_from(80_000.25).unwrap());
        assert_eq!(b.margin_used, Some(Decimal::try_from(20_000.25).unwrap()));
        assert_eq!(b.unrealized_pnl, Some(Decimal::try_from(-500.0).unwrap()));
        assert_eq!(b.update_ms, None);
    }

    #[test]
    fn trading_account_without_currency_falls_back_to_cny() {
        // 柜台未回填币种时按国内期货结算币种 CNY 兜底，不返回空币种。
        let s = crate::ctp::core::event::TradingAccountSnapshot {
            balance: 1.0,
            available: 1.0,
            curr_margin: 0.0,
            position_profit: 0.0,
            currency_id: String::new(),
        };
        assert_eq!(
            balance_info_from_snapshot(&s).expect("有限金额").currency,
            "CNY"
        );
    }

    #[test]
    fn trading_account_non_finite_amount_is_rejected() {
        // NaN/Inf 无法转 Decimal：显式失败，绝不落成 0 余额。
        let s = crate::ctp::core::event::TradingAccountSnapshot {
            balance: f64::NAN,
            available: 1.0,
            curr_margin: 0.0,
            position_profit: 0.0,
            currency_id: "CNY".into(),
        };
        assert!(balance_info_from_snapshot(&s).is_err());
    }

    #[test]
    fn side_maps_to_direction() {
        assert_eq!(direction_from_side(Side::Buy), Direction::Buy);
        assert_eq!(direction_from_side(Side::Sell), Direction::Sell);
    }

    #[test]
    fn volume_accepts_positive_integers_only() {
        assert_eq!(volume_to_i32(Decimal::from(3)), Some(3));
        assert_eq!(volume_to_i32(Decimal::new(15, 1)), None); // 1.5 → 拒
        assert_eq!(volume_to_i32(Decimal::ZERO), None);
        assert_eq!(volume_to_i32(-Decimal::from(1)), None);
    }

    #[test]
    fn volume_integer_value_with_decimal_scale_is_restored() {
        // 百分比平仓量会带小数位（50%×4=2.0）：值为整数时必须按 scale 还原，
        // 绝不能取 mantissa（2.0 的 mantissa=20）把 2 手放大成 20 手。
        assert_eq!(volume_to_i32(Decimal::new(20, 1)), Some(2)); // 2.0
        assert_eq!(volume_to_i32(Decimal::new(10, 1)), Some(1)); // 1.0
        assert_eq!(volume_to_i32(Decimal::new(200, 2)), Some(2)); // 2.00
        assert_eq!(volume_to_i32(Decimal::new(120, 1)), Some(12)); // 12.0
    }

    #[test]
    fn price_rejects_non_positive() {
        assert_eq!(price_to_f64(Decimal::from(3205)), Some(3205.0));
        assert_eq!(price_to_f64(Decimal::ZERO), None);
        assert_eq!(price_to_f64(-Decimal::from(1)), None);
    }

    #[test]
    fn status_mapping_covers_all_ctp_states() {
        assert_eq!(
            status_from_snapshot(CtpStatus::AllTraded),
            OrderStatus::Filled
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::Cancelled),
            OrderStatus::Canceled
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::PartTradedQueueing),
            OrderStatus::Partial
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::PartTradedNotQueueing),
            OrderStatus::Partial
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::NoTradeQueueing),
            OrderStatus::New
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::NotTouched),
            OrderStatus::New
        );
        assert_eq!(
            status_from_snapshot(CtpStatus::Unknown),
            OrderStatus::Unknown
        );
    }

    fn order_snapshot_template() -> OrderSnapshot {
        OrderSnapshot {
            order_ref: "1".into(),
            instrument: "rb2510".into(),
            exchange_id: "SHFE".into(),
            order_sys_id: String::new(),
            insert_time: String::new(),
            direction: Direction::Buy,
            // 模板默认开仓；平仓/@未知由各测试显式覆盖。
            offset: Some(crate::ctp::core::types::Offset::Open),
            status: CtpStatus::NoTradeQueueing,
            limit_price: 0.0,
            volume_total: 1,
            volume_traded: 0,
            status_msg: String::new(),
            front_id: 0,
            session_id: 0,
        }
    }

    #[test]
    fn order_snapshot_maps_ids_and_quantity() {
        let s = OrderSnapshot {
            order_ref: "7".into(),
            order_sys_id: "9001".into(),
            status: CtpStatus::PartTradedQueueing,
            volume_traded: 1,
            volume_total: 3,
            ..order_snapshot_template()
        };
        let st = order_state_from_snapshot(&s);
        assert_eq!(st.client_order_id.as_deref(), Some("7"));
        assert_eq!(st.exchange_order_id.as_deref(), Some("9001"));
        assert_eq!(st.status, OrderStatus::Partial);
        assert_eq!(st.filled_quantity, Decimal::from(1));
    }

    #[test]
    fn order_snapshot_empty_sys_id_maps_to_none() {
        let s = order_snapshot_template();
        let st = order_state_from_snapshot(&s);
        assert!(st.exchange_order_id.is_none());
        assert_eq!(st.status, OrderStatus::New);
    }

    // ---- Task 5：委托快照开平标志 → venue_extra ----

    #[test]
    fn order_snapshot_fills_venue_extra_from_offset_and_direction() {
        use crate::ctp::core::types::Offset;
        // 卖方向 + 笼统平仓 → 平仓单；amount/limit_price 取委托总量/委托价。
        let s = OrderSnapshot {
            direction: Direction::Sell,
            limit_price: 3205.0,
            volume_total: 5,
            offset: Some(Offset::Close),
            ..order_snapshot_template()
        };
        let extra = order_state_from_snapshot(&s)
            .venue_extra
            .expect("CTP 委托快照应填充 venue_extra");
        assert_eq!(extra.direction, Side::Sell);
        assert!(
            extra.reduce_only,
            "Close/CloseToday/CloseYesterday 均为平仓"
        );
        assert_eq!(extra.amount, Decimal::from(5));
        assert_eq!(extra.limit_price, Decimal::from(3205));
    }

    #[test]
    fn order_snapshot_open_offset_is_not_reduce_only() {
        use crate::ctp::core::types::Offset;
        let s = OrderSnapshot {
            offset: Some(Offset::Open),
            ..order_snapshot_template()
        };
        let extra = order_state_from_snapshot(&s).venue_extra.unwrap();
        assert!(!extra.reduce_only);
    }

    #[test]
    fn order_snapshot_close_today_and_yesterday_are_reduce_only() {
        use crate::ctp::core::types::Offset;
        for offset in [Offset::CloseToday, Offset::CloseYesterday] {
            let s = OrderSnapshot {
                offset: Some(offset),
                ..order_snapshot_template()
            };
            assert!(
                order_state_from_snapshot(&s)
                    .venue_extra
                    .unwrap()
                    .reduce_only
            );
        }
    }

    #[test]
    fn order_snapshot_missing_offset_leaves_venue_extra_none() {
        // 未知/缺失开平标志：不播（宁缺勿错，避免把平仓误标成开仓）。
        let s = OrderSnapshot {
            offset: None,
            ..order_snapshot_template()
        };
        assert!(order_state_from_snapshot(&s).venue_extra.is_none());
    }

    #[test]
    fn trade_state_keeps_venue_extra_none() {
        // 成交回报是逐笔增量，不单独播报：venue_extra 恒为 None。
        let t = crate::ctp::core::event::TradeSnapshot {
            order_ref: "1".into(),
            trade_id: "55".into(),
            instrument: "rb2510".into(),
            exchange_id: "SHFE".into(),
            order_sys_id: "9001".into(),
            direction: Direction::Buy,
            offset: Some(crate::ctp::core::types::Offset::Open),
            price: 3205.0,
            volume: 1,
            trade_date: "20261009".into(),
            trade_time: "10:30:00".into(),
        };
        let st = order_state_from_trade(&t, Decimal::from(1), 3205.0);
        assert!(st.venue_extra.is_none());
    }

    /// rb 螺纹：乘数 10 吨/手，开仓单价 3205，3 手 →
    /// 柜台 PositionCost 是总成本 = 3205 × 10 × 3 = 96150（含乘数）。
    fn rb_long_snapshot() -> PositionSnapshot {
        PositionSnapshot {
            instrument: "rb2510".into(),
            direction: '2',
            position: 3,
            yd_position: 1,
            today_position: 2,
            position_cost: 96_150.0,
            open_cost: 96_150.0,
            use_margin: 32_050.0,
            position_profit: 55.0,
        }
    }

    #[test]
    fn position_long_divides_cost_by_qty_and_multiple_to_unit_price() {
        let info = position_info_from_snapshot(&rb_long_snapshot(), 10, 0.0, 0.0).unwrap();
        assert_eq!(info.signed_quantity, Decimal::from(3));
        assert_eq!(info.position_side, OrderPositionSide::Both);
        // 单价口径：96150 / (3 手 × 10) = 3205，与 tick 现价同量纲。
        assert_eq!(info.entry_price, Decimal::try_from(3205.0f64).unwrap());
        // 真实乘数下传，供宿主 notional/pnl 展开。
        assert_eq!(info.multiplier, Some(Decimal::from(10)));
        assert_eq!(info.margin, Some(Decimal::try_from(32_050.0f64).unwrap()));
        // 盈亏不采用柜台汇总值，交宿主统一公式重算。
        assert_eq!(info.unrealized_pnl, None);
    }

    #[test]
    fn position_short_maps_negative_quantity() {
        let short = PositionSnapshot {
            direction: '3',
            ..rb_long_snapshot()
        };
        let info = position_info_from_snapshot(&short, 10, 0.0, 0.0).unwrap();
        assert_eq!(info.signed_quantity, -Decimal::from(3));
        assert_eq!(info.entry_price, Decimal::try_from(3205.0f64).unwrap());
    }

    #[test]
    fn position_zero_or_unknown_direction_filtered() {
        let zero = PositionSnapshot {
            position: 0,
            ..rb_long_snapshot()
        };
        assert!(position_info_from_snapshot(&zero, 10, 0.0, 0.0).is_none());
        let unknown = PositionSnapshot {
            direction: '9',
            ..zero
        };
        assert!(position_info_from_snapshot(&unknown, 10, 0.0, 0.0).is_none());
    }

    #[test]
    fn position_missing_or_invalid_multiple_filtered() {
        // 合约目录未预热（0）或非法乘数（负）：宁可不产出，也不能退化为错误量纲价。
        assert!(position_info_from_snapshot(&rb_long_snapshot(), 0, 0.0, 0.0).is_none());
        assert!(position_info_from_snapshot(&rb_long_snapshot(), -5, 0.0, 0.0).is_none());
    }

    // ---- 今/昨分片聚合（SHFE 柜台同方向回两行）----

    /// 构造一条 rb2510 持仓分片（仅聚合相关字段）。
    fn rb_shard(
        direction: char,
        position: i32,
        today: i32,
        yd: i32,
        cost: f64,
        margin: f64,
    ) -> PositionSnapshot {
        PositionSnapshot {
            instrument: "rb2510".into(),
            direction,
            position,
            yd_position: yd,
            today_position: today,
            position_cost: cost,
            open_cost: cost,
            use_margin: margin,
            position_profit: 0.0,
        }
    }

    #[test]
    fn merge_today_and_yesterday_shards_into_one_weighted_position() {
        // Arrange：今 2 手@3200（cost=3200×10×2=64000）+ 昨 3 手@3300（99000）。
        let group = vec![
            rb_shard('2', 2, 2, 0, 64_000.0, 20_000.0),
            rb_shard('2', 3, 0, 3, 99_000.0, 30_000.0),
        ];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.0, 0.0).expect("乘数就绪应聚合成功");

        // Assert：一条、qty=5、entry=163000/(5×10)=3260（手数加权，非 3250），
        // margin=两行和，路由明细 today=2/yd=3。
        assert_eq!(merged.info.signed_quantity, Decimal::from(5));
        assert_eq!(merged.info.entry_price, Decimal::try_from(3260.0).unwrap());
        assert_eq!(
            merged.info.margin,
            Some(Decimal::try_from(50_000.0).unwrap())
        );
        assert_eq!(merged.info.multiplier, Some(Decimal::from(10)));
        assert_eq!((merged.today, merged.yesterday), (2, 3));
    }

    #[test]
    fn merge_single_shard_matches_single_row_mapper_field_by_field() {
        // Arrange：单行分片与既有单条映射输入同构。
        let single = rb_long_snapshot();

        // Act
        let merged = merge_position_snapshots(std::slice::from_ref(&single), 10, 0.0, 0.0).unwrap();
        let direct = position_info_from_snapshot(&single, 10, 0.0, 0.0).unwrap();

        // Assert：聚合路径与单条映射逐字段一致（回归保护），明细取该行今昨。
        assert_eq!(merged.info.signed_quantity, direct.signed_quantity);
        assert_eq!(merged.info.entry_price, direct.entry_price);
        assert_eq!(merged.info.multiplier, direct.multiplier);
        assert_eq!(merged.info.margin, direct.margin);
        assert_eq!(merged.info.instrument, direct.instrument);
        assert_eq!((merged.today, merged.yesterday), (2, 1));
    }

    #[test]
    fn merge_keeps_long_and_short_groups_separate() {
        // Arrange：同合约多/空各一组（每组内部聚合，互不混）。
        let long = vec![
            rb_shard('2', 2, 2, 0, 64_000.0, 20_000.0),
            rb_shard('2', 3, 0, 3, 99_000.0, 30_000.0),
        ];
        let short = vec![rb_shard('3', 4, 1, 3, 132_000.0, 40_000.0)];

        // Act
        let m_long = merge_position_snapshots(&long, 10, 0.0, 0.0).unwrap();
        let m_short = merge_position_snapshots(&short, 10, 0.0, 0.0).unwrap();

        // Assert：多 +5、空 −4，各自单价独立。
        assert_eq!(m_long.info.signed_quantity, Decimal::from(5));
        assert_eq!(m_short.info.signed_quantity, -Decimal::from(4));
        assert_eq!(m_short.info.entry_price, Decimal::try_from(3300.0).unwrap());
        assert_eq!((m_short.today, m_short.yesterday), (1, 3));
    }

    #[test]
    fn merge_ignores_zero_position_shell_rows() {
        // Arrange：柜台推 position=0 空壳行混入有效今仓行。
        let group = vec![
            rb_shard('2', 0, 0, 0, 0.0, 0.0),
            rb_shard('2', 2, 2, 0, 64_000.0, 20_000.0),
        ];

        // Act / Assert：空壳行不参与手数/成本/明细。
        let merged = merge_position_snapshots(&group, 10, 0.0, 0.0).unwrap();
        assert_eq!(merged.info.signed_quantity, Decimal::from(2));
        assert_eq!(merged.info.entry_price, Decimal::try_from(3200.0).unwrap());
        assert_eq!((merged.today, merged.yesterday), (2, 0));
    }

    #[test]
    fn merge_returns_none_when_multiple_missing_or_all_shells() {
        // 乘数 0：整组不映射（等下轮对账）。
        let group = vec![
            rb_shard('2', 2, 2, 0, 64_000.0, 20_000.0),
            rb_shard('2', 3, 0, 3, 99_000.0, 30_000.0),
        ];
        assert!(merge_position_snapshots(&group, 0, 0.0, 0.0).is_none());
        // 全是空壳行：无有效持仓。
        let shells = vec![rb_shard('2', 0, 0, 0, 0.0, 0.0)];
        assert!(merge_position_snapshots(&shells, 10, 0.0, 0.0).is_none());
        // 空组。
        assert!(merge_position_snapshots(&[], 10, 0.0, 0.0).is_none());
    }

    #[test]
    fn merge_short_two_shards_keeps_negative_qty_and_positive_entry() {
        // Arrange：空头今 1@3200 + 昨 2@3300（成本均为正金额）。
        let group = vec![
            rb_shard('3', 1, 1, 0, 32_000.0, 10_000.0),
            rb_shard('3', 2, 0, 2, 66_000.0, 20_000.0),
        ];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.0, 0.0).unwrap();

        // Assert：signed=−3；entry 为正的加权单价 98000/(3×10)≈3266.667。
        assert_eq!(merged.info.signed_quantity, -Decimal::from(3));
        assert!(merged.info.entry_price > Decimal::ZERO, "开仓单价必须为正");
        let expected = Decimal::from(98_000) / Decimal::from(30);
        assert!(
            (merged.info.entry_price - expected).abs() < Decimal::new(1, 6),
            "entry={} 应≈手数加权单价 {expected}",
            merged.info.entry_price
        );
        assert_eq!((merged.today, merged.yesterday), (1, 2));
    }

    // ---- UseMargin=0 时按「持仓成本 × 合约保证金率」兜底（纯函数，不触 FFI）----

    #[test]
    fn merge_zero_use_margin_estimates_margin_from_cost_times_ratio() {
        // Arrange：柜台对该多头仓位回报 UseMargin=0，cost=96150，合约多头保证金率 0.1。
        let group = vec![rb_shard('2', 3, 2, 1, 96_150.0, 0.0)];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.10, 0.20).unwrap();

        // Assert：margin=96150×0.1=9615（约 10 倍杠杆），绝不是全额成本 96150。
        assert_eq!(
            merged.info.margin,
            Some(Decimal::try_from(9_615.0).unwrap()),
            "UseMargin=0 时应按 cost×多头保证金率估算"
        );
    }

    #[test]
    fn merge_zero_use_margin_short_uses_short_ratio() {
        // Arrange：空头仓位 UseMargin=0，long=0.10 / short=0.20 故意不同。
        let group = vec![rb_shard('3', 3, 2, 1, 96_150.0, 0.0)];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.10, 0.20).unwrap();

        // Assert：取 ShortMarginRatio → 19230。
        assert_eq!(
            merged.info.margin,
            Some(Decimal::try_from(19_230.0).unwrap()),
            "空头必须按 ShortMarginRatio 估算"
        );
    }

    #[test]
    fn merge_zero_use_margin_without_ratio_is_zero_never_full_cost() {
        // Arrange：UseMargin=0 且合约保证金率也缺失（0）。
        let group = vec![rb_shard('2', 3, 2, 1, 96_150.0, 0.0)];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.0, 0.0).unwrap();

        // Assert：margin=0（交上层判未就绪），绝不退化为全额名义成本 96150。
        assert_eq!(
            merged.info.margin,
            Some(Decimal::ZERO),
            "比率缺失时必须为 0，不可给全额成本假安全值"
        );
    }

    #[test]
    fn merge_positive_counter_margin_is_not_overridden_by_ratio() {
        // Arrange：柜台给真实 UseMargin=50000，即便传入比率也以柜台为准。
        let group = vec![
            rb_shard('2', 2, 2, 0, 64_000.0, 20_000.0),
            rb_shard('2', 3, 0, 3, 99_000.0, 30_000.0),
        ];

        // Act
        let merged = merge_position_snapshots(&group, 10, 0.10, 0.20).unwrap();

        // Assert：仍是 ΣUseMargin=50000，不被 cost×ratio 覆盖。
        assert_eq!(
            merged.info.margin,
            Some(Decimal::try_from(50_000.0).unwrap())
        );
    }

    /// 仅喂方向/成本/占用保证金（其余聚合无关字段置默认）；position=1 保证是有效行。
    fn margin_row(direction: char, cost: f64, use_margin: f64) -> PositionSnapshot {
        PositionSnapshot {
            instrument: "rb2510".into(),
            direction,
            position: 1,
            yd_position: 1,
            today_position: 0,
            position_cost: cost,
            open_cost: cost,
            use_margin,
            position_profit: 0.0,
        }
    }

    /// 测试薄包装：把自有行切片转成 `&[&PositionSnapshot]` 后调用被测纯函数。
    fn calc(rows: &[PositionSnapshot], long_ratio: f64, short_ratio: f64) -> f64 {
        effective_total_margin(&rows.iter().collect::<Vec<_>>(), long_ratio, short_ratio)
    }

    #[test]
    fn effective_margin_prefers_counter_use_margin_when_positive() {
        // 柜台回报真实占用保证金 32050：无论合约比率给多少都不得覆盖。
        let rows = [margin_row('2', 96_150.0, 32_050.0)];
        let got = calc(&rows, 0.10, 0.90);
        assert!(
            (got - 32_050.0).abs() < 1e-9,
            "UseMargin>0 必须原样采用，比率不参与"
        );
    }

    #[test]
    fn effective_margin_partial_zero_shard_supplements_missing_row() {
        // b2702 多头 2 手：3948 × 10 × 2 × 7% = 5527.2。
        // 今/昨各 1 手分片：一行柜台给 2763.6，另一行 UseMargin=0 → 补齐另一行。
        let rows = [
            margin_row('2', 39_480.0, 2_763.6),
            margin_row('2', 39_480.0, 0.0),
        ];
        let got = calc(&rows, 0.07, 0.07);
        assert!(
            (got - 5_527.2).abs() < 1e-9,
            "部分分片为 0 时必须按缺失行成本×比率补齐，got={got}"
        );
    }

    #[test]
    fn effective_margin_partial_zero_shard_supplement_uses_short_ratio() {
        // 空头分片：一行有值、一行 0；补齐必须取 ShortMarginRatio。
        let rows = [
            margin_row('3', 39_480.0, 2_763.6),
            margin_row('3', 39_480.0, 0.0),
        ];
        let got = calc(&rows, 0.05, 0.07);
        assert!((got - 5_527.2).abs() < 1e-9, "空头补齐应取 short ratio");
    }

    #[test]
    fn effective_margin_group_level_counter_not_double_supplemented() {
        // 柜台把整组保证金记在一行：正数和=5527.2 已覆盖全组估算，不得再加零行。
        let rows = [
            margin_row('2', 39_480.0, 5_527.2),
            margin_row('2', 39_480.0, 0.0),
        ];
        let got = calc(&rows, 0.07, 0.07);
        assert!(
            (got - 5_527.2).abs() < 1e-9,
            "柜台和已覆盖全组时不得重复补齐，got={got}"
        );
    }

    #[test]
    fn effective_margin_zero_shard_without_ratio_keeps_counter_sum() {
        // 比率缺失时无法补齐：保留柜台正数和，绝不退化为全额成本。
        let rows = [
            margin_row('2', 39_480.0, 2_763.6),
            margin_row('2', 39_480.0, 0.0),
        ];
        let got = calc(&rows, 0.0, 0.0);
        assert!(
            (got - 2_763.6).abs() < 1e-9,
            "比率缺失时保留柜台和，got={got}"
        );
    }

    #[test]
    fn effective_margin_negative_or_nan_use_margin_is_supplemented() {
        for bad in [-1.0_f64, f64::NAN] {
            let rows = [
                margin_row('2', 39_480.0, 2_763.6),
                margin_row('2', 39_480.0, bad),
            ];
            let got = calc(&rows, 0.07, 0.07);
            assert!(
                (got - 5_527.2).abs() < 1e-9,
                "非法 UseMargin={bad} 应按缺失补齐，got={got}"
            );
        }
    }

    #[test]
    fn effective_margin_positive_under_margined_row_is_not_topped_up() {
        // 一行正数但低于应有值、一行 0：只补 0 行，正数行保持柜台值。
        let rows = [
            margin_row('2', 39_480.0, 1_000.0),
            margin_row('2', 39_480.0, 0.0),
        ];
        let got = calc(&rows, 0.07, 0.07);
        // 1000 + 2763.6 = 3763.6（仍低于全组 5527.2，属已知残差，由 debug 日志暴露）。
        assert!(
            (got - 3_763.6).abs() < 1e-9,
            "正数分片不得被覆盖，got={got}"
        );
    }

    #[test]
    fn merge_partial_zero_shard_margin_matches_two_lot_requirement() {
        // 聚合层回归：真实量纲下 margin 必须等于 2 手全额，而非 1 手。
        let group = vec![
            rb_shard('2', 1, 1, 0, 39_480.0, 2_763.6),
            rb_shard('2', 1, 0, 1, 39_480.0, 0.0),
        ];
        let merged = merge_position_snapshots(&group, 10, 0.07, 0.07).unwrap();
        let expected = Decimal::try_from(5_527.2).unwrap();
        let got = merged.info.margin.unwrap();
        assert!(
            (got - expected).abs() < Decimal::new(1, 6),
            "2 手保证金应≈5527.2，got={got}"
        );
    }

    // ---- 成本口径：期货/期权均用 OpenCost（最初开仓成本）而非逐日盯市的 PositionCost ----

    /// 期货持仓分片：`position_cost`（柜台逐日盯市成本，昨结算口径）与
    /// `open_cost`（最初开仓成本）分别给出。
    fn open_cost_shard(
        direction: char,
        position: i32,
        today: i32,
        yd: i32,
        position_cost: f64,
        open_cost: f64,
        use_margin: f64,
    ) -> PositionSnapshot {
        PositionSnapshot {
            instrument: "rb2510".into(),
            direction,
            position,
            yd_position: yd,
            today_position: today,
            position_cost,
            open_cost,
            use_margin,
            position_profit: 0.0,
        }
    }

    #[test]
    fn futures_entry_price_uses_open_cost_not_position_cost() {
        // 跨结算日：昨结 12、开仓 13 → entry 必须保持开仓价 13，不随结算跳变。
        // rb 乘数 10，昨仓 2 手：PositionCost=12×10×2=240、OpenCost=13×10×2=260。
        let group = vec![open_cost_shard('2', 2, 0, 2, 240.0, 260.0, 0.0)];

        let merged = merge_position_snapshots(&group, 10, 0.0, 0.0).expect("应聚合成功");

        assert_eq!(merged.info.entry_price, Decimal::try_from(13.0).unwrap());
    }

    #[test]
    fn futures_today_yesterday_weighted_by_open_cost() {
        // 今 1 手 @14（70）+ 昨 2 手 @13（130）→ 200/(3×5)=13.333…。
        let group = vec![
            open_cost_shard('2', 1, 1, 0, 60.0, 70.0, 0.0),
            open_cost_shard('2', 2, 0, 2, 120.0, 130.0, 0.0),
        ];

        let merged = merge_position_snapshots(&group, 5, 0.0, 0.0).unwrap();

        let expected = Decimal::from(200) / Decimal::from(15);
        assert!(
            (merged.info.entry_price - expected).abs() < Decimal::new(1, 6),
            "entry={} 应≈{expected}",
            merged.info.entry_price
        );
        assert_eq!((merged.today, merged.yesterday), (1, 2));
    }

    #[test]
    fn futures_invalid_open_cost_falls_back_to_position_cost_per_row() {
        // OpenCost 为 0/负/NaN 视为缺失：该行回退 PositionCost，其余行仍用 OpenCost。
        let group = vec![
            open_cost_shard('2', 1, 1, 0, 60.0, 70.0, 0.0), // 今 1 手 @14
            open_cost_shard('2', 2, 0, 2, 120.0, f64::NAN, 0.0), // 昨 2 手，回退 12×5×2=120
        ];

        let merged = merge_position_snapshots(&group, 5, 0.0, 0.0).unwrap();

        // (70 + 120) / (3×5) = 12.666…
        let expected = Decimal::from(190) / Decimal::from(15);
        assert!(
            (merged.info.entry_price - expected).abs() < Decimal::new(1, 6),
            "entry={} 应≈{expected}",
            merged.info.entry_price
        );
    }

    #[test]
    fn futures_margin_fallback_still_uses_position_cost() {
        // 边界锁定：保证金兜底仍按逐日盯市 PositionCost×方向比率，
        // 只有 entry 改用 OpenCost——两者口径解耦。
        let group = vec![open_cost_shard('2', 2, 0, 2, 120.0, 130.0, 0.0)];

        let merged = merge_position_snapshots(&group, 5, 0.07, 0.0).unwrap();

        // entry=13（开仓口径）；margin=120×0.07=8.4（保证金基数口径）。
        assert_eq!(merged.info.entry_price, Decimal::try_from(13.0).unwrap());
        let got = merged.info.margin.unwrap();
        let expected = Decimal::try_from(8.4).unwrap();
        assert!(
            (got - expected).abs() < Decimal::new(1, 6),
            "保证金兜底应取 PositionCost×比率，got={got}"
        );
    }

    // ---- 期权成本口径同样用 OpenCost（与期货共用同一基准函数） ----

    /// 期权持仓分片：`position_cost`（柜台逐日盯市成本）与 `open_cost`
    /// （最初开仓成本）分别给出。
    fn option_shard(
        direction: char,
        position: i32,
        today: i32,
        yd: i32,
        position_cost: f64,
        open_cost: f64,
        use_margin: f64,
    ) -> PositionSnapshot {
        PositionSnapshot {
            instrument: "cu2612C146000".into(),
            direction,
            position,
            yd_position: yd,
            today_position: today,
            position_cost,
            open_cost,
            use_margin,
            position_profit: 0.0,
        }
    }

    #[test]
    fn option_yesterday_cost_uses_open_cost_not_position_cost() {
        // 昨仓期权 2 手、乘数 5：PositionCost=12×5×2=120（昨结算价），
        // OpenCost=13×5×2=130（最初开仓价）→ entry 必须为 13 而非 12。
        let group = vec![option_shard('2', 2, 0, 2, 120.0, 130.0, 0.0)];

        let merged = merge_option_position_snapshots(&group, 5).expect("应聚合成功");

        assert_eq!(merged.info.entry_price, Decimal::try_from(13.0).unwrap());
    }

    #[test]
    fn option_today_yesterday_weighted_by_open_cost() {
        // 今 1 手 @14（OpenCost=14×5×1=70）+ 昨 2 手 @13（130）→ 200/(3×5)=13.333…。
        let group = vec![
            option_shard('2', 1, 1, 0, 60.0, 70.0, 0.0),
            option_shard('2', 2, 0, 2, 120.0, 130.0, 0.0),
        ];

        let merged = merge_option_position_snapshots(&group, 5).unwrap();

        let expected = Decimal::from(200) / Decimal::from(15);
        assert!(
            (merged.info.entry_price - expected).abs() < Decimal::new(1, 6),
            "entry={} 应≈{expected}",
            merged.info.entry_price
        );
        assert_eq!((merged.today, merged.yesterday), (1, 2));
    }

    #[test]
    fn option_invalid_open_cost_falls_back_to_position_cost_per_row() {
        // OpenCost 为 0/负/NaN 视为缺失：按行回退 PositionCost。
        for bad in [0.0_f64, -1.0, f64::NAN] {
            let group = vec![option_shard('2', 2, 0, 2, 120.0, bad, 0.0)];
            let merged = merge_option_position_snapshots(&group, 5).unwrap();
            assert_eq!(
                merged.info.entry_price,
                Decimal::try_from(12.0).unwrap(),
                "OpenCost={bad} 应回退 PositionCost"
            );
        }
    }

    #[test]
    fn futures_uses_open_cost_when_present() {
        // 期货与期权同口径：OpenCost 有效即用 OpenCost（13），不再用逐日盯市 PositionCost（12）。
        let group = vec![PositionSnapshot {
            open_cost: 130.0,
            ..rb_shard('2', 2, 0, 2, 120.0, 0.0)
        }];
        let merged = merge_position_snapshots(&group, 5, 0.0, 0.0).unwrap();
        assert_eq!(merged.info.entry_price, Decimal::try_from(13.0).unwrap());
    }

    #[test]
    fn option_zero_use_margin_yields_none_margin_for_engine_fallback() {
        // 买方 UseMargin=0：适配层不臆造“成本×比率”，交由引擎按 OpenCost 兜底。
        let group = vec![option_shard('2', 2, 0, 2, 120.0, 130.0, 0.0)];
        let merged = merge_option_position_snapshots(&group, 5).unwrap();
        assert_eq!(merged.info.margin, None);
    }

    #[test]
    fn option_positive_use_margin_uses_counter_value() {
        // 卖方柜台给真实 UseMargin：原样采用。
        let group = vec![option_shard('3', 2, 0, 2, 120.0, 130.0, 80.0)];
        let merged = merge_option_position_snapshots(&group, 5).unwrap();
        assert_eq!(merged.info.margin, Some(Decimal::try_from(80.0).unwrap()));
        assert_eq!(merged.info.signed_quantity, -Decimal::from(2));
    }

    #[test]
    fn effective_margin_zero_use_margin_falls_back_to_cost_times_long_ratio() {
        // UseMargin 全 0（对锁/仿真回填不全），cost=96150，多头保证金率 0.1。
        let rows = [margin_row('2', 96_150.0, 0.0)];
        let got = calc(&rows, 0.10, 0.20);
        // 96150 × 0.1 = 9615（约 10 倍杠杆口径），不是全额 96150。
        assert!((got - 9_615.0).abs() < 1e-9, "兜底应为 cost×多头保证金率");
    }

    #[test]
    fn effective_margin_short_uses_short_ratio_not_long() {
        // 空头行，long=0.10 / short=0.20 故意不同，验证选对方向比率。
        let rows = [margin_row('3', 96_150.0, 0.0)];
        let got = calc(&rows, 0.10, 0.20);
        // 取 ShortMarginRatio → 96150 × 0.2 = 19230（而非多头的 9615）。
        assert!((got - 19_230.0).abs() < 1e-9, "空头必须取 ShortMarginRatio");
    }

    #[test]
    fn effective_margin_zero_use_margin_sums_shard_costs_then_applies_ratio() {
        // 今 2 手@3200(cost 64000) + 昨 3 手@3300(cost 99000)，UseMargin 全 0。
        let rows = [
            margin_row('2', 64_000.0, 0.0),
            margin_row('2', 99_000.0, 0.0),
        ];
        let got = calc(&rows, 0.10, 0.20);
        // 先 Σcost=163000 再 ×0.1 = 16300（逐行 cost 相加，同组比率相同）。
        assert!((got - 16_300.0).abs() < 1e-9);
    }

    #[test]
    fn effective_margin_invalid_ratio_returns_zero_never_full_notional() {
        // UseMargin 全 0；比率为 0/负/NaN/±无穷 均视为缺失 → 输出 0，绝不退化为全额 96150。
        let bad = [0.0_f64, -0.10, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        for ratio in bad {
            let long_rows = [margin_row('2', 96_150.0, 0.0)];
            assert_eq!(calc(&long_rows, ratio, 0.20), 0.0, "多头非法比率 {ratio}");
            let short_rows = [margin_row('3', 96_150.0, 0.0)];
            assert_eq!(calc(&short_rows, 0.10, ratio), 0.0, "空头非法比率 {ratio}");
        }
    }

    #[test]
    fn trade_maps_cumulative_filled() {
        let t = TradeSnapshot {
            order_ref: "1".into(),
            trade_id: "T1".into(),
            instrument: "rb2510".into(),
            exchange_id: "SHFE".into(),
            order_sys_id: "9001".into(),
            direction: Direction::Buy,
            offset: Some(crate::ctp::core::types::Offset::Open),
            price: 3205.0,
            volume: 1,
            trade_date: "20261012".into(),
            trade_time: "09:30:01".into(),
        };
        let st = order_state_from_trade(&t, Decimal::from(2), 3205.0);
        assert_eq!(st.filled_quantity, Decimal::from(2));
        // 成交回报必须把成交价带给上游（通知价格/盈亏 ROI 依赖它）。
        assert_eq!(st.average_price, Some(rust_decimal::Decimal::from(3205)));
        assert_eq!(st.exchange_order_id.as_deref(), Some("9001"));
        // 成交回报同样回传 OrderRef（客户端自填），cid 关联与委托回报同口径。
        assert_eq!(st.client_order_id.as_deref(), Some("1"));
    }
}
