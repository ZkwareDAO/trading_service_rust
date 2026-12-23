//! Polymarket 定价/数量纯内核（零网络，全程 Decimal）。
//!
//! 官方文档（2026-12-13）给出的二元市场约束：价格 ∈ (0,1) 且必须落在市场
//! 当前 `tick_size` 网格上；份额数量固定 2 位小数、向下取整（绝不超量/超支）；
//! USD 金额按 tick 对应位数「先上取 dp+4、再下取 dp」两段舍入；下单金额一律
//! 编码为 6 位小数整数。本模块只做换算与对齐，wire 编码在 venue 侧。

use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal::RoundingStrategy;

/// 份额数量步长（文档：Size decimals 恒为 2）。
pub(crate) fn size_step() -> Decimal {
    Decimal::new(1, 2)
}

/// 价格 tick → (价格小数位, 金额小数位)（官方精度表逐档；未知 tick 报错）。
pub(crate) fn tick_precision(tick: Decimal) -> Result<(u32, u32)> {
    let (p, a) = match tick {
        t if t == dec("0.1") => (1, 3),
        t if t == dec("0.01") => (2, 4),
        t if t == dec("0.005") => (3, 5),
        t if t == dec("0.0025") => (4, 6),
        t if t == dec("0.001") => (3, 5),
        t if t == dec("0.0001") => (4, 6),
        _ => anyhow::bail!("未知 Polymarket tick_size：{tick}"),
    };
    Ok((p, a))
}

fn dec(s: &str) -> Decimal {
    s.parse().expect("字面量")
}

/// 价格对齐到 tick 网格，方向朝「不更激进」一侧：
/// 买单向下（少付）、卖单向上（多收）；结果须仍在 (0,1)。
pub(crate) fn align_price(price: Decimal, tick: Decimal, is_buy: bool) -> Result<Decimal> {
    if price <= Decimal::ZERO || price >= Decimal::ONE {
        anyhow::bail!("二元份额价格须落在 (0,1)：{price}");
    }
    if tick <= Decimal::ZERO {
        anyhow::bail!("tick 非法：{tick}");
    }
    let strat = if is_buy {
        RoundingStrategy::ToZero
    } else {
        RoundingStrategy::ToPositiveInfinity
    };
    let mut aligned = (price / tick).round_dp_with_strategy(0, strat) * tick;
    // 卖单向上取整可能顶出 1：钉回 1-tick（0/1 边界挂单无意义）。
    let max = Decimal::ONE - tick;
    if aligned > max {
        aligned = max;
    }
    if aligned < tick {
        aligned = tick;
    }
    Ok(aligned)
}

/// 份额数量向下（向零）对齐到 2 位小数；不足一步得 0。
pub(crate) fn floor_size(size: Decimal) -> Decimal {
    if size <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let units = (size / size_step()).round_dp_with_strategy(0, RoundingStrategy::ToZero);
    units * size_step()
}

/// USD 金额 = 价格 × 份额（未舍入原值）。
pub(crate) fn raw_usd(price: Decimal, size: Decimal) -> Decimal {
    price * size
}

/// 官方两段舍入：超过金额位数时，先上取 dp+4 再下取 dp；不足位数原样。
pub(crate) fn round_usd(value: Decimal, amount_dp: u32) -> Decimal {
    if value.scale() <= amount_dp {
        return value;
    }
    let up = value.round_dp_with_strategy(amount_dp + 4, RoundingStrategy::MidpointAwayFromZero);
    up.round_dp_with_strategy(amount_dp, RoundingStrategy::ToZero)
}

/// 现金(USDC) → 份额：÷参考价后向下对齐 2 位小数（预算上限，绝不超支）。
// 当前仅单测引用，生产下单路径未接入；保留供后续直连预算换算。
#[allow(dead_code)]
pub(crate) fn shares_from_cash(cash: Decimal, price: Decimal) -> Result<Decimal> {
    if price <= Decimal::ZERO {
        anyhow::bail!("参考价须为正：{price}");
    }
    Ok(floor_size(cash / price))
}

/// 市价单价格上界：买单吃卖一、卖单吃买一（文档「walk book」口径的
/// 最浅实现——以盘口对手价为限价 + FAK，未成交部分交易所自动撤）。
pub(crate) fn market_bound_price(
    best_bid: Option<Decimal>,
    best_ask: Option<Decimal>,
    is_buy: bool,
) -> Result<Decimal> {
    let p = if is_buy { best_ask } else { best_bid };
    p.ok_or_else(|| anyhow::anyhow!("polymarket 盘口未就绪（缺对手价），无法市价定价"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precision_table_matches_docs() {
        assert_eq!(tick_precision(dec("0.1")).unwrap(), (1, 3));
        assert_eq!(tick_precision(dec("0.01")).unwrap(), (2, 4));
        assert_eq!(tick_precision(dec("0.005")).unwrap(), (3, 5));
        assert_eq!(tick_precision(dec("0.0025")).unwrap(), (4, 6));
        assert_eq!(tick_precision(dec("0.001")).unwrap(), (3, 5));
        assert_eq!(tick_precision(dec("0.0001")).unwrap(), (4, 6));
        assert!(tick_precision(dec("0.02")).is_err());
    }

    #[test]
    fn aligns_price_conservatively() {
        // 买单向下：0.527 @0.01 → 0.52。
        assert_eq!(
            align_price(dec("0.527"), dec("0.01"), true).unwrap(),
            dec("0.52")
        );
        // 卖单向上：0.521 @0.01 → 0.53。
        assert_eq!(
            align_price(dec("0.521"), dec("0.01"), false).unwrap(),
            dec("0.53")
        );
        // 已在网格上不动。
        assert_eq!(
            align_price(dec("0.52"), dec("0.01"), true).unwrap(),
            dec("0.52")
        );
        // 非 1-tick 网格（0.005）也正确。
        assert_eq!(
            align_price(dec("0.526"), dec("0.005"), true).unwrap(),
            dec("0.525")
        );
    }

    #[test]
    fn align_price_clamps_into_open_interval() {
        // 卖单顶到 ≥1 → 钉回 1-tick。
        assert_eq!(
            align_price(dec("0.999"), dec("0.01"), false).unwrap(),
            dec("0.99")
        );
        // 买单低于 tick → 抬到 tick。
        assert_eq!(
            align_price(dec("0.001"), dec("0.01"), true).unwrap(),
            dec("0.01")
        );
        // 边界外价格拒绝。
        assert!(align_price(Decimal::ZERO, dec("0.01"), true).is_err());
        assert!(align_price(Decimal::ONE, dec("0.01"), false).is_err());
    }

    #[test]
    fn floor_size_truncates_to_two_dp() {
        assert_eq!(floor_size(dec("10.999")), dec("10.99"));
        assert_eq!(floor_size(dec("5")), dec("5"));
        assert_eq!(floor_size(dec("0.009")), Decimal::ZERO);
        assert_eq!(floor_size(Decimal::ZERO), Decimal::ZERO);
        assert_eq!(floor_size(dec("-1")), Decimal::ZERO);
    }

    #[test]
    fn usd_rounding_two_stage() {
        // 0.52 × 19.23 = 9.9996：4 位内精确 → 原样。
        assert_eq!(round_usd(dec("9.9996"), 4), dec("9.9996"));
        // 高倍精度示例：0.333×3.33=1.10889（5 位 > 4）→ 上取 9 位再下取 4 位。
        assert_eq!(round_usd(dec("1.10889"), 4), dec("1.1088"));
        // 2 位结果不动。
        assert_eq!(round_usd(dec("5.20"), 4), dec("5.20"));
    }

    #[test]
    fn cash_to_shares_floors_down() {
        // 10 USDC ÷ 0.52 = 19.2307… → 19.23 份。
        assert_eq!(
            shares_from_cash(dec("10"), dec("0.52")).unwrap(),
            dec("19.23")
        );
        assert!(shares_from_cash(dec("10"), Decimal::ZERO).is_err());
    }

    #[test]
    fn market_bound_uses_aggressor_side() {
        // 买吃 ask、卖吃 bid；缺侧报错。
        assert_eq!(
            market_bound_price(Some(dec("0.51")), Some(dec("0.53")), true).unwrap(),
            dec("0.53")
        );
        assert_eq!(
            market_bound_price(Some(dec("0.51")), Some(dec("0.53")), false).unwrap(),
            dec("0.51")
        );
        assert!(market_bound_price(Some(dec("0.51")), None, true).is_err());
    }
}
