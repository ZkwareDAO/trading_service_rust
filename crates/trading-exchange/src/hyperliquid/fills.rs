//! Hyperliquid 成交明细纯解析与按订单聚合（零网络、零 IO、全程 Decimal）。
//!
//! 数据源为官方 `/info` 的 `userFills` / `userFillsByTime` 数组：
//! 每笔含 `oid`、`px`、`sz`、`tid` 等字段。`orderUpdates` 只有委托限价
//! `limitPx`，不得当作成交均价；这里按 `oid` 过滤、按 `tid` 去重后计算
//! `Σ(px×sz) ÷ Σsz` 的真实成交均价。

use std::collections::HashSet;

use rust_decimal::Decimal;
use serde_json::Value;

use crate::hyperliquid::venue::json_dec;

/// 单笔成交（仅保留聚合需要的字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fill {
    pub oid: u64,
    pub px: Decimal,
    pub sz: Decimal,
    /// 成交唯一 ID（官方字段 `tid`）；缺失时不参与去重。
    pub tid: Option<String>,
}

/// 单订单成交聚合结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FillAggregate {
    pub avg_price: Decimal,
    pub quantity: Decimal,
}

fn json_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(_) => v.as_u64().or_else(|| v.to_string().parse().ok()),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn json_id(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.trim().to_string()).filter(|s| !s.is_empty()),
        Value::Number(_) => Some(v.to_string()),
        _ => None,
    }
}

/// 解析 `userFills` / `userFillsByTime` 数组；非法/非正价格或数量的行跳过。
pub(crate) fn parse_user_fills(v: &Value) -> Vec<Fill> {
    let Some(rows) = v.as_array() else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let oid = json_u64(row.get("oid")?)?;
            let px = json_dec(row.get("px"))?;
            let sz = json_dec(row.get("sz"))?;
            if px <= Decimal::ZERO || sz <= Decimal::ZERO {
                return None;
            }
            Some(Fill {
                oid,
                px,
                sz,
                tid: row.get("tid").and_then(json_id),
            })
        })
        .collect()
}

/// 按 `oid` 聚合成交均价：按 `tid` 去重，返回加权平均价与累计成交量。
pub(crate) fn aggregate_fill_price(fills: &[Fill], oid: u64) -> Option<FillAggregate> {
    let mut seen = HashSet::new();
    let mut notional = Decimal::ZERO;
    let mut qty = Decimal::ZERO;
    for fill in fills {
        if fill.oid != oid {
            continue;
        }
        if let Some(tid) = &fill.tid {
            if !seen.insert(tid.clone()) {
                continue;
            }
        }
        notional += fill.px.checked_mul(fill.sz)?;
        qty += fill.sz;
    }
    if qty <= Decimal::ZERO {
        return None;
    }
    let avg_price = notional.checked_div(qty)?;
    (avg_price > Decimal::ZERO).then_some(FillAggregate {
        avg_price,
        quantity: qty,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use serde_json::json;
    use std::str::FromStr;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn parse_user_fills_extracts_fields_and_skips_malformed_rows() {
        let raw = json!([
            {"coin":"BTC","oid":123,"px":"82950","sz":"0.001","tid":9001,"time":1},
            {"coin":"BTC","oid":"124","px":"82960.5","sz":"0.002","tid":"9002"},
            {"coin":"BTC","oid":125,"px":"0","sz":"0.001","tid":9003},
            {"coin":"BTC","oid":126,"px":"82970","sz":"-1","tid":9004},
            {"coin":"BTC","oid":"bad","px":"82970","sz":"0.001"},
            {"coin":"BTC","px":"82970","sz":"0.001"},
            {"coin":"BTC","oid":127,"sz":"0.001"}
        ]);
        let fills = parse_user_fills(&raw);
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].oid, 123);
        assert_eq!(fills[0].px, dec("82950"));
        assert_eq!(fills[0].sz, dec("0.001"));
        assert_eq!(fills[0].tid.as_deref(), Some("9001"));
        assert_eq!(fills[1].oid, 124);
        assert_eq!(fills[1].px, dec("82960.5"));
        assert_eq!(fills[1].tid.as_deref(), Some("9002"));
        // 非数组响应（错误对象/Null）不崩溃、返回空。
        assert!(parse_user_fills(&json!({"error":"bad"})).is_empty());
    }

    #[test]
    fn aggregate_fill_price_weights_multiple_fills_by_oid() {
        let raw = json!([
            {"oid":123,"px":"82950","sz":"0.001","tid":1},
            {"oid":123,"px":"82960","sz":"0.001","tid":2},
            {"oid":999,"px":"90000","sz":"5","tid":3}
        ]);
        let fills = parse_user_fills(&raw);
        let agg = aggregate_fill_price(&fills, 123).expect("should aggregate");
        // (82950×0.001 + 82960×0.001) / 0.002 = 82955。
        assert_eq!(agg.avg_price, dec("82955"));
        assert_eq!(agg.quantity, dec("0.002"));
    }

    #[test]
    fn aggregate_fill_price_dedupes_same_tid() {
        let raw = json!([
            {"oid":123,"px":"82950","sz":"0.001","tid":1},
            {"oid":123,"px":"82950","sz":"0.001","tid":1},
            {"oid":123,"px":"83000","sz":"0.001","tid":2}
        ]);
        let fills = parse_user_fills(&raw);
        let agg = aggregate_fill_price(&fills, 123).expect("should aggregate");
        // 重复 tid 只计一次：(82950×0.001 + 83000×0.001) / 0.002 = 82975。
        assert_eq!(agg.avg_price, dec("82975"));
        assert_eq!(agg.quantity, dec("0.002"));
    }

    #[test]
    fn aggregate_fill_price_returns_none_for_unknown_oid_or_zero_qty() {
        let raw = json!([{"oid":1,"px":"100","sz":"10","tid":1}]);
        let fills = parse_user_fills(&raw);
        assert!(aggregate_fill_price(&fills, 2).is_none());
        assert!(aggregate_fill_price(&[], 1).is_none());
    }
}
