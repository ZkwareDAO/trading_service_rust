//! Hyperliquid 成交明细纯解析与按订单聚合（零网络、零 IO、全程 Decimal）。
//!
//! 数据源为官方 `/info` 的 `userFills` / `userFillsByTime` 数组：
//! 每笔含 `oid`、`px`、`sz`、`tid`、`time` 等字段。`orderUpdates` 只有委托限价
//! `limitPx`，不得当作成交均价；这里按 `oid` 过滤、按 `tid` 去重后计算
//! `Σ(px×sz) ÷ Σsz` 的真实成交均价。
//!
//! 官方 `userFillsByTime` 语义（2026-12-18 核对 docs）：
//! - 单次响应最多 2000 条成交；
//! - 仅保留最近 10000 条成交；
//! - `startTime`/`endTime` 均为闭区间毫秒，`endTime` 缺省为服务端当前时间；
//! - 文档未声明返回排序，因此分页需按实际 `time` 判定升序/降序。

use std::collections::HashSet;

use rust_decimal::Decimal;
use serde_json::Value;

use crate::hyperliquid::venue::json_dec;

/// 官方 `userFillsByTime` 单页上限。
pub(crate) const FILLS_PAGE_LIMIT: usize = 2000;
/// 官方仅保留最近 10000 条成交：满页分页累计达此上限仍无法保证完整。
pub(crate) const FILLS_TOTAL_LIMIT: usize = 10_000;
/// 分页硬上限（10000 / 2000 = 5 页）。
pub(crate) const FILLS_MAX_PAGES: usize = FILLS_TOTAL_LIMIT / FILLS_PAGE_LIMIT;

/// 单笔成交（仅保留聚合/分页需要的字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fill {
    pub oid: u64,
    pub px: Decimal,
    pub sz: Decimal,
    /// 成交唯一 ID（官方字段 `tid`）；缺失时不参与去重。
    pub tid: Option<String>,
    /// 成交时间（毫秒，官方字段 `time`）；缺失时无法参与时间分页。
    pub time: Option<i64>,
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

fn json_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(_) => v
            .as_i64()
            .or_else(|| v.as_u64().and_then(|n| i64::try_from(n).ok()))
            .or_else(|| v.to_string().parse().ok()),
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

/// 交易所 `oid` 字段（数字或字符串）→ 规范化十进制字符串。
/// 供 `OrderState.exchange_order_id` 统一口径，避免字符串型 oid 带引号。
pub(crate) fn oid_string(v: &Value) -> Option<String> {
    match v {
        Value::Number(_) => json_u64(v).map(|n| n.to_string()),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else if let Ok(n) = trimmed.parse::<u64>() {
                Some(n.to_string())
            } else {
                Some(trimmed.to_string())
            }
        }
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
                time: row.get("time").and_then(json_i64),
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

/// 单页成交的 `time` 排序方向（文档未承诺排序，按实际时间单调性判定）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FillOrder {
    Ascending,
    Descending,
}

/// 判定一页成交的排序方向：全部 `time` 存在且单调递增/递减。
/// 缺失时间、混合乱序或全部同一时间（无法安全推进时间窗）→ None。
pub(crate) fn fill_page_order(fills: &[Fill]) -> Option<FillOrder> {
    if fills.is_empty() {
        return None;
    }
    let mut ascending = true;
    let mut descending = true;
    let mut prev: Option<i64> = None;
    for fill in fills {
        let t = fill.time?;
        if let Some(p) = prev {
            if t < p {
                ascending = false;
            }
            if t > p {
                descending = false;
            }
        }
        prev = Some(t);
    }
    match (ascending, descending) {
        (true, false) => Some(FillOrder::Ascending),
        (false, true) => Some(FillOrder::Descending),
        // 全相同时间无法区分方向/无法保证截断边界不丢成交。
        _ => None,
    }
}

/// 由满页（2000 条）计算下一页请求时间窗（闭区间、边界重叠、靠 `tid` 去重）。
/// 返回 None 表示无法安全推进（如时间倒退/越界）。
pub(crate) fn next_fill_window(
    order: FillOrder,
    page: &[Fill],
    start_ms: i64,
    end_ms: Option<i64>,
) -> Option<(i64, Option<i64>)> {
    let first = page.first()?.time?;
    let last = page.last()?.time?;
    match order {
        // 升序：当前页最后时间是新下界；重叠边界防止同一毫秒组被截断。
        FillOrder::Ascending => {
            if last < start_ms || end_ms.is_some_and(|e| last > e) {
                None
            } else {
                Some((last, end_ms))
            }
        }
        // 降序：当前页最后时间是最旧时间，作为新上界；重叠边界靠 tid 去重。
        FillOrder::Descending => {
            if last < start_ms || (end_ms == Some(last) && first == last) {
                None
            } else {
                Some((start_ms, Some(last)))
            }
        }
    }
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
            {"coin":"BTC","oid":123,"px":"82950","sz":"0.001","tid":9001,"time":1700000000001i64},
            {"coin":"BTC","oid":"124","px":"82960.5","sz":"0.002","tid":"9002","time":"1700000000002"},
            {"coin":"BTC","oid":125,"px":"0","sz":"0.001","tid":9003,"time":3},
            {"coin":"BTC","oid":126,"px":"82970","sz":"-1","tid":9004,"time":4},
            {"coin":"BTC","oid":"bad","px":"82970","sz":"0.001","time":5},
            {"coin":"BTC","px":"82970","sz":"0.001","time":6},
            {"coin":"BTC","oid":127,"sz":"0.001","time":7},
            {"coin":"BTC","oid":128,"px":"82970","sz":"0.001","tid":9008}
        ]);
        let fills = parse_user_fills(&raw);
        assert_eq!(fills.len(), 3);
        assert_eq!(fills[0].oid, 123);
        assert_eq!(fills[0].px, dec("82950"));
        assert_eq!(fills[0].sz, dec("0.001"));
        assert_eq!(fills[0].tid.as_deref(), Some("9001"));
        assert_eq!(fills[0].time, Some(1_700_000_000_001));
        assert_eq!(fills[1].oid, 124);
        assert_eq!(fills[1].px, dec("82960.5"));
        assert_eq!(fills[1].tid.as_deref(), Some("9002"));
        assert_eq!(fills[1].time, Some(1_700_000_000_002));
        // 缺 time 的成交仍可参与单页聚合，但 time 为 None。
        assert_eq!(fills[2].oid, 128);
        assert_eq!(fills[2].time, None);
        // 非数组响应（错误对象/Null）不崩溃、返回空。
        assert!(parse_user_fills(&json!({"error":"bad"})).is_empty());
    }

    #[test]
    fn aggregate_fill_price_weights_multiple_fills_by_oid() {
        let raw = json!([
            {"oid":123,"px":"82950","sz":"0.001","tid":1,"time":1},
            {"oid":123,"px":"82960","sz":"0.001","tid":2,"time":2},
            {"oid":999,"px":"90000","sz":"5","tid":3,"time":3}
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
            {"oid":123,"px":"82950","sz":"0.001","tid":1,"time":1},
            {"oid":123,"px":"82950","sz":"0.001","tid":1,"time":1},
            {"oid":123,"px":"83000","sz":"0.001","tid":2,"time":2}
        ]);
        let fills = parse_user_fills(&raw);
        let agg = aggregate_fill_price(&fills, 123).expect("should aggregate");
        // 重复 tid 只计一次：(82950×0.001 + 83000×0.001) / 0.002 = 82975。
        assert_eq!(agg.avg_price, dec("82975"));
        assert_eq!(agg.quantity, dec("0.002"));
    }

    #[test]
    fn aggregate_fill_price_returns_none_for_unknown_oid_or_zero_qty() {
        let raw = json!([{"oid":1,"px":"100","sz":"10","tid":1,"time":1}]);
        let fills = parse_user_fills(&raw);
        assert!(aggregate_fill_price(&fills, 2).is_none());
        assert!(aggregate_fill_price(&[], 1).is_none());
    }

    #[test]
    fn oid_string_normalizes_numbers_and_strings() {
        assert_eq!(oid_string(&json!(456)), Some("456".to_string()));
        assert_eq!(oid_string(&json!("456")), Some("456".to_string()));
        assert_eq!(oid_string(&json!(" 00456 ")), Some("456".to_string()));
        assert_eq!(oid_string(&json!("abc")), Some("abc".to_string()));
        assert_eq!(oid_string(&json!("")), None);
        assert_eq!(oid_string(&json!(null)), None);
    }

    fn fill(time: Option<i64>) -> Fill {
        Fill {
            oid: 1,
            px: dec("100"),
            sz: dec("1"),
            tid: Some("t".into()),
            time,
        }
    }

    #[test]
    fn fill_page_order_detects_direction_and_rejects_ambiguous() {
        assert_eq!(
            fill_page_order(&[fill(Some(1)), fill(Some(1)), fill(Some(2))]),
            Some(FillOrder::Ascending)
        );
        assert_eq!(
            fill_page_order(&[fill(Some(3)), fill(Some(2)), fill(Some(2))]),
            Some(FillOrder::Descending)
        );
        // 全相同时间、乱序、缺时间、空页均无法安全分页。
        assert_eq!(fill_page_order(&[fill(Some(5)), fill(Some(5))]), None);
        assert_eq!(
            fill_page_order(&[fill(Some(1)), fill(Some(3)), fill(Some(2))]),
            None
        );
        assert_eq!(fill_page_order(&[fill(Some(1)), fill(None)]), None);
        assert_eq!(fill_page_order(&[]), None);
    }

    #[test]
    fn next_fill_window_overlaps_boundary_for_both_directions() {
        let asc = [fill(Some(100)), fill(Some(150))];
        assert_eq!(
            next_fill_window(FillOrder::Ascending, &asc, 100, None),
            Some((150, None))
        );
        let desc = [fill(Some(150)), fill(Some(100))];
        assert_eq!(
            next_fill_window(FillOrder::Descending, &desc, 1, None),
            Some((1, Some(100)))
        );
        // 越界/无法推进返回 None。
        assert_eq!(
            next_fill_window(FillOrder::Ascending, &asc, 200, None),
            None
        );
        assert_eq!(
            next_fill_window(FillOrder::Descending, &desc, 120, None),
            None
        );
    }
}
