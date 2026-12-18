//! Polymarket 报文 → 统一模型的纯映射（零网络）。
//!
//! 覆盖四处：REST 查单（`GET /data/order/{id}`）、用户 WS 订单帧
//! （`event_type:"order"`）、公开持仓 API（`data-api /v2/positions`）、
//! CLOB 余额/授权查询（`GET /balance-allowance`）。
//! 状态归一口径与既有所一致：挂单初始统一 `New`，终态由回报推进。
//!
//! 客户单号补全：交易所回报只有服务端 order id，适配器以查询侧注入的
//! `client_order_id`（内存 oid↔cloid 映射命中结果）填充 [`OrderState`]，
//! 映射未命中时保持 None（宿主侧只影响该条回报的路由，收敛由
//! REST 查单/仓位对账兜底，见 venue 模块头）。

use rust_decimal::Decimal;
use serde_json::Value;
use trading_models::{InstrumentType, OrderStatus};

use crate::api::{BalanceInfo, OrderPositionSide, OrderState, PositionInfo};

/// REST 与 WS 共用的订单状态串 → 统一 [`OrderStatus`] 基表。
///
/// 注意 `MATCHED` 只是「已撮合」，可能仅部分成交（FAK 市价单剩余量随后被撤）：
/// 调用方须再用 `size_matched < original_size` 细化为 Partial（见 [`map_order`]）。
pub(crate) fn map_order_status(raw: &str) -> OrderStatus {
    match raw.trim().to_ascii_uppercase().as_str() {
        "LIVE" | "DELAYED" | "UNMATCHED" => OrderStatus::New,
        "MATCHED" | "MINED" | "CONFIRMED" => OrderStatus::Filled,
        "CANCELED" | "CANCELLED" | "EXPIRED" => OrderStatus::Canceled,
        "REJECTED" | "FAILED" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

/// 查单/成交回报里的价格等字段：字符串或数字 → Decimal。
fn json_dec(v: Option<&Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        Value::String(s) => s.parse().ok(),
        Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

/// 订单对象 JSON（REST wire 蛇形 / WS 帧键名混用，两种都读）→ [`OrderState`]。
///
/// `client_order_id` 由调用方从映射注入（交易所不回传）。价格字段在
/// 二元市场即委托价；REST 无成交均价（文档 size_matched 口径），WS 同——
/// 与 Hyperliquid 同法用委托价近似，保证 filled_price 非零可驱动重算。
pub(crate) fn map_order(
    v: &Value,
    instrument_hint: &str,
    client_order_id: Option<String>,
) -> OrderState {
    let get = |k: &str| v.get(k);
    let instrument = get("asset_id")
        .or_else(|| get("assetId"))
        .and_then(|x| x.as_str())
        .unwrap_or(instrument_hint)
        .to_string();
    let status = map_order_status(get("status").and_then(|x| x.as_str()).unwrap_or(
        // WS 订单帧没有独立订单 status 时的退化：orderEventType=CANCELLATION 视作撤。
        if get("orderEventType").and_then(|x| x.as_str()) == Some("CANCELLATION")
            || get("type").and_then(|x| x.as_str()) == Some("CANCELLATION")
        {
            "CANCELED"
        } else {
            ""
        },
    ));
    let price = json_dec(get("price"));
    let filled =
        json_dec(get("size_matched").or_else(|| get("sizeMatched"))).unwrap_or(Decimal::ZERO);
    // MATCHED 细化：成交量 < 委托量时为部分成交（余量由后续 CANCELLATION 终态收敛）。
    let status = match status {
        OrderStatus::Filled => {
            let orig = json_dec(get("original_size").or_else(|| get("originalSize")));
            match orig {
                Some(o) if filled < o => OrderStatus::Partial,
                _ => OrderStatus::Filled,
            }
        }
        other => other,
    };
    OrderState {
        client_order_id,
        exchange_order_id: get("id").and_then(|x| x.as_str()).map(str::to_string),
        instrument,
        status,
        filled_quantity: filled,
        average_price: price,
        position_side: OrderPositionSide::Both,
        venue_extra: None,
    }
}

/// `/v2/positions` 行 → [`PositionInfo`]（份额+USDC 成本口径）。
///
/// 只多不空：`signed_quantity` 恒正（=current_size）；0 量行过滤。
/// 保证金=入场成本 `entry_cost_usdc`（USDC 成本口径的占用资金，ROI 分母同源）。
pub(crate) fn map_position(row: &Value) -> Option<PositionInfo> {
    let instrument = row
        .get("token_id")
        .or_else(|| row.get("assetId"))
        .and_then(|x| x.as_str())?
        .to_string();
    let size = json_dec(row.get("current_size").or_else(|| row.get("currentSize")))?;
    if size <= Decimal::ZERO {
        return None;
    }
    Some(PositionInfo {
        instrument,
        instrument_type: InstrumentType::Spot,
        position_side: OrderPositionSide::Both,
        signed_quantity: size,
        entry_price: json_dec(row.get("avg_price").or_else(|| row.get("avgPrice")))
            .unwrap_or(Decimal::ZERO),
        mark_price: json_dec(row.get("current_price").or_else(|| row.get("currentPrice"))),
        unrealized_pnl: json_dec(
            row.get("unrealized_pnl")
                .or_else(|| row.get("unrealizedPnl")),
        ),
        // 现货式持仓无杠杆：1 倍（引擎 ROI=成本口径收益率）。
        leverage: Some(1),
        // 份额无合约乘数概念（与 binance 现货同口径 None）。
        multiplier: None,
        notional: json_dec(row.get("current_value").or_else(|| row.get("currentValue"))),
        margin: json_dec(
            row.get("entry_cost_usdc")
                .or_else(|| row.get("entryCostUsdc")),
        ),
        update_ms: None,
    })
}

/// 解析 `/v2/positions` 信封（`{data:[...], pagination:{next_cursor}}`）→ 行列表。
/// 非信封（裸数组）也接受，向前兼容。
pub(crate) fn parse_positions_body(v: &Value) -> Vec<PositionInfo> {
    parse_position_rows(v)
        .into_iter()
        .map(|(position, _)| position)
        .collect()
}

fn normalize_condition_id(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("0x") || trimmed.starts_with("0X") {
        trimmed.to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

/// 同 [`parse_positions_body`]，额外保留通知聚合所需的 condition_id。
pub(crate) fn parse_position_rows(v: &Value) -> Vec<(PositionInfo, Option<String>)> {
    let rows = v
        .get("data")
        .and_then(|x| x.as_array())
        .or_else(|| v.as_array())
        .cloned()
        .unwrap_or_default();
    rows.iter()
        .filter_map(|row| {
            let position = map_position(row)?;
            let condition_id = row
                .get("condition_id")
                .or_else(|| row.get("conditionId"))
                .and_then(|x| x.as_str())
                .map(normalize_condition_id)
                .filter(|value| !value.is_empty());
            Some((position, condition_id))
        })
        .collect()
}

/// 分页游标：`pagination.next_cursor`（无/空 → None）。
pub(crate) fn next_cursor(v: &Value) -> Option<String> {
    v.get("pagination")
        .and_then(|p| p.get("next_cursor"))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// `/balance-allowance` 应答 → 统一余额（USDC 抵押品余额）。
///
/// 官方 `BalanceAllowanceResponseSchema`：`{ allowances: {...}, balance: string }`；
/// `balance` 是 USDC 6 位小数基础单位整数字符串（与下单金额标度同源，SDK
/// `E6BigIntStringToDecimalStringSchema` 以 `/1_000_000` 转 Decimal）。
/// 口径（组长裁定方案 a）：`equity = available = balance`，均为账户级 USDC 抵押余额；
/// `available` 不含各 spender 的 `allowances`，allowance 校验留给下单前置/交易端。
/// 缺失/非法显式报错，绝不返回 0 余额冒充空账户（接口文档失败语义）。
pub(crate) fn map_balance_allowance(v: &Value) -> anyhow::Result<BalanceInfo> {
    let raw = v
        .get("balance")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("polymarket 余额应答缺字段 balance"))?;
    if !raw.bytes().all(|b| b.is_ascii_digit()) {
        anyhow::bail!("polymarket 余额字段非法（应为基础单位整数字符串）：`{raw}`");
    }
    let base: Decimal = raw
        .parse()
        .map_err(|e| anyhow::anyhow!("polymarket 余额字段解析失败：{e}"))?;
    let amount = base / Decimal::from(1_000_000u64);
    Ok(BalanceInfo {
        currency: "USDC".to_string(),
        equity: amount,
        available: amount,
        margin_used: None,
        unrealized_pnl: None,
        update_ms: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_matrix() {
        assert_eq!(map_order_status("LIVE"), OrderStatus::New);
        assert_eq!(map_order_status("delayed"), OrderStatus::New);
        assert_eq!(map_order_status("UNMATCHED"), OrderStatus::New);
        assert_eq!(map_order_status("MATCHED"), OrderStatus::Filled);
        assert_eq!(map_order_status("canceled"), OrderStatus::Canceled);
        assert_eq!(map_order_status("EXPIRED"), OrderStatus::Canceled);
        assert_eq!(map_order_status("weird"), OrderStatus::Unknown);
    }

    #[test]
    fn maps_rest_order_wire() {
        // 文档 /data/order 示例形态（蛇形键）。
        let v = serde_json::json!({
            "id": "0xff354cd7ca7539dfa9c28d90943ab5779a4eac34b9b37a757d7b32bdfb11790b",
            "market": "0x747dc809fb79e1b05be09c42d6179459a58de2ef3e40f02484a4e1260f741f75",
            "asset_id": "107505882767731489358349912513945399560393482969656700824895970500493757150417",
            "side": "BUY",
            "price": "0.52",
            "original_size": "10",
            "size_matched": "3.5",
            "order_type": "GTC",
            "status": "LIVE"
        });
        let s = map_order(&v, "hint", Some("0xcid".into()));
        assert_eq!(s.exchange_order_id.unwrap().len(), 66);
        assert_eq!(s.client_order_id.as_deref(), Some("0xcid"));
        assert_eq!(
            s.instrument,
            "107505882767731489358349912513945399560393482969656700824895970500493757150417"
        );
        assert_eq!(s.status, OrderStatus::New);
        assert_eq!(s.filled_quantity, dec("3.5"));
        assert_eq!(s.average_price, Some(dec("0.52")));
    }

    #[test]
    fn matched_partial_fill_refines_to_partial() {
        // FAK 市价单：MATCHED 但 size_matched < original_size → Partial。
        let v = serde_json::json!({
            "id": "0xa", "asset_id": "1", "price": "0.5", "status": "MATCHED",
            "original_size": "10", "size_matched": "4"
        });
        assert_eq!(map_order(&v, "1", None).status, OrderStatus::Partial);
        // 全量 matched → Filled。
        let v = serde_json::json!({
            "id": "0xa", "asset_id": "1", "price": "0.5", "status": "MATCHED",
            "original_size": "10", "size_matched": "10"
        });
        assert_eq!(map_order(&v, "1", None).status, OrderStatus::Filled);
        // 缺 original_size（WS 帧）→ 保守 Filled 不细化。
        let v = serde_json::json!({"id": "0xa", "asset_id": "1", "status": "MATCHED"});
        assert_eq!(map_order(&v, "1", None).status, OrderStatus::Filled);
    }

    #[test]
    fn maps_ws_order_frame_cancellation() {
        // WS 帧：type=CANCELLATION、无 status → 撤单终态。
        let v = serde_json::json!({
            "event_type": "order", "id": "0xoid", "asset_id": "999",
            "side": "SELL", "price": "0.4", "size_matched": "0", "type": "CANCELLATION"
        });
        let s = map_order(&v, "999", None);
        assert_eq!(s.status, OrderStatus::Canceled);
        assert_eq!(s.client_order_id, None);
    }

    #[test]
    fn maps_position_rows_and_filters_zero() {
        let body = serde_json::json!({
            "data": [
                {
                    "token_id": "1075", "condition_id": "0x747",
                    "current_size": 125.5, "avg_price": 0.42, "entry_cost_usdc": 52.71,
                    "current_price": 0.49, "current_value": 61.5, "unrealized_pnl": 8.79,
                    "status": "OPEN"
                },
                {"token_id": "0", "current_size": 0}
            ],
            "pagination": {"limit": 500, "has_more": false, "next_cursor": ""}
        });
        let rows = parse_positions_body(&body);
        assert_eq!(rows.len(), 1, "0 量行必须过滤");
        let p = &rows[0];
        assert_eq!(p.instrument, "1075");
        assert_eq!(p.instrument_type, InstrumentType::Spot);
        assert_eq!(p.signed_quantity, dec("125.5"));
        assert_eq!(p.entry_price, dec("0.42"));
        assert_eq!(p.mark_price, Some(dec("0.49")));
        assert_eq!(p.notional, Some(dec("61.5")));
        assert_eq!(p.margin, Some(dec("52.71")));
        assert_eq!(p.leverage, Some(1));
        assert_eq!(next_cursor(&body), None, "空游标视为无下一页");
    }

    #[test]
    fn position_rows_keep_condition_id_after_zero_filter() {
        let body = serde_json::json!({
            "data": [
                {"token_id": "yes", "condition_id": " 0xAbC ", "current_size": "2", "unrealized_pnl": "1.25"},
                {"token_id": "no", "condition_id": "0xABC", "current_size": "1", "unrealized_pnl": null},
                {"token_id": "blank", "condition_id": "   ", "current_size": "1"},
                {"token_id": "zero", "condition_id": "0xmarket", "current_size": "0"}
            ]
        });

        let rows = parse_position_rows(&body);

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].0.instrument, "yes");
        assert_eq!(rows[0].1.as_deref(), Some("0xabc"));
        assert_eq!(rows[1].0.instrument, "no");
        assert_eq!(rows[1].1.as_deref(), Some("0xabc"));
        assert_eq!(rows[2].0.instrument, "blank");
        assert_eq!(rows[2].1, None);
        let infos = parse_positions_body(&body);
        assert_eq!(infos.len(), 3, "原 PositionInfo 解析与 0 量过滤保持不变");
    }

    #[test]
    fn cursor_roundtrip() {
        let body = serde_json::json!({"data": [], "pagination": {"next_cursor": "eyJx"}});
        assert_eq!(next_cursor(&body).as_deref(), Some("eyJx"));
        // 裸数组兼容。
        let bare = serde_json::json!([{"token_id": "7", "current_size": "1"}]);
        assert_eq!(parse_positions_body(&bare).len(), 1);
    }

    #[test]
    fn maps_balance_allowance_base_units_to_usdc() {
        let v = serde_json::json!({
            "balance": "1234567",
            "allowances": {"0xabc": "1234567"}
        });
        let b = map_balance_allowance(&v).expect("balance");
        assert_eq!(b.currency, "USDC");
        assert_eq!(b.equity, dec("1.234567"));
        assert_eq!(b.available, dec("1.234567"));
        assert_eq!(b.margin_used, None);
        assert_eq!(b.unrealized_pnl, None);
        assert_eq!(b.update_ms, None);
    }

    #[test]
    fn balance_allowance_rejects_missing_or_invalid_balance() {
        for v in [
            serde_json::json!({"allowances": {}}),
            serde_json::json!({"balance": ""}),
            serde_json::json!({"balance": "12.34"}),
            serde_json::json!({"balance": "-1"}),
            serde_json::json!({"balance": "abc"}),
        ] {
            assert!(
                map_balance_allowance(&v).is_err(),
                "非法余额应答必须报错：{v}"
            );
        }
    }

    fn dec(s: &str) -> Decimal {
        s.parse().unwrap()
    }
}
