//! Polymarket `GET /book` 响应 → 统一 [`OrderRule`] 的纯解析（零网络）。
//!
//! 规格来源即盘口接口（官方文档 place-orders 工作流第 1 步）：响应携带
//! `tick_size`、`min_order_size`、`neg_risk`、（V2 市场）`version:"v2"`。
//! 逐标的懒加载（deribit 先例：全量市场数万个，整表同步无意义），由
//! services 的规则预热循环与 venue 下单前置共同触发。
//!
//! 签名域选择（文档 Create the Order Typed Data 表）：
//! | 市场 | domain version | verifyingContract |
//! | --- | --- | --- |
//! | Protocol V2 | `"3"` | `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa` |
//! | CTF 标准 | `"2"` | `0xE111180000d2663C0091e4f400237545B87B996B` |
//! | CTF 负风险 | `"2"` | `0xe2222d279d744050d28e00520010520000310F59` |
//! 三者以 `domain_version`/`exchange_address` 存进规则行 extra，下单签名直接取用。

use rust_decimal::Decimal;
use serde_json::Value;
use trading_models::{InstrumentType, OrderRule, QtyUnit};

/// 交易所规范名与规则来源标识。
pub(crate) const EXCHANGE: &str = "polymarket";
const SOURCE: &str = "polymarket:book";

/// V2 / CTF 标准 / CTF 负风险三类签约域的固定常量。
const V2_CONTRACT: &str = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";
/// CTF 标准交易所地址（规则行缺 extra 时的保守回退，venue 测试引用）。
pub(crate) const EXCHANGE_CTF_CONTRACT: &str = "0xE111180000d2663C0091e4f400237545B87B996B";
const CTF_NEG_RISK_CONTRACT: &str = "0xe2222d279d744050d28e00520010520000310F59";

/// 从 `GET /book` JSON 解析出规则行；`symbol` 为请求的 token id。
///
/// 价格 tick=market 当前 tick_size；数量步长恒 0.01（Size decimals=2）、
/// 最小单量=min_order_size；价格区间 [tick, 1-tick]；报价/结算币 USDC
/// （文档口径 pUSD 锚定 1:1）。
pub(crate) fn parse_book(symbol: &str, v: &Value, fetched_at_ms: i64) -> anyhow::Result<OrderRule> {
    let tick = json_dec(v.get("tick_size"))
        .ok_or_else(|| anyhow::anyhow!("polymarket book 缺 tick_size：symbol={symbol}"))?;
    let min_size = json_dec(v.get("min_order_size")).unwrap_or(Decimal::ONE);
    let neg_risk = v.get("neg_risk").and_then(|x| x.as_bool()).unwrap_or(false);
    let is_v2 = v.get("version").and_then(|x| x.as_str()) == Some("v2");
    let (domain_version, contract) = if is_v2 {
        ("3", V2_CONTRACT)
    } else if neg_risk {
        ("2", CTF_NEG_RISK_CONTRACT)
    } else {
        ("2", EXCHANGE_CTF_CONTRACT)
    };

    let mut row = OrderRule::new(
        EXCHANGE,
        symbol,
        InstrumentType::Spot,
        QtyUnit::Base,
        Decimal::ONE,
        "USDC",
        "USDC",
        crate::polymarket::pricing::size_step(),
        SOURCE,
        fetched_at_ms,
    );
    row.price_tick = Some(tick);
    row.price_min = Some(tick);
    row.price_max = Some(Decimal::ONE - tick);
    row.qty_min = Some(min_size);
    row.extra
        .insert("neg_risk".into(), (neg_risk as u8).to_string());
    row.extra
        .insert("domain_version".into(), domain_version.to_string());
    row.extra
        .insert("exchange_address".into(), contract.to_string());
    Ok(row)
}

/// JSON 值（字符串或数字）→ Decimal；非法 None。
fn json_dec(v: Option<&Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        Value::String(s) => s.parse().ok(),
        Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ctf_standard_book() {
        let v = serde_json::json!({
            "market": "0x747dc809fb79e1b05be09c42d6179459a58de2ef3e40f02484a4e1260f741f75",
            "asset_id": "107505882767731489358349912513945399560393482969656700824895970500493757150417",
            "bids": [{"price": "0.08", "size": "33343.4"}],
            "asks": [{"price": "0.09", "size": "218442.27"}],
            "min_order_size": "5",
            "tick_size": "0.01",
            "neg_risk": false,
            "last_trade_price": "0.090"
        });
        let row = parse_book(
            "107505882767731489358349912513945399560393482969656700824895970500493757150417",
            &v,
            1_000,
        )
        .unwrap();
        assert_eq!(row.exchange, "polymarket");
        assert_eq!(row.instrument_type, InstrumentType::Spot);
        assert_eq!(row.price_tick, Some(dec("0.01")));
        assert_eq!(row.price_min, Some(dec("0.01")));
        assert_eq!(row.price_max, Some(dec("0.99")));
        assert_eq!(row.qty_step, dec("0.01"));
        assert_eq!(row.qty_min, Some(dec("5")));
        assert_eq!(row.quote_currency, "USDC");
        assert_eq!(row.settle_currency, "USDC");
        assert_eq!(
            row.extra.get("domain_version").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            row.extra.get("exchange_address").map(String::as_str),
            Some(EXCHANGE_CTF_CONTRACT)
        );
        assert_eq!(row.source, SOURCE);
    }

    #[test]
    fn parses_v2_and_neg_risk_domains() {
        let v2 = serde_json::json!({"tick_size": "0.001", "min_order_size": 5, "version": "v2"});
        let row = parse_book("tok", &v2, 0).unwrap();
        assert_eq!(row.extra.get("domain_version"), Some(&"3".to_string()));
        assert_eq!(
            row.extra.get("exchange_address"),
            Some(&V2_CONTRACT.to_string())
        );

        let neg = serde_json::json!({"tick_size": "0.01", "neg_risk": true});
        let row = parse_book("tok", &neg, 0).unwrap();
        assert_eq!(row.extra.get("domain_version"), Some(&"2".to_string()));
        assert_eq!(
            row.extra.get("exchange_address"),
            Some(&CTF_NEG_RISK_CONTRACT.to_string())
        );
    }

    #[test]
    fn missing_tick_size_is_error_and_min_defaults_one() {
        let v = serde_json::json!({"neg_risk": false});
        assert!(parse_book("tok", &v, 0).is_err());
        // 缺 min_order_size：默认 1（保守下限，不挡单）。
        let v = serde_json::json!({"tick_size": "0.01"});
        let row = parse_book("tok", &v, 0).unwrap();
        assert_eq!(row.qty_min, Some(Decimal::ONE));
    }

    fn dec(s: &str) -> Decimal {
        s.parse().unwrap()
    }
}
