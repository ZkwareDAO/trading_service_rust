//! CTP 期权链只读数据源：合约目录（`InstrumentDir`）+ 期权行情表（`OptionQuoteTable`）。
//!
//! 只读零下单：只读取已预热的合约静态元数据与行情线程写入的最新快照，不触发任何
//! 交易请求。目录未预热返回 [`OptionChainError::DirectoryNotReady`]；无 tick 的合约
//! 行情字段保持 `None`（序列化为 null），不编造报价。

use std::sync::Arc;

use rust_decimal::Decimal;
use trading_core::option::OptionQuoteTable;
use trading_core::protocol::OptionChainEntry;

use crate::ctp::instrument_dir::InstrumentDir;
use crate::option_chain::{OptionChainError, OptionChainSource};

/// CTP 期权链数据源（廉价克隆共享目录与行情表）。
#[derive(Clone)]
pub struct CtpOptionChainSource {
    dir: Arc<InstrumentDir>,
    quotes: Arc<OptionQuoteTable>,
}

impl CtpOptionChainSource {
    pub fn new(dir: Arc<InstrumentDir>, quotes: Arc<OptionQuoteTable>) -> Self {
        Self { dir, quotes }
    }
}

/// CTP `OptionsType` 字符 → 协议口径 `call`/`put`（未知返回 None，不猜）。
fn option_type_wire(raw: u8) -> Option<String> {
    match raw {
        b'1' => Some("call".to_string()),
        b'2' => Some("put".to_string()),
        _ => None,
    }
}

/// 正有限 f64 → Decimal（缺失/非正/非有限返回 None）。
fn positive_decimal(v: f64) -> Option<Decimal> {
    if v.is_finite() && v > 0.0 {
        Decimal::try_from(v).ok()
    } else {
        None
    }
}

impl OptionChainSource for CtpOptionChainSource {
    fn option_chain(&self, underlying: &str) -> Result<Vec<OptionChainEntry>, OptionChainError> {
        if self.dir.is_empty() {
            return Err(OptionChainError::DirectoryNotReady);
        }
        let underlying = underlying.trim();
        let infos = self.dir.trading_options_for(underlying);
        let entries = infos
            .into_iter()
            .map(|info| {
                let quote = self.quotes.get(&info.instrument);
                let expiry = if info.expire_date.trim().is_empty() {
                    None
                } else {
                    Some(info.expire_date.trim().to_string())
                };
                OptionChainEntry {
                    instrument: info.instrument.clone(),
                    exchange: "ctp".to_string(),
                    underlying: underlying.to_string(),
                    expiry,
                    strike: positive_decimal(info.strike_price),
                    option_type: option_type_wire(info.options_type),
                    bid_price: quote.as_ref().and_then(|q| q.bid_price),
                    bid_volume: quote.as_ref().and_then(|q| q.bid_volume),
                    ask_price: quote.as_ref().and_then(|q| q.ask_price),
                    ask_volume: quote.as_ref().and_then(|q| q.ask_volume),
                    last_price: quote.as_ref().and_then(|q| q.last_price),
                    open_interest: quote.as_ref().and_then(|q| q.open_interest),
                    update_time: quote.and_then(|q| q.update_time),
                }
            })
            .collect();
        Ok(entries)
    }

    fn option_instruments(&self, underlying: &str) -> Result<Vec<String>, OptionChainError> {
        if self.dir.is_empty() {
            return Err(OptionChainError::DirectoryNotReady);
        }
        Ok(self
            .dir
            .trading_options_for(underlying)
            .into_iter()
            .map(|i| i.instrument)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ctp::core::event::InstrumentInfo;
    use crate::ctp::instrument_dir::PRODUCT_OPTIONS;
    use trading_core::option::OptionQuote;

    fn option_info(instrument: &str, strike: f64, options_type: u8) -> InstrumentInfo {
        InstrumentInfo {
            instrument: instrument.into(),
            exchange_id: "SHFE".into(),
            product_id: "cu_o".into(),
            product_class: PRODUCT_OPTIONS,
            is_trading: true,
            strike_price: strike,
            options_type,
            expire_date: "20261124".into(),
            underlying_instr_id: "cu".into(),
            ..Default::default()
        }
    }

    #[test]
    fn directory_not_ready_returns_error() {
        let src = CtpOptionChainSource::new(
            Arc::new(InstrumentDir::new()),
            Arc::new(OptionQuoteTable::new()),
        );
        assert_eq!(
            src.option_chain("cu"),
            Err(OptionChainError::DirectoryNotReady)
        );
        assert_eq!(
            src.option_instruments("cu"),
            Err(OptionChainError::DirectoryNotReady)
        );
    }

    #[test]
    fn maps_metadata_and_quotes_with_null_when_missing() {
        let dir = Arc::new(InstrumentDir::new());
        dir.remember(option_info("cu2612C146000", 146000.0, b'1'));
        dir.remember(option_info("cu2612P146000", 146000.0, b'2'));
        let quotes = Arc::new(OptionQuoteTable::new());
        quotes.apply(
            "cu2612C146000",
            OptionQuote {
                bid_price: Some(Decimal::from(100)),
                bid_volume: Some(10),
                ask_price: Some(Decimal::from(110)),
                ask_volume: Some(5),
                last_price: Some(Decimal::from(105)),
                open_interest: Some(Decimal::from(200)),
                update_time: Some("09:30:00.500".into()),
                trading_day: Some("20261229".into()),
            },
        );
        let src = CtpOptionChainSource::new(dir, quotes);
        let chain = src.option_chain("cu").unwrap();
        assert_eq!(chain.len(), 2);
        let call = &chain[0];
        assert_eq!(call.instrument, "cu2612C146000");
        assert_eq!(call.exchange, "ctp");
        assert_eq!(call.underlying, "cu");
        assert_eq!(call.expiry.as_deref(), Some("20261124"));
        assert_eq!(call.strike, Some(Decimal::from(146000)));
        assert_eq!(call.option_type.as_deref(), Some("call"));
        assert_eq!(call.bid_price, Some(Decimal::from(100)));
        assert_eq!(call.bid_volume, Some(10));
        assert_eq!(call.update_time.as_deref(), Some("09:30:00.500"));

        let put = &chain[1];
        assert_eq!(put.option_type.as_deref(), Some("put"));
        assert_eq!(put.bid_price, None, "无 tick 字段为 null");
        assert_eq!(put.update_time, None);
        assert_eq!(
            src.option_instruments("cu").unwrap(),
            vec!["cu2612C146000".to_string(), "cu2612P146000".to_string()]
        );
    }

    #[test]
    fn missing_metadata_stays_none() {
        let dir = Arc::new(InstrumentDir::new());
        dir.remember(InstrumentInfo {
            instrument: "rb2705C3600".into(),
            exchange_id: "SHFE".into(),
            product_id: "rb_o".into(),
            product_class: PRODUCT_OPTIONS,
            is_trading: true,
            ..Default::default()
        });
        let src = CtpOptionChainSource::new(dir, Arc::new(OptionQuoteTable::new()));
        let chain = src.option_chain("rb").unwrap();
        assert_eq!(chain.len(), 1);
        assert_eq!(chain[0].expiry, None);
        assert_eq!(chain[0].strike, None);
        assert_eq!(chain[0].option_type, None);
    }
}
