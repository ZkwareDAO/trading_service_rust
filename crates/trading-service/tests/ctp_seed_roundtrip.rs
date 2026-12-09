//! CTP 规格种子 CSV round-trip：`refresh-specs` 写出的 `latest/instruments.csv`
//! 必须能在重启后由 `InstrumentDir` 冷启动加载（含期货与期权）。
//!
//! 修复前 writer 落盘 CTP ASCII `49/50`，loader 只认 `"1"/"2"` → 静默加载 0 条。
#![cfg(feature = "ctp")]

use trading_exchange::ctp::instrument_dir::{InstrumentDir, PRODUCT_FUTURES, PRODUCT_OPTIONS};
use trading_store::ctp_specs::{CtpSpecsStore, InstrumentSpecRow};

/// 一条合成为在交易合约的规格行（product_class 保留 CTP ASCII 口径）。
fn row(instrument_id: &str, product_id: &str, product_class: u8) -> InstrumentSpecRow {
    InstrumentSpecRow {
        instrument_id: instrument_id.into(),
        exchange_id: "SHFE".into(),
        product_id: product_id.into(),
        instrument_name: instrument_id.into(),
        product_class,
        volume_multiple: 10,
        price_tick: 1.0,
        min_limit_volume: 1,
        max_limit_volume: 500,
        min_market_volume: 1,
        max_market_volume: 60,
        long_margin_ratio: 0.1,
        short_margin_ratio: 0.1,
        is_trading: true,
        open_date: "20251118".into(),
        expire_date: "20261116".into(),
    }
}

#[test]
fn seed_csv_written_by_refresh_specs_loads_back_after_restart() {
    // Arrange：模拟 refresh-specs 落盘（期货 + 期权，ASCII 49/50）。
    let dir = tempfile::tempdir().unwrap();
    let store = CtpSpecsStore::new(dir.path().to_path_buf());
    store
        .save_instruments(
            "2026-12-08",
            &[
                row("rb2705", "rb", PRODUCT_FUTURES),
                row("rb2705C3600", "rb_o", PRODUCT_OPTIONS),
            ],
        )
        .expect("save specs");
    let seed = store.latest_instrument_path().expect("latest seed path");

    // Act：模拟重启冷启动从种子加载。
    let loaded = InstrumentDir::new();
    let n = loaded
        .load_from_csv(std::fs::File::open(seed).expect("open seed"))
        .expect("load seed");

    // Assert：两条都进表，类型/乘数/交易所与原行一致。
    assert_eq!(n, 2, "期货与期权都应加载（不得静默 0 条）");
    assert_eq!(loaded.product_class("rb2705"), Some(PRODUCT_FUTURES));
    assert!(loaded.is_option("rb2705C3600"));
    assert_eq!(loaded.multiple("rb2705"), 10);
    assert_eq!(loaded.exchange("rb2705").as_deref(), Some("SHFE"));
}
