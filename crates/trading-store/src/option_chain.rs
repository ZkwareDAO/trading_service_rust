//! 期权链每日快照 CSV 落盘与保留清理。
//!
//! 路径：`<data>/option-chain/YYYYMMDD/<underlying>.csv`（日期目录按北京时间自然日）。
//! 每次快照整文件覆盖：先写同目录临时文件再原子替换，避免读到半截文件；当日多次
//! 快照覆盖同一路径，仍保证每日至少一份。无行情时照写表头与空字段（null），不编造报价。
//! 写入时顺带清理早于 `today - retain_days` 的日期目录。

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use store_core::persistence::sanitize_dir_name;
use trading_core::protocol::OptionChainEntry;

/// 期权链快照根目录名（位于数据根下）。
pub const OPTION_CHAIN_DIR: &str = "option-chain";

/// 快照 CSV 表头（元素字段 + `trading_day,snapshot_time`）。
pub const OPTION_CHAIN_CSV_HEADER: &str = "instrument,exchange,underlying,expiry,strike,option_type,bid_price,bid_volume,ask_price,ask_volume,last_price,open_interest,update_time,trading_day,snapshot_time";

/// 校验日期目录名（`YYYYMMDD` 8 位数字）。
fn validate_day(day: &str) -> anyhow::Result<&str> {
    let day = day.trim();
    if day.len() != 8 || !day.chars().all(|c| c.is_ascii_digit()) {
        anyhow::bail!("期权链快照日期非法（需 YYYYMMDD）：`{day}`");
    }
    Ok(day)
}

/// 快照文件路径：`<root>/option-chain/<day>/<underlying>.csv`。
pub fn snapshot_path(root: &Path, day: &str, underlying: &str) -> anyhow::Result<PathBuf> {
    let day = validate_day(day)?;
    let underlying = underlying.trim();
    if underlying.is_empty() {
        anyhow::bail!("期权链快照标的不能为空");
    }
    let safe = sanitize_dir_name(underlying);
    Ok(root
        .join(OPTION_CHAIN_DIR)
        .join(day)
        .join(format!("{safe}.csv")))
}

/// 把一行期权链元素编码为 CSV 记录（None 写空字段，不编造）。
fn entry_record(e: &OptionChainEntry, trading_day: &str, snapshot_time: &str) -> Vec<String> {
    let opt_dec = |v: &Option<rust_decimal::Decimal>| v.map(|d| d.to_string()).unwrap_or_default();
    let opt_i64 = |v: &Option<i64>| v.map(|n| n.to_string()).unwrap_or_default();
    let opt_str = |v: &Option<String>| v.clone().unwrap_or_default();
    vec![
        e.instrument.clone(),
        e.exchange.clone(),
        e.underlying.clone(),
        opt_str(&e.expiry),
        opt_dec(&e.strike),
        opt_str(&e.option_type),
        opt_dec(&e.bid_price),
        opt_i64(&e.bid_volume),
        opt_dec(&e.ask_price),
        opt_i64(&e.ask_volume),
        opt_dec(&e.last_price),
        opt_dec(&e.open_interest),
        opt_str(&e.update_time),
        trading_day.to_string(),
        snapshot_time.to_string(),
    ]
}

/// 写一份期权链快照（临时文件 + 原子替换），返回最终路径。
pub fn write_snapshot(
    root: &Path,
    day: &str,
    underlying: &str,
    trading_day: &str,
    snapshot_time: &str,
    entries: &[OptionChainEntry],
) -> anyhow::Result<PathBuf> {
    let path = snapshot_path(root, day, underlying)?;
    let dir = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("期权链快照路径缺少父目录"))?;
    fs::create_dir_all(dir)?;
    let tmp = path.with_extension("csv.tmp");
    {
        let mut file = fs::File::create(&tmp)?;
        writeln!(file, "{OPTION_CHAIN_CSV_HEADER}")?;
        for e in entries {
            let record = entry_record(e, trading_day, snapshot_time);
            // 字段均为合约号/数字/时间，不含逗号引号；仍按 CSV 规则转义以防未来扩展。
            let line = record
                .iter()
                .map(|f| {
                    if f.contains(',') || f.contains('"') || f.contains('\n') {
                        format!("\"{}\"", f.replace('"', "\"\""))
                    } else {
                        f.clone()
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            writeln!(file, "{line}")?;
        }
        file.flush()?;
    }
    fs::rename(&tmp, &path)?;
    Ok(path)
}

/// 清理早于 `today - retain_days` 的日期目录（仅处理 `YYYYMMDD` 目录，忽略其它项）。
/// 返回删除的目录数；根目录不存在返回 0。
pub fn cleanup_old_days(root: &Path, today: &str, retain_days: u32) -> anyhow::Result<usize> {
    let today = validate_day(today)?;
    let base = root.join(OPTION_CHAIN_DIR);
    if !base.exists() {
        return Ok(0);
    }
    let today_date = chrono::NaiveDate::parse_from_str(today, "%Y%m%d")
        .map_err(|e| anyhow::anyhow!("期权链快照日期解析失败 `{today}`：{e}"))?;
    let cutoff = today_date - chrono::Duration::days(retain_days as i64);
    let mut removed = 0usize;
    for entry in fs::read_dir(&base)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.len() != 8 || !name.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let Ok(date) = chrono::NaiveDate::parse_from_str(name, "%Y%m%d") else {
            continue;
        };
        if date < cutoff {
            fs::remove_dir_all(&path)?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    fn entry(instrument: &str, with_quote: bool) -> OptionChainEntry {
        OptionChainEntry {
            instrument: instrument.into(),
            exchange: "ctp".into(),
            underlying: "rb".into(),
            expiry: Some("20261116".into()),
            strike: Some(Decimal::from(3600)),
            option_type: Some("call".into()),
            bid_price: with_quote.then(|| Decimal::from(10)),
            bid_volume: with_quote.then_some(5),
            ask_price: with_quote.then(|| Decimal::from(12)),
            ask_volume: with_quote.then_some(3),
            last_price: with_quote.then(|| Decimal::from(11)),
            open_interest: with_quote.then(|| Decimal::from(100)),
            update_time: with_quote.then(|| "09:30:00.500".to_string()),
        }
    }

    #[test]
    fn writes_header_and_rows_with_empty_null_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_snapshot(
            dir.path(),
            "20261229",
            "rb",
            "20261229",
            "2026-12-29T01:00:00+00:00",
            &[entry("rb2705C3600", true), entry("rb2705P3600", false)],
        )
        .unwrap();
        assert_eq!(
            path,
            dir.path()
                .join("option-chain")
                .join("20261229")
                .join("rb.csv")
        );
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], OPTION_CHAIN_CSV_HEADER);
        assert!(lines[1].contains("rb2705C3600,ctp,rb,20261116,3600,call,10,5,12,3,11,100,09:30:00.500,20261229,2026-12-29T01:00:00+00:00"));
        assert!(lines[2].contains(
            "rb2705P3600,ctp,rb,20261116,3600,call,,,,,,,,20261229,2026-12-29T01:00:00+00:00"
        ));
        assert!(!dir.path().join("option-chain/20261229/rb.csv.tmp").exists());
    }

    #[test]
    fn overwrites_same_day_file_atomically() {
        let dir = tempfile::tempdir().unwrap();
        write_snapshot(
            dir.path(),
            "20261229",
            "rb",
            "20261229",
            "t1",
            &[entry("rb2705C3600", true)],
        )
        .unwrap();
        write_snapshot(
            dir.path(),
            "20261229",
            "rb",
            "20261229",
            "t2",
            &[entry("rb2705P3600", true)],
        )
        .unwrap();
        let text =
            std::fs::read_to_string(dir.path().join("option-chain/20261229/rb.csv")).unwrap();
        assert!(text.contains("rb2705P3600"));
        assert!(!text.contains("rb2705C3600"));
        assert_eq!(text.lines().count(), 2);
    }

    #[test]
    fn empty_entries_still_writes_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_snapshot(dir.path(), "20261229", "cu", "20261229", "t", &[]).unwrap();
        let text = std::fs::read_to_string(path).unwrap();
        assert_eq!(text, format!("{OPTION_CHAIN_CSV_HEADER}\n"));
    }

    #[test]
    fn cleanup_removes_dirs_older_than_retain_days() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("option-chain");
        for day in ["20261101", "20261129", "20261201", "20261229"] {
            std::fs::create_dir_all(base.join(day)).unwrap();
        }
        std::fs::create_dir_all(base.join("not-a-day")).unwrap();
        // retain 30 天：2026-12-29 - 30d = 2026-11-29，早于该日才删。
        let removed = cleanup_old_days(dir.path(), "20261229", 30).unwrap();
        assert_eq!(removed, 1);
        assert!(!base.join("20261101").exists());
        assert!(base.join("20261129").exists());
        assert!(base.join("20261201").exists());
        assert!(base.join("20261229").exists());
        assert!(base.join("not-a-day").exists());
    }

    #[test]
    fn rejects_invalid_day_and_blank_underlying() {
        let dir = tempfile::tempdir().unwrap();
        assert!(write_snapshot(dir.path(), "2026-12-29", "rb", "20261229", "t", &[]).is_err());
        assert!(write_snapshot(dir.path(), "20261229", " ", "20261229", "t", &[]).is_err());
    }
}
