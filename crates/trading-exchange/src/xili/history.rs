//! Xili 模拟所历史 K线：经 mock REST `/klines` 读 Bar CSV，供缺口回补/手动补区间。

use async_trait::async_trait;
use reqwest::Client;

use crate::market::{HistoricalKlines, Kline, KlineInterval};

use super::market::BarMsg;

/// 绑定一个 xili 端点的历史取数实现（provider 级单例）。
pub struct XiliHistorical {
    venue: String,
    base_url: String,
    http: Client,
}

impl XiliHistorical {
    pub fn new(venue: impl Into<String>, base_url: impl Into<String>, http: Client) -> Self {
        Self {
            venue: venue.into(),
            base_url: base_url.into(),
            http,
        }
    }
}

#[async_trait]
impl HistoricalKlines for XiliHistorical {
    async fn fetch_klines(
        &self,
        symbol: &str,
        interval: KlineInterval,
        start_ms: i64,
        end_ms: i64,
    ) -> anyhow::Result<Vec<Kline>> {
        if interval != KlineInterval::M1 {
            anyhow::bail!("xili mock 仅支持 1m 历史 K线，实际 {:?}", interval);
        }
        if end_ms <= start_ms {
            return Ok(Vec::new());
        }
        let url = format!(
            "{}/klines?symbol={}&start_ms={}&end_ms={}",
            self.base_url.trim_end_matches('/'),
            symbol,
            start_ms,
            end_ms
        );
        let resp = self.http.get(&url).send().await?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            anyhow::bail!("xili mock klines HTTP {status}: {text}");
        }
        let rows: Vec<BarMsg> = serde_json::from_str(&text)
            .map_err(|e| anyhow::anyhow!("解析 xili mock klines 失败: {e}; body={text}"))?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.into_kline(&self.venue))
            .filter(|bar| bar.start_ms >= start_ms && bar.start_ms < end_ms)
            .collect())
    }
}
