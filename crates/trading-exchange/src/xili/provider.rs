//! Xili 交易所套件（[`VenueProvider`] 实现，与 [`crate::binance::provider`] 平级）。
//!
//! 归属判定按端点配置的交易所名（默认含 `xili`，可经 `--exchange name=url` 覆盖/新增）；
//! 账户事件侧与真实所一致：监督器为每个活动 (xili, account) 起一条外向 WS。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use reqwest::Client;
use tokio::task::JoinHandle;

use crate::api::ExchangeApi;
use crate::market::{HistoricalKlines, MarketDataStream};
use crate::port::OrderEventSink;
use crate::provider::{VenueEndpoint, VenueProvider};
use crate::xili::history::XiliHistorical;
use crate::xili::market::{market_url, XiliMarketStream};
use crate::xili::user_stream;
use crate::xili::{with_default_endpoint, XiliExchange};

/// Xili 交易所套件：持有所属端点（含默认）、共享 HTTP client 与每端点一份行情流单例。
pub struct XiliProvider {
    endpoints: Arc<Vec<VenueEndpoint>>,
    http: Client,
    persist_bar_sink: Option<Arc<dyn crate::market::BarSink>>,
    streams: Mutex<HashMap<String, Arc<XiliMarketStream>>>,
}

impl XiliProvider {
    pub fn new(
        endpoints: Vec<VenueEndpoint>,
        http: Client,
        persist_bar_sink: Option<Arc<dyn crate::market::BarSink>>,
    ) -> Self {
        // 未显式配置 xili 时补默认端点，使开箱即用；显式配置则以配置为准。
        Self {
            endpoints: Arc::new(with_default_endpoint(endpoints)),
            http,
            persist_bar_sink,
            streams: Mutex::new(HashMap::new()),
        }
    }

    fn endpoint(&self, exchange: &str) -> Option<&VenueEndpoint> {
        self.endpoints.iter().find(|m| m.name == exchange)
    }
}

impl VenueProvider for XiliProvider {
    fn matches(&self, exchange: &str) -> bool {
        self.endpoint(exchange).is_some()
    }

    fn build_api(
        &self,
        exchange: &str,
        _instrument_type: Option<&str>,
        account: &str,
    ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
        let ep = self
            .endpoint(exchange)
            .ok_or_else(|| anyhow::anyhow!("未配置的 xili 交易所 `{exchange}`"))?;
        Ok(Arc::new(XiliExchange::new(
            ep.name.clone(),
            ep.rest_base_url.clone(),
            self.http.clone(),
            account,
        )))
    }

    /// 行情流：同一端点进程内单例；xili mock 只供合约（futures）行情。
    fn build_market_stream(
        &self,
        exchange: &str,
        instrument_type: Option<&str>,
    ) -> anyhow::Result<Arc<dyn MarketDataStream>> {
        let ep = self
            .endpoint(exchange)
            .ok_or_else(|| anyhow::anyhow!("未配置的 xili 交易所 `{exchange}`"))?;
        let itype = instrument_type.unwrap_or("futures");
        if !itype.eq_ignore_ascii_case("futures")
            && !itype.eq_ignore_ascii_case("perpetual")
            && !itype.eq_ignore_ascii_case("swap")
        {
            anyhow::bail!("xili mock 仅支持合约行情，实际 instrument_type={itype}");
        }
        let mut streams = self.streams.lock().unwrap();
        if let Some(stream) = streams.get(exchange) {
            return Ok(Arc::clone(stream) as Arc<dyn MarketDataStream>);
        }
        let stream = XiliMarketStream::new(
            ep.name.clone(),
            market_url(ep),
            self.persist_bar_sink.clone(),
        );
        streams.insert(exchange.to_string(), Arc::clone(&stream));
        Ok(stream as Arc<dyn MarketDataStream>)
    }

    /// 历史 K线：mock REST `/klines`（读 Bar CSV）。多端点时取默认 `xili`，否则取首个。
    fn market_history(&self) -> Option<Arc<dyn HistoricalKlines>> {
        let ep = self
            .endpoints
            .iter()
            .find(|e| e.name == crate::xili::DEFAULT_NAME)
            .or_else(|| self.endpoints.first())?;
        Some(Arc::new(XiliHistorical::new(
            ep.name.clone(),
            ep.rest_base_url.clone(),
            self.http.clone(),
        )))
    }

    /// 与真实所一致：为每个活动账户起一条外向账户事件 WS。
    fn spawn_account_stream(
        &self,
        exchange: &str,
        account: &str,
        sink: Arc<dyn OrderEventSink>,
    ) -> Option<JoinHandle<()>> {
        let ep = self.endpoint(exchange)?.clone();
        Some(user_stream::spawn(sink, ep, account.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::xili::DEFAULT_NAME;
    use async_trait::async_trait;
    use trading_core::protocol::OrderEvent;

    /// 不联网的订单回报出口。
    struct NoopSink;
    #[async_trait]
    impl OrderEventSink for NoopSink {
        async fn on_order_event(&self, _: &OrderEvent, _: &str, _: &str) {}
    }

    fn provider_with(endpoints: Vec<VenueEndpoint>) -> XiliProvider {
        XiliProvider::new(endpoints, Client::new(), None)
    }

    #[test]
    fn matches_default_xili_and_custom_endpoint_name() {
        // 无配置：默认 xili 可用。
        let p = provider_with(vec![]);
        assert!(p.matches("xili"));
        // 大小写敏感：XILI 不命中（异常名按未知所处理）。
        assert!(!p.matches("XILI"));
        assert!(!p.matches("binance"));

        // 自定义端点名（同构的另一个 xili 实例）也归本 provider。
        let p = provider_with(vec![VenueEndpoint {
            name: "play".into(),
            rest_base_url: "http://127.0.0.1:9300".into(),
            ws_url: "ws://127.0.0.1:9300/ws".into(),
        }]);
        assert!(p.matches("play"));
        assert!(p.matches("xili")); // 默认仍在
    }

    #[test]
    fn default_name_constant_is_stable() {
        // 明确断言默认名常量，防止命名漂移（账户匹配/端点匹配都依赖它）。
        assert_eq!(DEFAULT_NAME, "xili");
    }

    #[test]
    fn build_api_errors_for_unknown_endpoint() {
        let p = provider_with(vec![]);
        assert!(p.build_api("nope", None, "acc").is_err());
        assert!(p.build_api("xili", None, "acc").is_ok());
    }

    #[tokio::test]
    async fn account_stream_is_per_account_for_known_endpoint() {
        let p = provider_with(vec![]);
        let sink: Arc<dyn OrderEventSink> = Arc::new(NoopSink);
        // 未知端点：不支持（返回 None），注册表将走占位/报错路径。
        assert!(p
            .spawn_account_stream("nope", "acc", Arc::clone(&sink))
            .is_none());
        // 已知端点：每账户一条任务（返回 Some 句柄）。
        let handle = p.spawn_account_stream("xili", "acc", Arc::clone(&sink));
        assert!(handle.is_some());
        // 清理：避免该任务在测试进程里空转重连。
        handle.unwrap().abort();
    }

    #[test]
    fn market_stream_is_singleton_and_rejects_spot() {
        let p = provider_with(vec![]);
        let a = p
            .build_market_stream("xili", Some("futures"))
            .expect("xili futures 行情可用");
        let b = p
            .build_market_stream("xili", Some("futures"))
            .expect("单例复用");
        assert!(Arc::ptr_eq(&a, &b));
        assert!(p.build_market_stream("xili", Some("spot")).is_err());
        assert!(p.build_market_stream("nope", None).is_err());
        assert!(p.market_history().is_some());
    }
}
