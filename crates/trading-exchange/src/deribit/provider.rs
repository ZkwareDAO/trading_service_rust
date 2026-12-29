//! Deribit 套件 provider（[`VenueProvider`] 实现）：注册表入口，仅覆盖 deribit
//! 唯一精确名；构造 [`DeribitUser`]、按需 spawn per-account 账户事件消费任务与
//! 公共行情 worker。与 binance provider 平级、同构。

use std::sync::{Arc, OnceLock};

use rust_decimal::Decimal;
use tokio::task::JoinHandle;
use trading_models::MarketKind;

use crate::api::ExchangeApi;
use crate::deribit::account_consumer::{DeribitUserProvider, DeribitVenueConnector};
use crate::deribit::market::DeribitMarketFeed;
use crate::deribit::stream::DeribitMarketStream;
use crate::deribit::venue::DeribitUser;
use crate::market::{InterestSource, MarketDataStream};
use crate::market_ws::WsHubEngine;
use crate::port::OrderEventSink;
use crate::provider::{ProviderDeps, VenueProvider};

/// deribit 唯一规范名：大小写敏感精确匹配，无别名。
const NAME: &str = "deribit";

/// Deribit 套件 provider（持有装配依赖）。
pub struct DeribitProvider {
    deps: ProviderDeps,
    /// 交易所级行情流单例（首次取用即 spawn hub 驱动，进程内复用同一条连接）。
    market_stream: OnceLock<Arc<DeribitMarketStream>>,
}

impl DeribitProvider {
    pub fn new(deps: ProviderDeps) -> Self {
        Self {
            deps,
            market_stream: OnceLock::new(),
        }
    }

    /// 懒创建并返回 deribit 行情 hub 单例（建一条 WsDriver 连接）。
    fn ensure_market_stream(&self) -> anyhow::Result<Arc<DeribitMarketStream>> {
        let stream = self.market_stream.get_or_init(|| {
            let feed = Arc::new(DeribitMarketFeed::new(
                self.deps.http.clone(),
                Arc::clone(&self.deps.rules),
            ));
            // spawn 共享 WS 引擎，再包成本所拥有的具名行情流。
            let engine = WsHubEngine::spawn_hub(
                "deribit-option",
                feed,
                Arc::clone(&self.deps.quotes),
                self.deps.quote_observer.clone(),
            );
            let stream = DeribitMarketStream::from_engine(engine);
            // 无条件全量落盘 sink：单例闭包内只注册一次（行为同 binance/CTP）。
            if let Some(persist) = &self.deps.persist_bar_sink {
                stream.register_persistent_bar_sink(Arc::clone(persist));
            }
            Arc::new(stream)
        });
        Ok(Arc::clone(stream))
    }

    /// 构造某账户的具体用户主体（REST 与账户事件共用）。
    fn user(&self, account: &str) -> anyhow::Result<Arc<DeribitUser>> {
        let cred = self
            .deps
            .credentials
            .resolve(account, NAME)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "deribit 期权需要在 account.csv 配置 exchange=deribit 的账户 `{account}`"
                )
            })?;
        let crate::port::ExchangeCredential::ApiSecret {
            api_key,
            api_secret,
            is_testnet,
            ..
        } = cred
        else {
            anyhow::bail!("deribit 凭证形态错误：应为 ApiSecret");
        };
        Ok(Arc::new(DeribitUser::new(
            self.deps.http.clone(),
            Arc::clone(&self.deps.rules),
            Arc::clone(&self.deps.quotes),
            api_key,
            api_secret,
            is_testnet,
            self.deps.venue,
        )))
    }
}

impl VenueProvider for DeribitProvider {
    fn matches(&self, exchange: &str) -> bool {
        exchange.trim() == NAME
    }

    /// 接入仓位流水线：Deribit 期权档案。**fallback_valuation 必须为 None**
    /// （历史上快照兜底对 deribit 恒为 None；抽象后缺 mark 仍拿 None，不得因
    /// 改用自身 venue 查行情而产生新估值——有专项回归测试钉死）。
    fn position_profile(&self) -> Option<crate::PositionProfile> {
        Some(crate::PositionProfile::deribit())
    }

    /// Deribit 历史 K线回补能力（v2 get_tradingview_chart_data），无状态、取用即建。
    fn market_history(&self) -> Option<Arc<dyn crate::market::HistoricalKlines>> {
        let h = self.deps.hist_fetch;
        Some(Arc::new(
            crate::deribit::historical::DeribitHistorical::new(
                self.deps.http.clone(),
                h.page_size,
                h.page_delay,
            ),
        ))
    }

    /// Deribit 合约名大小写混合，保持原样（仅 trim），不可大写。
    fn normalize_instrument(&self, _exchange: &str, instrument: &str) -> String {
        instrument.trim().to_string()
    }

    /// 期权合约乘数取自共享规则表（真实网实测 `contract_size` 恒为 1：期权以标的
    /// 币计，1 BTC/1 ETH；`lot_size` 只是计费批，**不是**乘数），`lot_step` 取规则行
    /// `qty_step`（非正值归一为 None，维持 `lot_step: Some(s>0)` 契约）。
    ///
    /// 仅覆盖期权：本 provider 当前只接 Deribit 期权；若将来扩到期货需同步调整。
    /// 规则行缺失或乘数非正返回 None；配合下方
    /// [`VenueProvider::requires_contract_multiplier`]=true，现金口径 fail-closed
    /// （缺规格即拒单/跳过，绝不下发未对齐步长的数量，如 `7.27272727` 被交易所
    /// `-32602` 拒）。规格由市价开仓 `instant::prepare_market_open` 与订阅
    /// `market::warm_missing_specs` 懒加载写表，预热后自动恢复。
    fn contract_spec(&self, _exchange: &str, instrument: &str) -> Option<crate::api::ContractSpec> {
        let key = trading_models::OrderRuleKey::new(
            NAME,
            trading_models::InstrumentType::Option,
            instrument.trim(),
        );
        let row = match self.deps.rules.get(&key) {
            Some(row) if row.multiplier > Decimal::ZERO => row,
            _ => {
                tracing::warn!(
                    exchange = NAME,
                    instrument = instrument.trim(),
                    "合约规则行缺失或乘数非正，现金口径 fail-closed（本轮拒单/跳过，待规格预热）"
                );
                return None;
            }
        };
        Some(crate::api::ContractSpec {
            multiplier: row.multiplier,
            lot_step: (row.qty_step > Decimal::ZERO).then_some(row.qty_step),
        })
    }

    /// 现金口径必须拿到乘数/步长：缺规格时宁可拒单，也不按乘数 1 换算而放大手数。
    fn requires_contract_multiplier(&self) -> bool {
        true
    }

    fn build_api(
        &self,
        _exchange: &str,
        instrument_type: Option<&str>,
        account: &str,
    ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
        let product = trading_core::protocol::normalize_instrument_type(instrument_type);
        match product.as_str() {
            "option" => Ok(self.user(account)? as Arc<dyn ExchangeApi>),
            other => anyhow::bail!("deribit 仅支持期权（instrument_type=option），收到 `{other}`"),
        }
    }

    fn build_market_stream(
        &self,
        _exchange: &str,
        instrument_type: Option<&str>,
    ) -> anyhow::Result<Arc<dyn MarketDataStream>> {
        let product = trading_core::protocol::normalize_instrument_type(instrument_type);
        if product != "option" {
            anyhow::bail!("deribit 行情仅支持期权（instrument_type=option），收到 `{product}`");
        }
        Ok(self.ensure_market_stream()? as Arc<dyn MarketDataStream>)
    }

    fn prepare_placement(
        &self,
        _venue: &str,
        request: crate::api::PlaceOrderRequest,
    ) -> Result<crate::api::PlaceOrderRequest, crate::api::PlaceDefer> {
        // 合约规格须已懒加载到表内（缺失=DataNotReady，下轮再预检）。
        let key = trading_models::OrderRuleKey::new(
            NAME,
            trading_models::InstrumentType::Option,
            &request.instrument,
        );
        let row = match self.deps.rules.get(&key) {
            Some(r) => r,
            None => return Err(crate::api::PlaceDefer::DataNotReady),
        };
        let market = crate::deribit::prep::read_market(&self.deps.quotes, &request.instrument);
        crate::deribit::prep::prepare(&row, request, market, self.deps.venue)
    }

    fn spawn_account_stream(
        &self,
        exchange: &str,
        account: &str,
        sink: Arc<dyn OrderEventSink>,
    ) -> Option<JoinHandle<()>> {
        // provider 自身作为 user 主体供应端口（持有 deps，私有 user() 构造 DeribitUser）。
        let users = Arc::new(DeribitProviderUser {
            http: self.deps.http.clone(),
            credentials: Arc::clone(&self.deps.credentials),
            rules: Arc::clone(&self.deps.rules),
            quotes: Arc::clone(&self.deps.quotes),
            venue: self.deps.venue,
        });
        DeribitVenueConnector::new(
            users,
            sink,
            Arc::clone(&self.deps.position_sink),
            self.deps.position_debounce,
            self.deps.position_reconcile_interval,
        )
        .spawn_for(exchange, account)
    }

    fn spawn_market_services(&self, active_exchanges: &[String]) {
        if !active_exchanges.iter().any(|name| name.trim() == NAME) {
            tracing::info!(provider = NAME, "无该交易所账户，跳过交易所级公共行情连接");
            return;
        }
        // 公共行情：主网恒定；兴趣集由宿主经 deps 注入。
        let Some(interests) = self.deps.market_interest.clone() else {
            tracing::warn!(provider = NAME, "未提供行情兴趣端口，跳过公共行情");
            return;
        };
        // 建 hub 单例并把系统行情来源（活跃仓位 ∪ 规则，过滤到 deribit/option）
        // 注册为与句柄同寿的托管来源；驱动任务在 ensure 内已 spawn，空集也建连保活。
        match self.ensure_market_stream() {
            Ok(stream) => stream.register_managed_prices(Arc::new(InterestSource::new(
                interests,
                trading_models::Venue::Deribit,
                MarketKind::Option,
            ))),
            Err(e) => tracing::error!(provider = NAME, error = %e, "deribit 行情 hub 启动失败"),
        }
    }
}

/// user 主体供应实现：按账户凭证构造 [`DeribitUser`]（REST 与账户流共用）。
struct DeribitProviderUser {
    http: reqwest::Client,
    credentials: Arc<dyn crate::port::CredentialResolver>,
    rules: Arc<trading_core::order_rule::OrderRuleTable>,
    quotes: Arc<trading_core::quote::QuoteTable>,
    venue: crate::deribit::prep::PrepConfig,
}

impl DeribitUserProvider for DeribitProviderUser {
    fn deribit_user(&self, account: &str) -> anyhow::Result<Arc<DeribitUser>> {
        let cred = self
            .credentials
            .resolve(account, NAME)
            .ok_or_else(|| anyhow::anyhow!("deribit 账户凭证不可解析：{account}"))?;
        let crate::port::ExchangeCredential::ApiSecret {
            api_key,
            api_secret,
            is_testnet,
            ..
        } = cred
        else {
            anyhow::bail!("deribit 凭证形态错误：应为 ApiSecret");
        };
        Ok(Arc::new(DeribitUser::new(
            self.http.clone(),
            Arc::clone(&self.rules),
            Arc::clone(&self.quotes),
            api_key,
            api_secret,
            is_testnet,
            self.venue,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;
    use std::time::Duration;

    use rust_decimal::Decimal;
    use trading_models::{InstrumentType, OrderRule, QtyUnit};

    const BTC_OPTION: &str = "BTC-27DEC26-100000-C";
    const ETH_OPTION: &str = "ETH-27DEC26-3000-C";

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    /// 空凭证口：contract_spec 不消费，仅满足装配。
    struct NoCreds;
    impl crate::port::CredentialResolver for NoCreds {
        fn resolve(
            &self,
            _account: &str,
            _exchange: &str,
        ) -> Option<crate::port::ExchangeCredential> {
            None
        }
    }

    /// 空仓位快照口：contract_spec 不消费。
    struct NoopPositionSink;
    #[async_trait::async_trait]
    impl crate::port::PositionSnapshotSink for NoopPositionSink {
        async fn on_position_snapshot(
            &self,
            _exchange: &str,
            _account: &str,
            _positions: &[crate::api::PositionInfo],
        ) {
        }
    }

    /// 以指定规则行装配 provider；contract_spec 只读 rules，其余为最小占位。
    fn provider_with(rows: Vec<OrderRule>) -> DeribitProvider {
        let rules = Arc::new(trading_core::order_rule::OrderRuleTable::new());
        for row in rows {
            rules.put(row);
        }
        DeribitProvider::new(ProviderDeps {
            http: reqwest::Client::new(),
            rules,
            quotes: Arc::new(trading_core::quote::QuoteTable::new()),
            credentials: Arc::new(NoCreds),
            rest_timeout: Duration::from_secs(5),
            rule_refresh_interval: Duration::from_secs(3600),
            position_debounce: Duration::from_millis(500),
            position_reconcile_interval: Duration::from_secs(60),
            position_sink: Arc::new(NoopPositionSink),
            quote_observer: None,
            endpoints: Arc::new(vec![]),
            venue: crate::deribit::prep::PrepConfig {
                drift_ticks: 5,
                spread_threshold: Decimal::new(5, 3),
            },
            #[cfg(feature = "ctp")]
            ctp: crate::ctp::CtpConfig::for_tests(),
            #[cfg(feature = "ctp")]
            ctp_ticks: Arc::new(trading_core::kline::TickTable::new()),
            #[cfg(feature = "ctp")]
            ctp_last_stats: Arc::new(trading_core::kline::LastTickStatTable::new()),
            #[cfg(feature = "ctp")]
            ctp_dominants: Arc::new(trading_core::kline::DominantTable::new()),
            persist_bar_sink: None,
            hyperliquid: crate::hyperliquid::provider::HyperliquidConfig::default_config(),
            polymarket: crate::polymarket::provider::PolymarketConfig::default(),
            market_interest: None,
            quote_demand: Arc::new(crate::quote_demand::QuoteDemand::default()),
            option_quotes: Arc::new(trading_core::option::OptionQuoteTable::new()),
            option_interest: Arc::new(trading_core::option::OptionInterest::new()),
            hist_fetch: crate::provider::HistoricalFetchConfig::default_for_backfill(),
        })
    }

    /// 构造一行 deribit 期权规则；标的/乘数/步长即 contract_spec 的输入。
    fn option_row(symbol: &str, multiplier: Decimal, qty_step: Decimal) -> OrderRule {
        OrderRule::new(
            NAME,
            symbol,
            InstrumentType::Option,
            QtyUnit::Contract,
            multiplier,
            "BTC",
            "BTC",
            qty_step,
            "test",
            0,
        )
    }

    /// BTC 期权 contract_size=1：乘数原样透出，步长取规则行 qty_step；要求乘数。
    #[test]
    fn contract_spec_btc_option_multiplier_one() {
        let p = provider_with(vec![option_row(BTC_OPTION, dec("1"), dec("0.1"))]);
        let spec = p.contract_spec(NAME, BTC_OPTION).expect("有规则行应有规格");
        assert_eq!(spec.multiplier, dec("1"));
        assert_eq!(spec.lot_step, Some(dec("0.1")));
        // fail-closed：Deribit 缺规格不再按乘数 1 回退。
        assert!(p.requires_contract_multiplier());
    }

    /// ETH 期权合同字段实测 contract_size=1（lot_size=10/`min_trade_amount`=1 是
    /// 计费批与交易步长，不是乘数）：乘数=1、步长取自规则行（用 0.5 区分“读行”与
    /// “硬编码”）；入参两侧空格被 trim。
    #[test]
    fn contract_spec_eth_option_reads_contract_size_and_step() {
        let p = provider_with(vec![option_row(ETH_OPTION, dec("1"), dec("0.5"))]);
        let padded = format!("  {ETH_OPTION}  ");
        let spec = p.contract_spec(NAME, &padded).expect("有规则行应有规格");
        assert_eq!(spec.multiplier, dec("1"));
        assert_eq!(spec.lot_step, Some(dec("0.5")));
    }

    /// 规则行缺失（未同步/被 invalidate）：返回 None → 下游 fail-closed。
    #[test]
    fn contract_spec_none_when_rule_missing() {
        let p = provider_with(vec![]);
        assert!(p.contract_spec(NAME, ETH_OPTION).is_none());
        assert!(p.requires_contract_multiplier());
    }

    /// 乘数非正：视为无效规格返回 None（防按 0 换算或放大）。
    #[test]
    fn contract_spec_none_when_multiplier_not_positive() {
        let p = provider_with(vec![option_row(ETH_OPTION, dec("0"), dec("0.1"))]);
        assert!(p.contract_spec(NAME, ETH_OPTION).is_none());
    }

    /// 规则行 qty_step 非正：归一为 None（维持 `lot_step: Some(s>0)` 契约）。
    #[test]
    fn contract_spec_lot_step_none_when_qty_step_not_positive() {
        let p = provider_with(vec![option_row(ETH_OPTION, dec("10"), dec("0"))]);
        let spec = p
            .contract_spec(NAME, ETH_OPTION)
            .expect("乘数有效仍应有规格");
        assert_eq!(spec.multiplier, dec("10"));
        assert_eq!(spec.lot_step, None);
    }
}
