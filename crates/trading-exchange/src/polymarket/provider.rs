//! Polymarket 套件 provider（[`VenueProvider`] 实现）：注册表入口，仅精确匹配
//! "polymarket"；构造 [`PolymarketUser`]、按需 spawn per-account 用户流与
//! 交易所级公共服务（规则懒加载预热 + market 行情）。骨架对齐 hyperliquid。

use std::sync::Arc;

use tokio::task::JoinHandle;

use crate::api::{ExchangeApi, PlaceOrderRequest};
use crate::polymarket::account_consumer::{PmUserProvider, PmVenueConnector};
use crate::polymarket::endpoint::Endpoints;
use crate::polymarket::venue::PolymarketUser;
use crate::port::OrderEventSink;
use crate::provider::{ProviderDeps, VenueProvider};

/// polymarket 唯一规范名（大小写敏感、无别名）。
const NAME: &str = "polymarket";

/// Polymarket 可调配置（端点覆盖；空=官方）。
///
/// 官方 CLOB 无测试网、无滑点类参数，本配置只承载端点覆盖位——本地 mock
/// server 联调与未来主机迁移用，缺省即官方常量（对齐实现plan W2「venue_config
/// 端点配置」）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PolymarketConfig {
    /// CLOB REST 基址覆盖（空=官方）。
    pub rest_base_url: String,
    /// data-api 基址覆盖（空=官方）。
    pub data_base_url: String,
    /// WS 基址覆盖（空=官方）。
    pub ws_base_url: String,
}

impl PolymarketConfig {
    /// 合成连接端点：逐项「配置非空则用配置，否则用官方」。
    pub fn endpoints(&self) -> Endpoints {
        let official = Endpoints::official();
        Endpoints {
            rest: pick(&self.rest_base_url, official.rest),
            data_rest: pick(&self.data_base_url, official.data_rest),
            ws: pick(&self.ws_base_url, official.ws),
        }
    }
}

fn pick(override_val: &str, default: String) -> String {
    let v = override_val.trim().trim_end_matches('/');
    if v.is_empty() {
        default
    } else {
        v.to_string()
    }
}

/// Polymarket 套件 provider（持有装配依赖）。
pub struct PolymarketProvider {
    deps: ProviderDeps,
    /// 连接端点（由 [`PolymarketConfig`] 合成，缺省官方）。
    endpoints: Endpoints,
}

impl PolymarketProvider {
    pub fn new(deps: ProviderDeps) -> Self {
        let endpoints = deps.polymarket.endpoints();
        Self { deps, endpoints }
    }

    /// 构造某账户的用户主体（REST 与账户事件流共用）。
    fn user(&self, account: &str) -> anyhow::Result<Arc<PolymarketUser>> {
        let cred = self
            .deps
            .credentials
            .resolve(account, NAME)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "polymarket 需要在 account.csv 配置 exchange=polymarket 的账户 `{account}`"
                )
            })?;
        // 官方 CLOB 无测试网（文档核实 2026-12-13）：显式拒绝，防止「测试账户」
        // 误打正式网——选网语义在此所不成立，属凭证/接口口径而非机制。
        // 凭证口径（实现plan §5 裁定①，零新变体）：用 ApiSecret 形态——
        // api_key=maker 钱包地址（可空回退私钥推导地址）、api_secret=EVM 私钥；
        // L2 apiKey/secret/passphrase 运行时经 L1 派生、仅进程内缓存。
        let crate::port::ExchangeCredential::ApiSecret {
            api_key,
            api_secret,
            is_testnet,
            signature_type,
            ..
        } = cred
        else {
            anyhow::bail!("polymarket 凭证形态错误：应为 ApiSecret");
        };
        if is_testnet {
            anyhow::bail!("polymarket CLOB 官方无测试网，账户 `{account}` 不应配置 is_testnet");
        }
        PolymarketUser::new(
            self.deps.http.clone(),
            Arc::clone(&self.deps.rules),
            Arc::clone(&self.deps.quotes),
            api_key.as_str(),
            api_secret.as_str(),
            signature_type,
            self.endpoints.clone(),
        )
        .map(Arc::new)
    }
}

/// 账户主体供应实现：per-account 连接器经此拿 PolymarketUser。
struct ProviderPmUsers {
    provider: PolymarketProvider,
}

impl PmUserProvider for ProviderPmUsers {
    fn pm_user(&self, account: &str) -> anyhow::Result<Arc<PolymarketUser>> {
        self.provider.user(account)
    }
}

impl VenueProvider for PolymarketProvider {
    fn matches(&self, exchange: &str) -> bool {
        exchange.trim() == NAME
    }

    /// 接入仓位流水线：份额+USDC 成本档案（现货式对账，行情 tick 重估）。
    fn position_profile(&self) -> Option<crate::PositionProfile> {
        Some(crate::PositionProfile::polymarket())
    }

    /// outcome token 份额是现货式持仓（build_api 仅接受 spot），查询缺省取 spot。
    fn default_instrument_type(&self) -> &'static str {
        "spot"
    }

    /// 原生符号即 token id（十进制大整数字符串）：仅 trim，不大小写变换。
    fn normalize_instrument(&self, _exchange: &str, instrument: &str) -> String {
        instrument.trim().to_string()
    }

    /// claim 前预检（同步、纯内存）：tick/步长对齐 + 市价对手价转换。
    /// 规则或盘口未热 → DataNotReady（deribit 先例：不 claim、下轮再试）。
    fn prepare_placement(
        &self,
        _venue: &str,
        request: PlaceOrderRequest,
    ) -> Result<PlaceOrderRequest, crate::api::PlaceDefer> {
        use crate::api::PlaceDefer;
        let token = request.instrument.trim().to_string();
        let key =
            trading_models::OrderRuleKey::new(NAME, trading_models::InstrumentType::Spot, &token);
        let row = self.deps.rules.get(&key).ok_or(PlaceDefer::DataNotReady)?;
        let q = self.deps.quotes.get(&trading_models::Instrument::new(
            trading_models::Venue::Polymarket,
            trading_models::MarketKind::Spot,
            &token,
        ));
        let book = q.and_then(|x| x.book.map(|b| (b.bid, b.ask)));
        let prepared = crate::polymarket::venue::prepare_order(&row, book, &request)
            .map_err(|e| e.into_defer())?;
        // 回写对齐结果（引擎会同步到待落库订单）。
        let mut out = request;
        out.quantity = prepared.quantity;
        out.price = Some(prepared.price);
        if prepared.placed_type.is_some() {
            out.order_type = trading_models::OrderType::Limit;
        }
        Ok(out)
    }

    fn build_api(
        &self,
        _exchange: &str,
        instrument_type: Option<&str>,
        account: &str,
    ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
        let product = trading_core::protocol::normalize_instrument_type(instrument_type);
        match product.as_str() {
            // 二元份额是现货式持仓（单 token 只多不空）：仅接受 spot 口径。
            "spot" => Ok(self.user(account)? as Arc<dyn ExchangeApi>),
            other => {
                anyhow::bail!(
                    "polymarket 仅支持 outcome token 份额（instrument_type=spot），收到 `{other}`"
                )
            }
        }
    }

    fn spawn_account_stream(
        &self,
        exchange: &str,
        account: &str,
        sink: Arc<dyn OrderEventSink>,
    ) -> Option<JoinHandle<()>> {
        let users: Arc<dyn PmUserProvider> = Arc::new(ProviderPmUsers {
            provider: PolymarketProvider {
                deps: self.deps.clone(),
                endpoints: self.endpoints.clone(),
            },
        });
        PmVenueConnector::new(
            users,
            sink,
            Arc::clone(&self.deps.position_sink),
            self.deps.position_debounce,
            self.deps.position_reconcile_interval,
        )
        .spawn_for(exchange, account)
    }

    fn spawn_market_services(&self, active_exchanges: &[String]) {
        if !active_exchanges.iter().any(|n| n.trim() == NAME) {
            tracing::info!(provider = NAME, "无该交易所账户，跳过交易所级公共服务");
            return;
        }
        let Some(interests) = self.deps.market_interest.clone() else {
            tracing::warn!(provider = NAME, "未提供行情兴趣端口，跳过公共行情/规则");
            return;
        };
        crate::polymarket::services::spawn_shared(
            self.deps.http.clone(),
            self.endpoints.clone(),
            Arc::clone(&self.deps.rules),
            Arc::clone(&self.deps.quotes),
            interests,
            self.deps.quote_observer.clone(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::OrderLookup;
    use crate::port::{CredentialResolver, ExchangeCredential, PositionSnapshotSink};
    use async_trait::async_trait;
    use trading_core::quote::QuoteTable;

    /// 假凭证：按所名返回固定账户（polymarket 走 EOA 口径，无网络调用）。
    struct StubCreds;

    impl CredentialResolver for StubCreds {
        fn resolve(&self, _account: &str, exchange: &str) -> Option<ExchangeCredential> {
            if exchange != "polymarket" {
                return None;
            }
            Some(ExchangeCredential::ApiSecret {
                api_key: String::new(),
                api_secret: "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e"
                    .to_string(),
                api_passphrase: None,
                position_mode: trading_models::PositionMode::OneWay,
                is_testnet: false,
                signature_type: None,
            })
        }
    }

    fn deps() -> ProviderDeps {
        ProviderDeps {
            http: reqwest::Client::new(),
            rules: Arc::new(trading_core::order_rule::OrderRuleTable::new()),
            quotes: Arc::new(QuoteTable::new()),
            credentials: Arc::new(StubCreds),
            rest_timeout: std::time::Duration::from_secs(5),
            rule_refresh_interval: std::time::Duration::from_secs(60),
            position_debounce: std::time::Duration::from_millis(100),
            position_reconcile_interval: std::time::Duration::from_secs(30),
            position_sink: Arc::new(NoopPosSink),
            quote_observer: None,
            endpoints: Arc::new(Vec::new()),
            venue: crate::deribit::prep::PrepConfig {
                drift_ticks: 5,
                spread_threshold: "0.005".parse().unwrap(),
            },
            hyperliquid: crate::hyperliquid::provider::HyperliquidConfig::default_config(),
            #[cfg(feature = "ctp")]
            ctp: crate::ctp::config::CtpConfig::for_tests(),
            #[cfg(feature = "ctp")]
            ctp_ticks: Arc::new(trading_core::kline::TickTable::new()),
            #[cfg(feature = "ctp")]
            ctp_last_stats: Arc::new(trading_core::kline::LastTickStatTable::new()),
            #[cfg(feature = "ctp")]
            ctp_dominants: Arc::new(trading_core::kline::DominantTable::new()),
            polymarket: PolymarketConfig::default(),
            market_interest: None,
            persist_bar_sink: None,
            quote_demand: Arc::new(crate::quote_demand::QuoteDemand::default()),
            option_quotes: Arc::new(trading_core::option::OptionQuoteTable::new()),
            option_interest: Arc::new(trading_core::option::OptionInterest::new()),
            hist_fetch: crate::provider::HistoricalFetchConfig::default_for_backfill(),
        }
    }

    struct NoopPosSink;
    #[async_trait]
    impl PositionSnapshotSink for NoopPosSink {
        async fn on_position_snapshot(&self, _e: &str, _a: &str, _p: &[crate::api::PositionInfo]) {}
    }

    struct StubCredsSig(Option<u8>);

    impl CredentialResolver for StubCredsSig {
        fn resolve(&self, _account: &str, exchange: &str) -> Option<ExchangeCredential> {
            if exchange != "polymarket" {
                return None;
            }
            Some(ExchangeCredential::ApiSecret {
                api_key: String::new(),
                api_secret: "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e"
                    .to_string(),
                api_passphrase: None,
                position_mode: trading_models::PositionMode::OneWay,
                is_testnet: false,
                signature_type: self.0,
            })
        }
    }

    #[test]
    fn user_propagates_signature_type_and_rejects_invalid() {
        let mut d = deps();
        d.credentials = Arc::new(StubCredsSig(Some(2)));
        let p = PolymarketProvider::new(d);
        let u = p.user("a").expect("显式 signature_type=2 应可用");
        assert_eq!(u.signature_type(), 2);

        let mut d2 = deps();
        d2.credentials = Arc::new(StubCredsSig(Some(3)));
        let p2 = PolymarketProvider::new(d2);
        let e = match p2.user("a") {
            Ok(_) => panic!("signature_type=3 应被拒绝"),
            Err(e) => e,
        };
        assert!(e.to_string().contains("signature_type"), "报错原文：{e}");
    }

    #[test]
    fn matches_exact_name_only() {
        let p = PolymarketProvider::new(deps());
        assert!(p.matches("polymarket"));
        assert!(!p.matches("Polymarket"));
        assert!(!p.matches("polymarket_usdm"));
        // 与 hyperliquid provider 同口径：仅 trim 容错空白，不做大小写/别名归一。
        assert!(p.matches(" polymarket "));
    }

    #[test]
    fn profile_declared() {
        let p = PolymarketProvider::new(deps());
        let prof = p.position_profile().expect("polymarket 档案已接入");
        assert_eq!(prof.exchange, "polymarket");
        assert_eq!(prof, crate::position_profile::PositionProfile::polymarket());
    }

    #[test]
    fn default_instrument_type_is_spot() {
        let p = PolymarketProvider::new(deps());
        assert_eq!(p.default_instrument_type(), "spot");
    }

    #[test]
    fn normalize_keeps_token_id_verbatim() {
        let p = PolymarketProvider::new(deps());
        // 混合大小写地址/数字 id 不得被改写（Binance 式大写对本案是破坏性的）。
        assert_eq!(p.normalize_instrument("polymarket", " 0xAbCd "), "0xAbCd");
    }

    #[test]
    fn build_api_rejects_unknown_product_and_testnet_credential() {
        let p = PolymarketProvider::new(deps());
        assert!(p.build_api("polymarket", Some("futures"), "a").is_err());
        assert!(p.build_api("polymarket", Some("option"), "a").is_err());
        // spot 可通过（凭证为测试 stub）。
        assert!(p.build_api("polymarket", Some("spot"), "a").is_ok());
        // is_testnet 的账户直接拒绝：把 stub 换成 testnet 版单独验证。
        struct Tn;
        impl CredentialResolver for Tn {
            fn resolve(&self, _: &str, _: &str) -> Option<ExchangeCredential> {
                Some(ExchangeCredential::ApiSecret {
                    api_key: String::new(),
                    api_secret: "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e"
                        .into(),
                    api_passphrase: None,
                    position_mode: trading_models::PositionMode::OneWay,
                    is_testnet: true,
                    signature_type: None,
                })
            }
        }
        let mut d = deps();
        d.credentials = Arc::new(Tn);
        let p2 = PolymarketProvider::new(d);
        // Arc<dyn ExchangeApi> 无 Debug：match 取错断言。
        let e = match p2.build_api("polymarket", Some("spot"), "a") {
            Ok(_) => panic!("is_testnet 账户应被拒绝"),
            Err(e) => e,
        };
        assert!(e.to_string().contains("测试网"), "报错原文：{e}");
    }

    #[test]
    fn prepare_placement_defers_without_rule() {
        let p = PolymarketProvider::new(deps());
        let req = PlaceOrderRequest {
            instrument: "999".into(),
            instrument_type: trading_models::InstrumentType::Spot,
            side: trading_models::Side::Buy,
            order_type: trading_models::OrderType::Limit,
            price: Some("0.5".parse().unwrap()),
            quantity: "10".parse().unwrap(),
            reduce_only: false,
            position_side: crate::api::OrderPositionSide::Both,
            time_in_force: None,
            client_order_id: "0xc".into(),
        };
        // 规则表空 → DataNotReady（不 claim、下轮重试）。
        assert_eq!(
            p.prepare_placement("polymarket", req.clone()).unwrap_err(),
            crate::api::PlaceDefer::DataNotReady
        );
        // 规则预热后 → 对齐成功。
        let row = crate::polymarket::rules::parse_book(
            "999",
            &serde_json::json!({"tick_size": "0.01", "min_order_size": "1"}),
            0,
        )
        .unwrap();
        p.deps.rules.put(row);
        let out = p.prepare_placement("polymarket", req.clone()).unwrap();
        assert_eq!(out.price, Some("0.5".parse().unwrap()));
        assert_eq!(out.quantity, "10".parse().unwrap());
        // 0.527 → 0.52（买向下）。
        let mut r2 = req;
        r2.price = Some("0.527".parse().unwrap());
        let out = p.prepare_placement("polymarket", r2).unwrap();
        assert_eq!(out.price, Some("0.52".parse().unwrap()));
    }

    #[tokio::test]
    async fn unknown_product_error_mentions_spot_only() {
        let p = PolymarketProvider::new(deps());
        let e = match p.build_api("polymarket", Some("futures"), "a") {
            Ok(_) => panic!("futures 应被拒绝"),
            Err(e) => e,
        };
        assert!(e.to_string().contains("instrument_type=spot"));
    }

    #[test]
    fn registry_routes_polymarket() {
        // 零特判证据：注册表按精确名把 polymarket 路由到本 provider，
        // 上层 connect/is_supported 无 per-venue 分支。
        let reg = crate::registry::ExchangeRegistry::from_providers(vec![Arc::new(
            PolymarketProvider::new(deps()),
        )]);
        assert!(reg.is_supported("polymarket"));
        assert!(!reg.is_supported("POLYMARKET"));
        assert_eq!(reg.default_instrument_type("polymarket"), "spot");
        assert_eq!(reg.default_instrument_type("unknown"), "futures");
        assert!(reg.connect("polymarket", Some("spot"), "acct").is_ok());
    }

    #[tokio::test]
    async fn query_without_oid_is_unavailable() {
        // 未知单号查询：三态中的 Unavailable（不伪造终态、不触网——无 id 可查）。
        let reg = crate::registry::ExchangeRegistry::from_providers(vec![Arc::new(
            PolymarketProvider::new(deps()),
        )]);
        let api = reg.connect("polymarket", Some("spot"), "acct").unwrap();
        assert_eq!(api.exchange(), "polymarket");
        assert!(matches!(
            api.query_order("1", &crate::api::OrderRef::new("0xnone"))
                .await,
            OrderLookup::Unavailable
        ));
    }
}
