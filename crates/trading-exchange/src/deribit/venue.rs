//! Deribit 用户主体（一套 client_id/secret）：实现 [`ExchangeApi`]。
//!
//! 职责接线（计算均在纯模块）：
//! - 合约规格懒加载：表内缺失 → `public/get_instrument` → `parse_instrument` → 写表；
//! - claim 前预检：从 `QuoteTable` 读 mark/book → `prep::prepare`（漂移/价差闸门）；
//! - 下单/撤/查：JSON-RPC；不透明 order_id 原样；
//! - 期权无杠杆：`set_leverage` 返回不支持。
//!
//! 账户事件流（`AccountEventStream`）在 P4 于本类型上实现。
//!
//! Deribit VenueProvider。

use std::sync::Arc;

use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use trading_core::order_rule::OrderRuleTable;
use trading_models::{InstrumentType, OrderStatus, OrderType, Side};

use crate::api::{
    AccountEventStream, BalanceInfo, ExchangeApi, OrderAck, OrderPositionSide, OrderRef,
    OrderState, PlaceErrorKind, PlaceOrderRequest, PreparedPlacement, PriceBasis, ReferencePrice,
};
use crate::deribit::instant;
use crate::deribit::prep::{self, PrepConfig};
use crate::deribit::rpc;
use crate::deribit::spec;

const EXCHANGE: &str = "deribit";

/// Deribit 用户主体。
pub struct DeribitUser {
    http: Client,
    rules: Arc<OrderRuleTable>,
    quotes: Arc<trading_core::quote::QuoteTable>,
    client_id: String,
    client_secret: String,
    testnet: bool,
    cfg: PrepConfig,
}

impl DeribitUser {
    pub fn new(
        http: Client,
        rules: Arc<OrderRuleTable>,
        quotes: Arc<trading_core::quote::QuoteTable>,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        testnet: bool,
        cfg: PrepConfig,
    ) -> Self {
        Self {
            http,
            rules,
            quotes,
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            testnet,
            cfg,
        }
    }

    fn base(&self) -> &'static str {
        rpc::rest_base(self.testnet)
    }

    /// 主网公共端点取数（`public/get_instrument` / `public/ticker`）：无需鉴权，
    /// 与行情 worker 同主机口径。两个方法仅 method 不同，收口为一处。
    async fn fetch_mainnet_public(
        &self,
        method: &str,
        symbol: &str,
    ) -> anyhow::Result<serde_json::Value> {
        rpc::call(
            self.http.clone(),
            rpc::rest_base(false),
            method,
            serde_json::json!({ "instrument_name": symbol }),
            None,
        )
        .await
    }

    /// 取 access_token（client_credentials）。本期每次私有调用前现取（无缓存）。
    async fn token(&self) -> anyhow::Result<String> {
        fetch_auth_token(
            &self.http,
            self.base(),
            &self.client_id,
            &self.client_secret,
        )
        .await
    }

    /// 确保合约规格在规则表内并返回行；缺失则拉取 get_instrument 后写入。
    #[allow(dead_code)]
    async fn ensure_rule(
        &self,
        instrument: &str,
    ) -> anyhow::Result<Arc<trading_models::OrderRule>> {
        let key = trading_models::OrderRuleKey::new(EXCHANGE, InstrumentType::Option, instrument);
        if let Some(row) = self.rules.get(&key) {
            return Ok(row);
        }
        let token = self.token().await?;
        let params = serde_json::json!({ "instrument_name": instrument });
        let result = rpc::call(
            self.http.clone(),
            self.base(),
            "public/get_instrument",
            params,
            Some(&token),
        )
        .await?;
        let fetched = chrono::Utc::now().timestamp_millis();
        let row = spec::parse_instrument(&result.to_string(), fetched)?;
        self.rules.put(row);
        self.rules
            .get(&key)
            .ok_or_else(|| anyhow::anyhow!("deribit 规则写入后读不到：{instrument}"))
    }
}

#[async_trait]
impl ExchangeApi for DeribitUser {
    fn exchange(&self) -> &str {
        EXCHANGE
    }

    /// claim 前预检（**同步、纯内存**）：规格须已在表内（缺失→DataNotReady），
    /// 读内存行情后做纯转换（漂移/价差闸门/对齐）。不在此做网络 IO。
    fn prepare_to_place(
        &self,
        order: trading_models::Order,
        request: PlaceOrderRequest,
    ) -> Result<PreparedPlacement, crate::api::PlaceDefer> {
        let key = trading_models::OrderRuleKey::new(
            EXCHANGE,
            InstrumentType::Option,
            &request.instrument,
        );
        let row = match self.rules.get(&key) {
            Some(r) => r,
            None => return Err(crate::api::PlaceDefer::DataNotReady),
        };
        let market = prep::read_market(&self.quotes, &request.instrument);
        let prepared = prep::prepare(&row, request, market, self.cfg)?;
        Ok(PreparedPlacement {
            order,
            request: prepared,
        })
    }

    async fn place_order(&self, req: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
        // —— 市价【开仓】单：先一次性 ensure（缺规格/mark 走主网自取）+ 档位漂移 ——
        // 其余（限价单、reduce_only 平仓单）原样进入下面的挂单逻辑。
        let is_market_open = matches!(req.order_type, OrderType::Market) && !req.reduce_only;
        let (prepared, converted) = if is_market_open {
            // 主网公共取数（get_instrument/ticker）无需鉴权；映射 EnsureNeed→方法。
            let user: &DeribitUser = self;
            let fetcher = move |need: instant::EnsureNeed| async move {
                let (method, symbol) = match need {
                    instant::EnsureNeed::Spec(symbol) => ("public/get_instrument", symbol),
                    instant::EnsureNeed::Mark(symbol) => ("public/ticker", symbol),
                };
                user.fetch_mainnet_public(method, &symbol).await
            };
            let prepared = instant::prepare_market_open(
                req.clone(),
                &self.rules,
                &self.quotes,
                self.cfg,
                fetcher,
            )
            .await?;
            (prepared, true)
        } else {
            (req.clone(), false)
        };

        let token = self.token().await?;
        // reduce_only：方向由 side（预检已取反）；开仓按 rule.side。
        let method = match prepared.side {
            Side::Buy => "private/buy",
            Side::Sell => "private/sell",
        };
        let params = serde_json::json!({
            "instrument_name": prepared.instrument,
            "amount": prepared.quantity,
            "type": "limit",
            "price": prepared.price.unwrap_or(Decimal::ZERO),
            "label": prepared.client_order_id,
            // 平仓单显式标记 reduce_only，确保仅减仓、不被当作反向开仓。
            "reduce_only": prepared.reduce_only,
        });
        let result =
            rpc::call(self.http.clone(), self.base(), method, params, Some(&token)).await?;
        let order_id = result
            .get("order")
            .and_then(|o| o.get("order_id"))
            .and_then(|x| x.as_str())
            .or_else(|| result.get("order_id").and_then(|x| x.as_str()))
            .map(str::to_string);
        Ok(OrderAck {
            accepted: true,
            client_order_id: prepared.client_order_id.clone(),
            exchange_order_id: order_id,
            status: OrderStatus::New,
            message: None,
            // 仅市价开仓被转换时回显真实限价委托；其余 None（调用方维持原存储）。
            placed_type: converted.then_some(OrderType::Limit),
            placed_price: converted.then_some(prepared.price).flatten(),
            placed_quantity: converted.then_some(prepared.quantity),
            filled_price: None,
            filled_quantity: None,
        })
    }

    async fn cancel_order(&self, instrument: &str, order: &OrderRef) -> anyhow::Result<OrderAck> {
        let token = self.token().await?;
        let currency = instrument.split('-').next().unwrap_or("BTC");
        // 撤单接口按可用单号分流：
        // - exchange_order_id → private/cancel（按 order_id 撤，返回单条）；
        // - label → private/cancel_by_label（**cancel 接口不支持 label**，
        //   传 label 会 -32602；cancel_by_label 才是按 label 撤单的端点）。
        let (method, params) = match prep::route_order_ref(order) {
            prep::OrderIdRoute::ExchangeOrderId(id) => {
                ("private/cancel", serde_json::json!({ "order_id": id }))
            }
            prep::OrderIdRoute::Label(label) => (
                "private/cancel_by_label",
                serde_json::json!({ "label": label, "currency": currency }),
            ),
        };
        let result =
            rpc::call(self.http.clone(), self.base(), method, params, Some(&token)).await?;
        // cancel 返回单条对象；cancel_by_label 返回 {cancelled: N}，无 order_id。
        let order_id = result
            .get("order_id")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        Ok(OrderAck {
            accepted: true,
            client_order_id: order.client_order_id.clone(),
            exchange_order_id: order_id,
            status: OrderStatus::Canceled,
            message: None,
            placed_type: None,
            placed_price: None,
            placed_quantity: None,
            filled_price: None,
            filled_quantity: None,
        })
    }

    async fn query_order(&self, instrument: &str, order: &OrderRef) -> crate::api::OrderLookup {
        use crate::api::OrderLookup;
        let token = match self.token().await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "deribit query: auth failed");
                return OrderLookup::Unavailable;
            }
        };
        // 主 get_order_state；仅 exchange_id 缺失时用 by_label。
        let (method, params) = match prep::route_order_ref(order) {
            prep::OrderIdRoute::ExchangeOrderId(id) => (
                "private/get_order_state",
                serde_json::json!({ "order_id": id }),
            ),
            prep::OrderIdRoute::Label(label) => (
                "private/get_order_state_by_label",
                serde_json::json!({
                    "label": label,
                    "currency": instrument.split('-').next().unwrap_or("BTC"),
                }),
            ),
        };
        let result =
            match rpc::call(self.http.clone(), self.base(), method, params, Some(&token)).await {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!(error = %e, "deribit query failed");
                    return OrderLookup::Unavailable;
                }
            };
        // by_label 返回数组：取 label 精确匹配一条；查无→NotExists。
        let order_json = match &result {
            serde_json::Value::Array(arr) => {
                match arr.iter().find(|o| {
                    o.get("label").and_then(|x| x.as_str()) == Some(order.client_order_id.as_str())
                }) {
                    Some(o) => o.clone(),
                    None => return OrderLookup::NotExists,
                }
            }
            other => other.clone(),
        };
        OrderLookup::Found(map_order_state(&order_json, instrument))
    }

    async fn get_positions(&self) -> anyhow::Result<Vec<crate::api::PositionInfo>> {
        let token = self.token().await?;
        let mut out = Vec::new();
        for currency in ["BTC", "ETH"] {
            let params = serde_json::json!({ "currency": currency, "kind": "option" });
            let result = rpc::call(
                self.http.clone(),
                self.base(),
                "private/get_positions",
                params,
                Some(&token),
            )
            .await?;
            if let Some(arr) = result.as_array() {
                for row in arr {
                    if let Some(info) = map_position(row, currency) {
                        out.push(info);
                    }
                }
            }
        }
        Ok(out)
    }

    /// 账户当前余额：按结算币种分别拉取账户摘要（与查仓同口径 BTC/ETH）。
    ///
    /// 任一币种查询失败或应答无权益字段即整体失败，避免用部分余额冒充全账户。
    async fn get_balance(&self) -> anyhow::Result<Vec<BalanceInfo>> {
        let token = self.token().await?;
        let mut out = Vec::new();
        for currency in ["BTC", "ETH"] {
            let params = serde_json::json!({ "currency": currency });
            let result = rpc::call(
                self.http.clone(),
                self.base(),
                "private/get_account_summary",
                params,
                Some(&token),
            )
            .await?;
            let info = map_account_summary_balance(&result, currency).ok_or_else(|| {
                anyhow::anyhow!("deribit 账户摘要缺少 equity/balance（currency={currency}）")
            })?;
            out.push(info);
        }
        Ok(out)
    }

    /// 错误分类委托纯函数 [`classify_deribit_error`]。
    fn classify_place_error(&self, err: &anyhow::Error) -> PlaceErrorKind {
        classify_deribit_error(err)
    }

    async fn set_leverage(&self, _instrument: &str, _leverage: u32) -> anyhow::Result<()> {
        anyhow::bail!("deribit 期权不支持设置杠杆")
    }

    async fn get_reference_price(&self, instrument: &str) -> anyhow::Result<ReferencePrice> {
        // public/ticker 无需鉴权；口径 = mark。
        let params = serde_json::json!({ "instrument_name": instrument });
        let result = rpc::call(
            self.http.clone(),
            self.base(),
            "public/ticker",
            params,
            None,
        )
        .await?;
        let mark = result
            .get("mark_price")
            .and_then(|v| match v {
                serde_json::Value::String(s) => s.parse().ok(),
                serde_json::Value::Number(_) => Decimal::from_str_exact(&v.to_string()).ok(),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("ticker missing mark_price"))?;
        Ok(ReferencePrice {
            instrument: instrument.to_string(),
            basis: PriceBasis::Mark,
            price: mark,
        })
    }
}

/// Deribit 下单错误分类（纯函数）：
/// 错误链中含 [`instant::EnsureError`]（下单**前**规格/mark 自取的确定性失败）→ Rejected；
/// 其余（真正挂单 RPC 的超时/不确定）→ Indeterminate。
pub(crate) fn classify_deribit_error(err: &anyhow::Error) -> PlaceErrorKind {
    if err.chain().any(|e| e.is::<instant::EnsureError>()) {
        return PlaceErrorKind::Rejected;
    }
    // -32602「Invalid params」不一定是"结果不确定"：其中的**业务拒绝**（合约停牌/
    // 退市、价格不符 tick 步长、数量非法）是明确的确定性失败，重发也不会成功。
    // 归类 Rejected 让订单直接落 REJECTED，不必卡 UNKNOWN 等轮询收敛。
    // 其余（超时/连接/内部错误）仍按 Indeterminate（可能已在交易所生效）。
    if let Some(rpc) = err.chain().find_map(|e| e.downcast_ref::<rpc::RpcError>()) {
        if rpc.is_invalid_params() && is_business_reject(rpc) {
            return PlaceErrorKind::Rejected;
        }
    }
    PlaceErrorKind::Indeterminate
}

/// 参数非法是否属于交易所**明确拒绝**（而非"暂时不可用/不确定"）。
///
/// 判据是 `error.data.reason`（Deribit 在 -32602 里给出具体原因）：
/// - `instrument is not open`：合约停牌/到期，明确拒；
/// - `must conform to tick size` / `price` / `amount` 相关：参数非法，明确拒。
fn is_business_reject(rpc: &rpc::RpcError) -> bool {
    let Some(data) = rpc.data.as_deref() else {
        return false;
    };
    let lower = data.to_ascii_lowercase();
    [
        "instrument is not open",
        "not open",
        "tick size",
        "conform to tick",
        "invalid price",
        "invalid amount",
        "invalid quantity",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

/// 映射订单状态 JSON 为统一 [`OrderState`]。
pub(crate) fn map_order_state(v: &serde_json::Value, instrument: &str) -> OrderState {
    let label = v.get("label").and_then(|x| x.as_str()).map(str::to_string);
    // venue 原生委托要素：供订单事件播报（通知 A）使用。
    let direction = match v.get("direction").and_then(|x| x.as_str()) {
        Some("sell") => Side::Sell,
        _ => Side::Buy,
    };
    let reduce_only = v
        .get("reduce_only")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let extra = crate::api::VenueOrderExtra {
        direction,
        reduce_only,
        amount: json_dec(v.get("amount")).unwrap_or(Decimal::ZERO),
        limit_price: json_dec(v.get("price")).unwrap_or(Decimal::ZERO),
    };
    OrderState {
        client_order_id: label,
        exchange_order_id: v
            .get("order_id")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        instrument: v
            .get("instrument_name")
            .and_then(|x| x.as_str())
            .unwrap_or(instrument)
            .to_string(),
        status: map_status(v.get("order_state").and_then(|x| x.as_str()).unwrap_or("")),
        filled_quantity: json_dec(v.get("filled_amount")).unwrap_or(Decimal::ZERO),
        average_price: json_dec(v.get("average_price")),
        // Deribit 不使用持仓方向模式（开/平仓语义与 Binance 不同）：恒 Both。
        position_side: OrderPositionSide::Both,
        venue_extra: Some(extra),
    }
}

/// `private/get_account_summary` 应答 → 统一余额快照。
///
/// 权益口径优先 `equity`（含未实现盈亏），缺失时回退 `balance`（静态余额）；
/// 权益/余额与 `available_funds` 任一缺失即视为无效应答返回 None——
/// 绝不用 0 冒充账户余额或"无可用资金"。
fn map_account_summary_balance(v: &serde_json::Value, query_currency: &str) -> Option<BalanceInfo> {
    let equity = json_dec(v.get("equity")).or_else(|| json_dec(v.get("balance")))?;
    let available = json_dec(v.get("available_funds"))?;
    Some(BalanceInfo {
        currency: v
            .get("currency")
            .and_then(|x| x.as_str())
            .unwrap_or(query_currency)
            .to_string(),
        equity,
        available,
        margin_used: json_dec(v.get("initial_margin")),
        // Deribit 的 unrealized_pl 在部分账户/旧版应答里可能缺省；缺省即 None。
        unrealized_pnl: json_dec(v.get("unrealized_pl")),
        update_ms: v.get("timestamp").and_then(|x| x.as_i64()),
    })
}

/// 映射 get_positions 一行为 [`PositionInfo`]；非 option/0 量返回 None（过滤）。
fn map_position(v: &serde_json::Value, _currency: &str) -> Option<crate::api::PositionInfo> {
    if v.get("kind").and_then(|x| x.as_str()).unwrap_or("option") != "option" {
        return None;
    }
    let size = json_dec(v.get("size"))?;
    if size == Decimal::ZERO {
        return None;
    }
    let instrument = v
        .get("instrument_name")
        .and_then(|x| x.as_str())?
        .to_string();
    let signed = if v.get("direction").and_then(|x| x.as_str()) == Some("short") {
        -size
    } else {
        size
    };
    Some(crate::api::PositionInfo {
        instrument,
        instrument_type: InstrumentType::Option,
        position_side: OrderPositionSide::Both,
        signed_quantity: signed,
        entry_price: json_dec(v.get("average_price")).unwrap_or(Decimal::ZERO),
        mark_price: json_dec(v.get("mark_price")),
        unrealized_pnl: json_dec(v.get("total_profit_loss")),
        leverage: None,
        multiplier: None,
        notional: None,
        margin: None,
        update_ms: None,
    })
}

/// Deribit order_state 串 → 领域状态；初始挂单统一 NEW。
fn map_status(raw: &str) -> OrderStatus {
    match raw.trim().to_ascii_lowercase().as_str() {
        "open" => OrderStatus::New,
        "filled" => OrderStatus::Filled,
        "rejected" => OrderStatus::Rejected,
        "cancelled" | "canceled" => OrderStatus::Canceled,
        _ => OrderStatus::Unknown,
    }
}

fn json_dec(v: Option<&serde_json::Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        serde_json::Value::String(s) => s.parse().ok(),
        serde_json::Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

// =====================================================================
// 账户事件流：私有 WS 订阅参数（纯函数）+ AccountEventStream 委托
// =====================================================================

/// 账户私有 WS 地址（随账户 testnet；与公共行情主网不同）。
///
/// 协议必须是 `wss://`（不能沿用 REST 的 `https://`，否则 tungstenite 直接拒绝）；
/// 路径与 Go 服务 / 官方文档一致，**不带结尾斜杠**：
/// 测试网 `wss://test.deribit.com/ws/api/v2`，正式网 `wss://www.deribit.com/ws/api/v2`。
///
/// 注：迁移期代理出口偶发对该路径返回 404（实测与是否带尾斜杠无关、会随时间翻转），
/// 由上层重连退避兜住，不在此处改路径迁就。
pub(crate) fn ws_url(testnet: bool) -> String {
    let host = rpc::rest_base(testnet).trim_start_matches("https://");
    format!("wss://{host}/ws/api/v2")
}

/// 四个私有频道：orders/changes × BTC/ETH（原始订阅形态）。
pub(crate) fn private_channels() -> Vec<String> {
    let mut out = Vec::new();
    for currency in ["BTC", "ETH"] {
        out.push(format!("user.orders.option.{currency}.raw"));
        out.push(format!("user.changes.option.{currency}.raw"));
    }
    out
}

/// `private/subscribe` 的请求参数：携带频道列表与 access_token。
pub(crate) fn subscribe_params(channels: &[String], access_token: &str) -> serde_json::Value {
    serde_json::json!({
        "channels": channels,
        "access_token": access_token,
    })
}

#[async_trait]
impl AccountEventStream for DeribitUser {
    async fn subscribe_account_events(
        &self,
    ) -> anyhow::Result<futures_util::stream::BoxStream<'static, crate::api::AccountEvent>> {
        use futures_util::future::BoxFuture;

        // 建连 + 订阅的运行循环在 user_stream；token 以供应商注入，
        // **每轮重连现取**（public/auth），避免旧 token 过期后订阅被静默拒。
        let http = self.http.clone();
        let base = self.base().to_string();
        let client_id = self.client_id.clone();
        let client_secret = self.client_secret.clone();
        let provider: crate::deribit::user_stream::TokenProvider =
            Arc::new(move || -> BoxFuture<'static, anyhow::Result<String>> {
                let (http, base) = (http.clone(), base.clone());
                let (client_id, client_secret) = (client_id.clone(), client_secret.clone());
                Box::pin(
                    async move { fetch_auth_token(&http, &base, &client_id, &client_secret).await },
                )
            });
        let conn_fn: crate::deribit::user_stream::ConnFn = Arc::new(
            |url,
             channels,
             token|
             -> BoxFuture<
                'static,
                anyhow::Result<futures_util::stream::BoxStream<'static, crate::api::AccountEvent>>,
            > { Box::pin(crate::deribit::user_stream::run_conn(url, channels, token)) },
        );
        let url = ws_url(self.testnet);
        let channels = private_channels();
        crate::deribit::user_stream::connect(url, channels, provider, conn_fn)
    }
}

/// 现取 access_token（client_credentials）：`DeribitUser::token` 与订阅 token
/// 供应商共用的唯一实现（消除重复；供应商闭包需要 'static 故拆为自由函数）。
async fn fetch_auth_token(
    http: &Client,
    base: &str,
    client_id: &str,
    client_secret: &str,
) -> anyhow::Result<String> {
    let result = rpc::call(
        http.clone(),
        base,
        "public/auth",
        rpc::auth_params(client_id, client_secret),
        None,
    )
    .await?;
    result
        .get("access_token")
        .and_then(|x| x.as_str())
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("public/auth missing access_token"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    #[test]
    fn ensure_error_is_classified_rejected() {
        // 下单前规格/mark 自取的确定性失败 → Rejected。
        let err = anyhow::Error::new(instant::EnsureError::MarkMissing);
        assert_eq!(classify_deribit_error(&err), PlaceErrorKind::Rejected);
    }

    #[test]
    fn non_ensure_error_is_classified_indeterminate() {
        // 真正挂单 RPC 的不确定错误 → Indeterminate。
        let err = anyhow::anyhow!("rpc timeout");
        assert_eq!(classify_deribit_error(&err), PlaceErrorKind::Indeterminate);
    }

    /// -32602 + reason="instrument is not open"：交易所明确拒单（合约停牌/退市），
    /// 不能算作"结果不确定"，否则订单卡 UNKNOWN 需靠轮询收敛。
    #[test]
    fn invalid_params_instrument_not_open_is_classified_rejected() {
        let rpc = rpc::RpcError {
            code: -32602,
            message: "Invalid params".into(),
            data: Some(r#"{"reason":"instrument is not open","param":"instrument_name"}"#.into()),
        };
        let err = anyhow::Error::new(rpc);
        assert_eq!(classify_deribit_error(&err), PlaceErrorKind::Rejected);
    }

    /// 非拒单类错误（如网络/超时）保持 Indeterminate。
    #[test]
    fn non_reject_rpc_error_stays_indeterminate() {
        let rpc = rpc::RpcError {
            code: -32603,
            message: "Internal error".into(),
            data: None,
        };
        let err = anyhow::Error::new(rpc);
        assert_eq!(classify_deribit_error(&err), PlaceErrorKind::Indeterminate);
    }

    #[test]
    fn order_state_open_maps_to_new() {
        let v = serde_json::json!({
            "order_id": "ETH-331562", "label": "0xclient",
            "instrument_name": "BTC-1", "order_state": "open",
            "filled_amount": 0, "average_price": 0
        });
        let s = map_order_state(&v, "BTC-1");
        assert_eq!(s.status, OrderStatus::New);
        assert_eq!(s.exchange_order_id, Some("ETH-331562".into()));
        assert_eq!(s.client_order_id, Some("0xclient".into()));
    }

    #[test]
    fn ws_url_uses_wss_and_api_v2() {
        // 私有 WS 不能用 REST 的 https://，且入口必须是 /ws/api/v2。
        assert_eq!(ws_url(true), "wss://test.deribit.com/ws/api/v2");
        assert_eq!(ws_url(false), "wss://www.deribit.com/ws/api/v2");
    }

    #[test]
    fn position_short_maps_signed_and_filters_zero() {
        let v = serde_json::json!({
            "instrument_name": "BTC-1", "kind": "option",
            "size": 1, "direction": "short",
            "average_price": 0.4, "mark_price": 0.5, "total_profit_loss": -0.1
        });
        let p = map_position(&v, "BTC").expect("mapped");
        assert_eq!(p.signed_quantity, dec("-1"));
        assert_eq!(p.entry_price, dec("0.4"));
        assert_eq!(p.mark_price, Some(dec("0.5")));
        assert_eq!(p.unrealized_pnl, Some(dec("-0.1")));

        let zero = serde_json::json!({"instrument_name":"X","kind":"option","size":0});
        assert!(map_position(&zero, "BTC").is_none());
        let not_option = serde_json::json!({"instrument_name":"X","kind":"future","size":1});
        assert!(map_position(&not_option, "BTC").is_none());
    }

    #[test]
    fn account_summary_maps_balance_fields() {
        // Arrange：完整账户摘要（BTC）。
        let v = serde_json::json!({
            "currency": "BTC",
            "equity": 1.25,
            "balance": 1.20,
            "available_funds": 0.80,
            "initial_margin": 0.45,
            "unrealized_pl": 0.05,
            "timestamp": 1_731_081_600_000i64
        });

        // Act
        let b = map_account_summary_balance(&v, "BTC").expect("应有余额");

        // Assert：逐字段映射；权益取 equity 而非 balance。
        assert_eq!(b.currency, "BTC");
        assert_eq!(b.equity, dec("1.25"));
        assert_eq!(b.available, dec("0.80"));
        assert_eq!(b.margin_used, Some(dec("0.45")));
        assert_eq!(b.unrealized_pnl, Some(dec("0.05")));
        assert_eq!(b.update_ms, Some(1_731_081_600_000));
    }

    #[test]
    fn account_summary_falls_back_to_balance_and_query_currency() {
        // Arrange：equity/currency 缺失（旧版应答或字段裁剪）。
        let v = serde_json::json!({
            "balance": 2.5,
            "available_funds": 2.0
        });

        // Act
        let b = map_account_summary_balance(&v, "ETH").expect("应回退 balance");

        // Assert：权益回退 balance，币种回退查询币种，可选字段为 None。
        assert_eq!(b.currency, "ETH");
        assert_eq!(b.equity, dec("2.5"));
        assert_eq!(b.available, dec("2.0"));
        assert_eq!(b.margin_used, None);
        assert_eq!(b.unrealized_pnl, None);
        assert_eq!(b.update_ms, None);
    }

    #[test]
    fn account_summary_without_available_funds_is_none() {
        // 可用资金缺失：无效应答，绝不能返回 available=0。
        let v = serde_json::json!({"currency": "BTC", "equity": 1.25});
        assert!(map_account_summary_balance(&v, "BTC").is_none());
    }

    #[test]
    fn account_summary_without_equity_or_balance_is_none() {
        // 既无 equity 也无 balance：视为无效应答，绝不编造零余额。
        let v = serde_json::json!({"currency": "BTC", "available_funds": 1.0});
        assert!(map_account_summary_balance(&v, "BTC").is_none());
    }
}
