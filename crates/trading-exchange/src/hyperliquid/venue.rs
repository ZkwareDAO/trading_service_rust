//! Hyperliquid 用户主体（一套 EVM 地址/私钥）：实现 [`ExchangeApi`] + 账户事件流。
//!
//! 职责接线（计算均在纯模块，签名在 signature）：
//! - 下单：读规则行取 asset 索引；市价单以 mid±slippage 的 IOC 限价、数量按步长对齐，
//!   限价单按 GTC；签名后 POST /exchange；
//! - 撤单：首选 cancelByCloid（asset+cloid）；
//! - 查单：queryOrderByOid（先 cloid 后 oid）；
//! - 持仓：clearinghouseState；杠杆：updateLeverage；参考价：allMids→mid；
//! - 账户私有 WS：orderUpdates + clearinghouseState（见 user_stream）。
//!
//! Hyperliquid VenueProvider（用户数据流/行情）。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use trading_core::order_rule::OrderRuleTable;
use trading_models::{Instrument, InstrumentType, MarketKind, OrderStatus, OrderType, Side, Venue};

use crate::api::{
    AccountEventStream, BalanceInfo, ExchangeApi, OrderAck, OrderPositionSide, OrderRef,
    OrderState, PlaceErrorKind, PlaceOrderRequest, PriceBasis, ReferencePrice,
};
use crate::hyperliquid::endpoint;
use crate::hyperliquid::fills;
use crate::hyperliquid::pricing;
use crate::hyperliquid::signature::{self, ActionsWire};
use crate::hyperliquid::user_stream;

/// 交易所规范名 / grouping 常量。
pub(crate) const EXCHANGE: &str = "hyperliquid";
const GROUPING: &str = "na";

// =====================================================================
// 纯解析：下单状态 / clearinghouse 仓位
// =====================================================================

/// 下单三态（resting / filled / error）。
#[derive(Debug, Clone)]
pub(crate) enum PlaceOutcome {
    Resting {
        oid: u64,
    },
    Filled {
        oid: u64,
        avg_px: Decimal,
        total_sz: Decimal,
    },
}

/// 解析下单状态对象（`data.statuses` 内的单项）；error → 错误。
pub(crate) fn parse_place_status(v: &Value) -> anyhow::Result<PlaceOutcome> {
    if let Some(e) = v.get("error").and_then(|x| x.as_str()) {
        anyhow::bail!("hyperliquid 拒绝下单：{e}");
    }
    if let Some(r) = v.get("resting") {
        let oid = r.get("oid").and_then(|x| x.as_u64()).unwrap_or(0);
        return Ok(PlaceOutcome::Resting { oid });
    }
    if let Some(f) = v.get("filled") {
        let oid = f.get("oid").and_then(|x| x.as_u64()).unwrap_or(0);
        let avg_px = json_dec(f.get("avgPx")).unwrap_or(Decimal::ZERO);
        let total_sz = json_dec(f.get("totalSz")).unwrap_or(Decimal::ZERO);
        return Ok(PlaceOutcome::Filled {
            oid,
            avg_px,
            total_sz,
        });
    }
    anyhow::bail!("无法识别的下单状态：{v}")
}

/// 下单状态 → OrderAck：`placed_price/placed_quantity` 只表示实际发出的 IOC/GTC
/// 委托要素（`limit_px`/对齐后数量）；立即成交的真实 `avgPx/totalSz` 放
/// `filled_price/filled_quantity`，两者不得混用。
fn place_outcome_to_ack(
    req: &PlaceOrderRequest,
    limit_px: Decimal,
    quantity: Decimal,
    outcome: PlaceOutcome,
) -> OrderAck {
    let (oid, status, filled_price, filled_quantity) = match outcome {
        PlaceOutcome::Resting { oid } => (oid, OrderStatus::New, None, None),
        PlaceOutcome::Filled {
            oid,
            avg_px,
            total_sz,
        } => (
            oid,
            OrderStatus::Filled,
            (avg_px > Decimal::ZERO).then_some(avg_px),
            (total_sz > Decimal::ZERO).then_some(total_sz),
        ),
    };
    OrderAck {
        accepted: true,
        client_order_id: req.client_order_id.clone(),
        exchange_order_id: Some(oid.to_string()),
        status,
        message: None,
        placed_type: (req.order_type == OrderType::Market).then_some(OrderType::Limit),
        placed_price: Some(limit_px),
        placed_quantity: Some(quantity),
        filled_price,
        filled_quantity,
    }
}

/// 解析 clearinghouse `assetPositions` 单项（`{type,position}`）；0 量/畸形 → None。
///
/// `mark`：由调用方（`get_positions`）按 coin 从另调的 `allMids` 取到的当前价；
/// `clearinghouseState` 本身不回当前价，无补价时传 [`None`]，不得臆造。
pub(crate) fn map_clearing_position(
    item: &Value,
    mark: Option<Decimal>,
) -> Option<crate::api::PositionInfo> {
    let pos = item.get("position")?;
    let coin = pos.get("coin").and_then(|x| x.as_str())?;
    let signed = json_dec(pos.get("szi"))?;
    if signed == Decimal::ZERO {
        return None;
    }
    Some(crate::api::PositionInfo {
        instrument: coin.to_string(),
        instrument_type: InstrumentType::Futures,
        position_side: OrderPositionSide::Both,
        signed_quantity: signed,
        entry_price: json_dec(pos.get("entryPx")).unwrap_or(Decimal::ZERO),
        mark_price: mark,
        unrealized_pnl: json_dec(pos.get("unrealizedPnl")),
        leverage: pos
            .get("leverage")
            .and_then(|l| l.get("value"))
            .and_then(|x| x.as_u64()),
        multiplier: None,
        notional: json_dec(pos.get("positionValue")),
        margin: json_dec(pos.get("marginUsed")),
        update_ms: None,
    })
}

/// JSON 值（字符串或数字）→ Decimal；null/非法 → None。
pub(crate) fn json_dec(v: Option<&Value>) -> Option<Decimal> {
    v.and_then(|x| match x {
        Value::String(s) => s.parse().ok(),
        Value::Number(_) => Decimal::from_str_exact(&x.to_string()).ok(),
        _ => None,
    })
}

/// 解析 `allMids` 响应（顶层对象 `{"BTC":"80000", ...}`）→ `coin -> mid` map。
/// 非法/缺失字段直接跳过，绝不因单项异常而失败。
pub(crate) fn parse_all_mids(v: &Value) -> HashMap<String, Decimal> {
    let mut mids = HashMap::new();
    if let Some(obj) = v.as_object() {
        for (coin, val) in obj {
            if let Some(price) = json_dec(Some(val)) {
                mids.insert(coin.clone(), price);
            }
        }
    }
    mids
}

/// `clearinghouseState` → 统一余额快照（永续账户以 USDC 计价）。
///
/// 账户价值取 `marginSummary.accountValue`；可用取顶层 `withdrawable`；
/// 占用保证金取 `marginSummary.totalMarginUsed`。`accountValue` 或 `withdrawable`
/// 缺失即视为无效应答返回 None——绝不用 0 冒充账户余额或"无可用资金"。
pub(crate) fn map_clearinghouse_balance(v: &Value) -> Option<BalanceInfo> {
    let summary = v.get("marginSummary")?;
    let equity = json_dec(summary.get("accountValue"))?;
    let available = json_dec(v.get("withdrawable"))?;
    Some(BalanceInfo {
        currency: "USDC".to_string(),
        equity,
        available,
        margin_used: json_dec(summary.get("totalMarginUsed")),
        // marginSummary 无未实现盈亏独立字段；统一模型留 None，不臆造。
        unrealized_pnl: None,
        update_ms: v.get("time").and_then(|x| x.as_i64()),
    })
}

// =====================================================================
// 用户主体
// =====================================================================

/// Hyperliquid 用户主体：一套 EVM 地址 / 私钥。
pub(crate) struct HyperliquidUser {
    http: Client,
    rules: Arc<OrderRuleTable>,
    quotes: Arc<trading_core::quote::QuoteTable>,
    signer: signature::Signer,
    /// 用户钱包地址（= account.csv 的 api_key）。Hyperliquid 要求以此为
    /// `user` 字段，且原样保留大小写；不由私钥重新推导。
    address: String,
    testnet: bool,
    slippage: Decimal,
}

/// POST `/info` 到当前网络端点（公开/带 user 的只读查询）。
async fn post_info_at(http: &Client, testnet: bool, body: Value) -> anyhow::Result<Value> {
    let (info_url, _, _) = endpoint::user_endpoints(testnet);
    let resp = http
        .post(info_url)
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    Ok(resp.json().await?)
}

impl HyperliquidUser {
    /// 构造：注入共享 HTTP/规则/行情、钱包地址（api_key）、十六进制私钥、
    /// 选网与市价滑点。私钥仅用于签名，user 地址一律用 `account_addr`。
    pub(crate) fn new(
        http: Client,
        rules: Arc<OrderRuleTable>,
        quotes: Arc<trading_core::quote::QuoteTable>,
        account_addr: &str,
        secret: &str,
        testnet: bool,
        slippage: Decimal,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            http,
            rules,
            quotes,
            signer: signature::Signer::from_secret_hex(secret)?,
            address: account_addr.trim().to_string(),
            testnet,
            slippage,
        })
    }

    /// 用户钱包地址（原样大小写），作为下单/查单/查仓的 `user`。
    pub(crate) fn user_address(&self) -> &str {
        &self.address
    }

    /// 读规则行：key 用原生裸币名 + 本主体所在网络（主/测试网 asset index 不同）。
    fn rule_row(&self, coin: &str) -> Option<Arc<trading_models::OrderRule>> {
        let key = trading_models::OrderRuleKey::with_network(
            EXCHANGE,
            InstrumentType::Futures,
            coin,
            self.testnet,
        );
        self.rules.get(&key)
    }

    /// 从规则行 extra 取 asset 整数索引。
    fn asset_index(row: &trading_models::OrderRule) -> Option<u32> {
        row.extra.get("asset_index")?.parse().ok()
    }

    /// 从内存行情读某币中间价（市价 IOC 基准）。
    fn mid_of(&self, coin: &str) -> Option<Decimal> {
        let q = self.quotes.get(&Instrument::new(
            Venue::Hyperliquid,
            MarketKind::Futures,
            coin,
        ))?;
        q.mid
    }

    /// POST /info（公开/带 user 的查询），返回 JSON。
    async fn post_info(&self, body: Value) -> anyhow::Result<Value> {
        post_info_at(&self.http, self.testnet, body).await
    }

    /// 提交已签名 action 到 /exchange，返回 statuses 数组。
    async fn submit_action(&self, action: ActionsWire) -> anyhow::Result<Vec<Value>> {
        let nonce = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let conn = signature::connection_id(&action, nonce, None)?;
        let parts = self.signer.sign_l1_parts(conn, !self.testnet)?;
        // 请求体：action（短字段名）+ nonce + signature 分片；本期不使用 vault。
        let payload = serde_json::json!({
            "action": serde_json::to_value(&action)?,
            "nonce": nonce,
            "signature": {"r": parts.r, "s": parts.s, "v": parts.v},
        });
        let (_, exchange_url, _) = endpoint::user_endpoints(self.testnet);
        let resp = self.http.post(exchange_url).json(&payload).send().await?;
        // 顶层信封：{status:"ok"/"err", response:{data:{statuses:[...]}}。
        let env: Value = resp.json().await?;
        if env.get("status").and_then(|x| x.as_str()) == Some("err") {
            let msg = env.get("response").cloned().unwrap_or(env);
            anyhow::bail!("hyperliquid 拒绝请求：{msg}");
        }
        let statuses = env
            .pointer("/response/data/statuses")
            .and_then(|x| x.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(statuses)
    }

    /// 拉取全市场中间价 `allMids`，解析成 `coin -> mid` map（给 clearinghouse 仓位补当前价）。
    /// 仅告警并返回空 map，绝不因补价失败而阻断对账主流程。
    async fn fetch_all_mids(&self) -> HashMap<String, Decimal> {
        match self.post_info(serde_json::json!({"type":"allMids"})).await {
            Ok(v) => parse_all_mids(&v),
            Err(e) => {
                tracing::warn!(error = %e, "hyperliquid allMids 拉取失败：仓位快照缺补价");
                HashMap::new()
            }
        }
    }
}

#[async_trait]
impl ExchangeApi for HyperliquidUser {
    fn exchange(&self) -> &str {
        EXCHANGE
    }

    async fn place_order(&self, req: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
        let coin = req.instrument.trim();
        let row = self
            .rule_row(coin)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid 规则未就绪（asset 索引未知）：{coin}"))?;
        let asset = Self::asset_index(&row)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid asset 索引缺失：{coin}"))?;

        // 数量按步长向下对齐（不足一步直接拒，避免发出 0 量单）。
        let quantity = pricing::align_size(req.quantity, row.qty_step);
        if quantity <= Decimal::ZERO {
            anyhow::bail!("下单数量不足最小步长 {}：{coin}", row.qty_step);
        }

        // 市价单：mid 放滑点 → IOC；限价单：委托价 → GTC。
        let (limit_px, tif) = match req.order_type {
            OrderType::Market => {
                let mid = self
                    .mid_of(coin)
                    .ok_or_else(|| anyhow::anyhow!("hyperliquid mid 行情未就绪：{coin}"))?;
                let px = pricing::market_limit_price(mid, req.side == Side::Buy, self.slippage);
                (px, "Ioc")
            }
            OrderType::Limit => {
                let px = req
                    .price
                    .ok_or_else(|| anyhow::anyhow!("限价单必须提供价格：{coin}"))?;
                (px, "Gtc")
            }
            other => anyhow::bail!("hyperliquid 不支持的订单类型：{other:?}"),
        };

        let action = ActionsWire::Order(signature::BulkOrderWire {
            orders: vec![signature::OrderWire {
                asset,
                is_buy: req.side == Side::Buy,
                // 价格 / 数量字符串去尾随零：保证 msgpack 哈希与服务端重构一致。
                limit_px: pricing::wire_normalize(limit_px),
                sz: pricing::wire_normalize(quantity),
                reduce_only: req.reduce_only,
                order_type: signature::OrderTypeWire::Limit {
                    tif: tif.to_string(),
                },
                cloid: Some(req.client_order_id.clone()),
            }],
            grouping: GROUPING.to_string(),
            builder: None,
        });

        let statuses = self.submit_action(action).await?;
        let first = statuses
            .first()
            .ok_or_else(|| anyhow::anyhow!("hyperliquid 未返回下单状态：{coin}"))?;
        let outcome = parse_place_status(first).map_err(|e| {
            // 仅留痕：交易所拒单原因原样记录，错误继续向下传播，不改变任何业务处理。
            tracing::warn!(error = %e, coin, "hyperliquid 下单被交易所拒绝");
            e
        })?;
        Ok(place_outcome_to_ack(req, limit_px, quantity, outcome))
    }

    fn classify_place_error(&self, err: &anyhow::Error) -> PlaceErrorKind {
        // 由本适配器在请求前/状态解析产出的确定性拒绝 → Rejected；
        // 网络/超时等不确定错误保持 Indeterminate。
        let rejected = err.to_string().contains("hyperliquid 拒绝")
            || err.to_string().contains("规则未就绪")
            || err.to_string().contains("hyperliquid 拒绝下单");
        if rejected {
            PlaceErrorKind::Rejected
        } else {
            PlaceErrorKind::Indeterminate
        }
    }

    async fn cancel_order(&self, instrument: &str, order: &OrderRef) -> anyhow::Result<OrderAck> {
        let coin = instrument.trim();
        let row = self
            .rule_row(coin)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid 规则未就绪，无法撤单：{coin}"))?;
        let asset = Self::asset_index(&row)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid asset 索引缺失：{coin}"))?;
        // 首选 cancelByCloid（asset + cloid）。
        let action = ActionsWire::CancelByCloid(signature::BulkCancelCloidWire {
            cancels: vec![signature::CancelCloidItem {
                asset,
                cloid: order.client_order_id.clone(),
            }],
        });
        self.submit_action(action).await?;
        Ok(OrderAck {
            accepted: true,
            client_order_id: order.client_order_id.clone(),
            exchange_order_id: None,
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
        // 官方口径用 orderStatus（旧名 queryOrderByOid 会被服务端 422）；
        // oid 字段既接受整数交易所 oid，也接受 cloid 字符串。首选 cloid。
        query_order_by_ref(
            &self.http,
            self.user_address(),
            self.testnet,
            &order.client_order_id,
            order.exchange_order_id.as_deref(),
            instrument.trim(),
        )
        .await
    }

    async fn get_positions(&self) -> anyhow::Result<Vec<crate::api::PositionInfo>> {
        let body = serde_json::json!({
            "type": "clearinghouseState",
            "user": self.user_address(),
        });
        // clearinghouseState 本身不回当前价：另调一次 allMids，两者并行。
        // allMids 失败不得阻断主对账（仅缺补价），失败退化为空 map，由行情 tick/merge 防御兜底。
        let clearing = self.post_info(body);
        let mids_fut = self.fetch_all_mids();
        let (env, mids) = tokio::join!(clearing, mids_fut);
        let env = env?;

        let mut out = Vec::new();
        if let Some(items) = env.get("assetPositions").and_then(|x| x.as_array()) {
            for item in items {
                // 按 coin 从 allMids 取当前价补入（缺该币则 None）。
                let coin = item
                    .get("position")
                    .and_then(|p| p.get("coin"))
                    .and_then(|x| x.as_str());
                let mark = coin.and_then(|c| mids.get(c)).copied();
                if let Some(info) = map_clearing_position(item, mark) {
                    out.push(info);
                }
            }
        }
        Ok(out)
    }

    /// 账户当前余额：复用 clearinghouseState（无需 allMids 补价）。
    async fn get_balance(&self) -> anyhow::Result<Vec<BalanceInfo>> {
        let body = serde_json::json!({
            "type": "clearinghouseState",
            "user": self.user_address(),
        });
        let env = self.post_info(body).await?;
        let info = map_clearinghouse_balance(&env).ok_or_else(|| {
            anyhow::anyhow!("hyperliquid 清算所状态缺少 marginSummary.accountValue")
        })?;
        Ok(vec![info])
    }

    async fn set_leverage(&self, instrument: &str, leverage: u32) -> anyhow::Result<()> {
        let coin = instrument.trim();
        let row = self
            .rule_row(coin)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid 规则未就绪，无法改杠杆：{coin}"))?;
        let asset = Self::asset_index(&row)
            .ok_or_else(|| anyhow::anyhow!("hyperliquid asset 索引缺失：{coin}"))?;
        let action = ActionsWire::UpdateLeverage(signature::UpdateLeverageWire {
            asset,
            is_cross: true,
            leverage,
        });
        self.submit_action(action).await?;
        Ok(())
    }

    async fn get_reference_price(&self, instrument: &str) -> anyhow::Result<ReferencePrice> {
        let coin = instrument.trim();
        // allMids 一次返回全市场 map，取本币 mid。
        let env = self
            .post_info(serde_json::json!({"type":"allMids"}))
            .await?;
        let price = json_dec(env.get(coin))
            .ok_or_else(|| anyhow::anyhow!("hyperliquid allMids 无该币价格：{coin}"))?;
        Ok(ReferencePrice {
            instrument: coin.to_string(),
            basis: PriceBasis::Mid,
            price,
        })
    }
}

#[async_trait]
impl AccountEventStream for HyperliquidUser {
    async fn subscribe_account_events(
        &self,
    ) -> anyhow::Result<futures_util::stream::BoxStream<'static, crate::api::AccountEvent>> {
        let address = self.user_address().to_string();
        let (_, _, ws_url) = endpoint::user_endpoints(self.testnet);
        let resolver: Arc<dyn user_stream::FillPriceResolver> = Arc::new(HlFillResolver {
            http: self.http.clone(),
            address: self.address.clone(),
            testnet: self.testnet,
        });
        crate::hyperliquid::user_stream::connect(ws_url, address, resolver)
    }
}

/// WS 终态回报的真实成交均价解析：只读 `/info userFillsByTime` 按 `oid` 聚合。
struct HlFillResolver {
    http: Client,
    address: String,
    testnet: bool,
}

#[async_trait]
impl user_stream::FillPriceResolver for HlFillResolver {
    async fn resolve_fill_avg(
        &self,
        oid: u64,
        order_ts_ms: Option<i64>,
        expected_qty: Option<Decimal>,
    ) -> anyhow::Result<Option<Decimal>> {
        fetch_order_fill_avg(
            &self.http,
            &self.address,
            self.testnet,
            oid,
            order_ts_ms,
            expected_qty,
        )
        .await
    }

    async fn resolve_terminal_via_rest(&self, state: &OrderState) -> Option<OrderState> {
        let query_oid = state
            .client_order_id
            .as_deref()
            .or(state.exchange_order_id.as_deref())?;
        match query_order_by_ref(
            &self.http,
            &self.address,
            self.testnet,
            query_oid,
            state.exchange_order_id.as_deref(),
            &state.instrument,
        )
        .await
        {
            crate::api::OrderLookup::Found(rest) if rest.status.is_terminal() => Some(rest),
            _ => None,
        }
    }
}

/// 查询订单终态（`/info orderStatus`）：终态缺真实成交明细时返回 `Unavailable`。
async fn query_order_by_ref(
    http: &Client,
    address: &str,
    testnet: bool,
    query_oid: &str,
    known_eid: Option<&str>,
    coin: &str,
) -> crate::api::OrderLookup {
    use crate::api::OrderLookup;
    let body = serde_json::json!({
        "type": "orderStatus",
        "user": address,
        "oid": query_oid,
    });
    match post_info_at(http, testnet, body).await {
        Ok(v) if !v.is_null() => {
            let mut state = map_query_order(&v, coin);
            if terminal_order_needs_fill_price(&state) {
                let oid = resolve_query_oid(&state, known_eid);
                let fetched = match oid {
                    Some(oid) => {
                        let ts = query_order_ts_ms(&v);
                        fetch_order_fill_avg(
                            http,
                            address,
                            testnet,
                            oid,
                            ts,
                            Some(state.filled_quantity),
                        )
                        .await
                    }
                    None => Ok(None),
                };
                if let Err(e) = &fetched {
                    tracing::warn!(
                        cid = %query_oid,
                        error = %e,
                        "hyperliquid 成交明细分页查询失败，拒绝用可能截断的子集计算均价"
                    );
                }
                if !apply_query_fill_price(&mut state, fetched) {
                    tracing::warn!(
                        cid = %query_oid,
                        exchange_order_id = ?state.exchange_order_id,
                        "hyperliquid 查单终态缺少可核对的成交明细，暂不收敛"
                    );
                    return OrderLookup::Unavailable;
                }
            }
            OrderLookup::Found(state)
        }
        Ok(_) => OrderLookup::NotExists,
        Err(e) => {
            tracing::warn!(error = %e, "hyperliquid 查单失败");
            OrderLookup::Unavailable
        }
    }
}

/// `oid` 文本（可能带引号/空白）→ u64。
fn parse_oid_u64(raw: &str) -> Option<u64> {
    raw.trim().trim_matches('"').trim().parse().ok()
}

/// 解析用于成交查询的 oid：优先交易所订单号；无效时回退本地已知订单号
/// （避免带引号/异常字符串挡住 fallback）。
fn resolve_query_oid(state: &OrderState, fallback_eid: Option<&str>) -> Option<u64> {
    state
        .exchange_order_id
        .as_deref()
        .and_then(parse_oid_u64)
        .or_else(|| fallback_eid.and_then(parse_oid_u64))
}

/// `userFillsByTime` 时间窗：`startTime` 取订单时间/默认早 60s 再留 1s 余量；
/// `endTime` 省略交由服务端取当前时间，避免本机时钟偏差截掉刚成交的 fills；
/// 不把 `startTime` 压到本机 `now`（订单时间晚于本机时钟时仍保留下界）。
fn fill_query_window(order_ts_ms: Option<i64>, now_ms: i64) -> (i64, Option<i64>) {
    let base = order_ts_ms.unwrap_or_else(|| now_ms.saturating_sub(60_000));
    (base.saturating_sub(1_000), None)
}

fn fill_query_body(address: &str, start_ms: i64, end_ms: Option<i64>) -> Value {
    let mut body = serde_json::json!({
        "type": "userFillsByTime",
        "user": address,
        "startTime": start_ms,
    });
    if let Some(end) = end_ms {
        body["endTime"] = serde_json::json!(end);
    }
    body
}

/// 查询某订单的成交均价：官方 `/info userFillsByTime`，按 `oid` 聚合 `px×sz` 的 VWAP。
async fn fetch_order_fill_avg(
    http: &Client,
    address: &str,
    testnet: bool,
    oid: u64,
    order_ts_ms: Option<i64>,
    expected_qty: Option<Decimal>,
) -> anyhow::Result<Option<Decimal>> {
    let now = chrono::Utc::now().timestamp_millis();
    let (start, end) = fill_query_window(order_ts_ms, now);
    let http = http.clone();
    fetch_order_fill_avg_with(oid, expected_qty, address, start, end, move |body| {
        let http = http.clone();
        async move { post_info_at(&http, testnet, body).await }
    })
    .await
}

/// 分页拉取完整成交后聚合 VWAP。
///
/// 官方 `userFillsByTime` 单页最多 2000 条、仅保留最近 10000 条且未声明排序：
/// - 满页（`raw_len >= 2000`）时校验整页可解析、时间单调、带 tid，按时间窗
///   重叠边界分页并用 tid 去重；
/// - 分页无进展、乱序/缺时间、满页非法行、5 页（10000 条）仍满页、或聚合数量
///   少于订单已知成交量时返回 Err，禁止用可能被截断的子集计算 VWAP；
/// - 若已知订单成交量且当前累计已覆盖，可提前结束（避免无谓翻完 10000 条）。
async fn fetch_order_fill_avg_with<F, Fut>(
    oid: u64,
    expected_qty: Option<Decimal>,
    address: &str,
    start_ms: i64,
    end_ms: Option<i64>,
    mut fetch_page: F,
) -> anyhow::Result<Option<Decimal>>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Value>>,
{
    let mut start = start_ms;
    let mut end = end_ms;
    let mut all: Vec<fills::Fill> = Vec::new();
    let mut seen_tids: HashSet<String> = HashSet::new();
    let mut page_no = 0usize;
    loop {
        page_no += 1;
        let body = fill_query_body(address, start, end);
        let v = fetch_page(body).await?;
        let raw_len = v.as_array().map(|a| a.len()).unwrap_or(0);
        let page_fills = fills::parse_user_fills(&v);
        let truncated = raw_len >= fills::FILLS_PAGE_LIMIT;
        if truncated && page_fills.len() != raw_len {
            anyhow::bail!("userFillsByTime 满页含非法成交行，无法保证分页完整");
        }
        let mut added = 0usize;
        for fill in &page_fills {
            match &fill.tid {
                Some(tid) => {
                    if !seen_tids.insert(tid.clone()) {
                        continue;
                    }
                }
                None if truncated => {
                    anyhow::bail!("userFillsByTime 满页成交缺少 tid，无法安全分页去重");
                }
                None => {}
            }
            all.push(fill.clone());
            added += 1;
        }
        if let Some(expected) = expected_qty.filter(|q| *q > Decimal::ZERO) {
            if let Some(agg) = fills::aggregate_fill_price(&all, oid) {
                if agg.quantity >= expected {
                    return Ok(Some(agg.avg_price));
                }
            }
        }
        if !truncated {
            break;
        }
        if added == 0 {
            anyhow::bail!("userFillsByTime 分页无新增成交，无法保证完整");
        }
        if page_no >= fills::FILLS_MAX_PAGES {
            anyhow::bail!(
                "userFillsByTime 满页分页达上限（{} 条 / {} 页），无法保证完整",
                fills::FILLS_TOTAL_LIMIT,
                fills::FILLS_MAX_PAGES
            );
        }
        let order = fills::fill_page_order(&page_fills)
            .ok_or_else(|| anyhow::anyhow!("userFillsByTime 满页时间乱序或缺失，无法分页"))?;
        let (next_start, next_end) = fills::next_fill_window(order, &page_fills, start, end)
            .ok_or_else(|| anyhow::anyhow!("userFillsByTime 分页时间窗无法推进"))?;
        if next_start == start && next_end == end {
            anyhow::bail!("userFillsByTime 分页时间窗未变化，无法保证完整");
        }
        start = next_start;
        end = next_end;
    }
    let agg = fills::aggregate_fill_price(&all, oid);
    if let (Some(expected), Some(agg)) = (expected_qty.filter(|q| *q > Decimal::ZERO), &agg) {
        if agg.quantity < expected {
            anyhow::bail!(
                "userFillsByTime 成交数量 {} 小于订单成交量 {}，可能被截断",
                agg.quantity,
                expected
            );
        }
    }
    Ok(agg.map(|a| a.avg_price))
}

fn json_i64(v: Option<&Value>) -> Option<i64> {
    v.and_then(|x| match x {
        Value::String(s) => s.trim().parse().ok(),
        Value::Number(_) => x
            .as_i64()
            .or_else(|| x.as_u64().and_then(|n| i64::try_from(n).ok()))
            .or_else(|| x.to_string().parse().ok()),
        _ => None,
    })
}

/// 从 `orderStatus` 响应取订单时间（毫秒）：优先 `order.order.timestamp`，回退 `statusTimestamp`。
pub(crate) fn query_order_ts_ms(v: &Value) -> Option<i64> {
    json_i64(v.pointer("/order/order/timestamp"))
        .or_else(|| json_i64(v.pointer("/order/statusTimestamp")))
}

/// 终态订单是否需要补真实成交均价：Filled 必有成交；Canceled/Expired 有成交量时也要。
pub(crate) fn terminal_order_needs_fill_price(state: &OrderState) -> bool {
    state.status == OrderStatus::Filled
        || (matches!(state.status, OrderStatus::Canceled | OrderStatus::Expired)
            && state.filled_quantity > Decimal::ZERO)
}

/// 将成交查询结果合并进终态订单状态；需要价格但缺失/非正/查询失败时返回 false。
pub(crate) fn apply_query_fill_price(
    state: &mut OrderState,
    fetched: anyhow::Result<Option<Decimal>>,
) -> bool {
    if !terminal_order_needs_fill_price(state) {
        return true;
    }
    match fetched {
        Ok(Some(price)) if price > Decimal::ZERO => {
            state.average_price = Some(price);
            true
        }
        _ => false,
    }
}

/// Hyperliquid 订单状态字符串 → 统一 [`OrderStatus`]（WS orderUpdates 与
/// REST orderStatus 共用，未识别按 Unknown）。
pub(crate) fn map_order_status(raw: &str) -> OrderStatus {
    match raw {
        "filled" => OrderStatus::Filled,
        "open" => OrderStatus::New,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    }
}

/// 解析 orderStatus 响应：顶层 `status:"order"`，内层 `order.status` 才是
/// 订单状态，订单字段在内层 `order.order`。
fn map_query_order(v: &Value, coin: &str) -> OrderState {
    // 内层包装与订单字段；结构异常时退化为空订单（返回 Unknown，不误判状态）。
    let wrapper = v.get("order");
    let order_obj = wrapper.and_then(|w| w.get("order"));
    let status = map_order_status(
        wrapper
            .and_then(|w| w.get("status"))
            .and_then(|x| x.as_str())
            .unwrap_or(""),
    );
    let cloid = order_obj
        .and_then(|x| x.get("cloid"))
        .and_then(|x| x.as_str())
        .map(str::to_string);
    let oid = order_obj
        .and_then(|x| x.get("oid"))
        .and_then(fills::oid_string);
    let instrument = order_obj
        .and_then(|x| x.get("coin"))
        .and_then(|x| x.as_str())
        .unwrap_or(coin)
        .to_string();
    // 成交量 = origSz − sz（剩余量）；缺字段按 0。
    let filled_quantity = match order_obj {
        Some(o) => {
            let orig = json_dec(o.get("origSz")).unwrap_or(Decimal::ZERO);
            let left = json_dec(o.get("sz")).unwrap_or(Decimal::ZERO);
            (orig - left).max(Decimal::ZERO)
        }
        None => Decimal::ZERO,
    };
    // orderStatus 不回成交均价（avgPx）；仅有委托价 limitPx，留空均价。
    OrderState {
        client_order_id: cloid,
        exchange_order_id: oid,
        instrument,
        status,
        filled_quantity,
        average_price: None,
        position_side: OrderPositionSide::Both,
        venue_extra: None,
    }
}

#[cfg(test)]
mod parse_tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn parses_resting_status() {
        let v = serde_json::json!({"resting":{"oid":123}});
        let out = parse_place_status(&v).expect("parse");
        assert!(matches!(out, PlaceOutcome::Resting { oid: 123 }));
    }

    #[test]
    fn parses_filled_status() {
        let v = serde_json::json!({
          "filled":{"totalSz":"0.1","avgPx":"2000","oid":456,"closedPnl":"0"}});
        let out = parse_place_status(&v).expect("parse");
        match out {
            PlaceOutcome::Filled {
                oid,
                avg_px,
                total_sz,
            } => {
                assert_eq!(oid, 456);
                assert_eq!(avg_px, Decimal::from(2000));
                assert_eq!(total_sz, Decimal::from_str_exact("0.1").unwrap());
            }
            other => panic!("期望 filled，得到 {other:?}"),
        }
    }

    #[test]
    fn error_status_is_error() {
        let v = serde_json::json!({"error":"Invalid cloid"});
        assert!(parse_place_status(&v).is_err());
    }

    #[test]
    fn maps_clearinghouse_position() {
        let v = serde_json::json!({
        "type":"oneWay",
        "position":{
          "coin":"BTC","szi":"0.001","entryPx":"80000","positionValue":"80",
          "unrealizedPnl":"5","marginUsed":"8",
          "leverage":{"type":"cross","value":10}
        }});
        // 传入 allMids 补到的 mark 价：应填入 mark_price。
        let mark = Decimal::from_str_exact("80100").unwrap();
        let p = map_clearing_position(&v, Some(mark)).expect("mapped");
        assert_eq!(p.instrument, "BTC");
        assert_eq!(p.instrument_type, InstrumentType::Futures);
        assert_eq!(p.position_side, OrderPositionSide::Both);
        assert_eq!(p.signed_quantity, Decimal::from_str_exact("0.001").unwrap());
        assert_eq!(p.entry_price, Decimal::from(80000));
        assert_eq!(p.mark_price, Some(mark));
        assert_eq!(p.unrealized_pnl, Some(Decimal::from(5)));
        assert_eq!(p.leverage, Some(10));
        assert_eq!(p.notional, Some(Decimal::from(80)));
        assert_eq!(p.margin, Some(Decimal::from(8)));
    }

    #[test]
    fn clearing_position_without_mark_has_none_price() {
        // 无 mark 可补（allMids 缺该币）：mark_price 必须为 None，不得臆造。
        let v = serde_json::json!({
        "position":{
          "coin":"FIL","szi":"56.2","entryPx":"1.0676",
          "leverage":{"type":"cross","value":2}
        }});
        let p = map_clearing_position(&v, None).expect("mapped");
        assert_eq!(p.instrument, "FIL");
        assert_eq!(p.mark_price, None);
    }

    #[test]
    fn zero_or_malformed_position_is_none() {
        let zero = serde_json::json!({"position":{"coin":"BTC","szi":"0"}});
        assert!(map_clearing_position(&zero, None).is_none());
    }

    #[test]
    fn map_query_order_parses_filled_status_response() {
        // orderStatus 真实响应：状态在 order.status，字段在 order.order。
        let raw = serde_json::json!({
          "status": "order",
          "order": {
            "order": {
              "coin":"BTC","side":"A","limitPx":"79024.0","sz":"0.0",
              "origSz":"0.0006","oid":61391108446u64,"tif":"Ioc",
              "cloid":"0xe5ef414515074ad0a89093bd82919e3e"
            },
            "status":"filled",
            "statusTimestamp":1790696255998i64
          }
        });
        let s = map_query_order(&raw, "BTC");
        assert_eq!(s.status, OrderStatus::Filled);
        assert_eq!(
            s.filled_quantity,
            Decimal::from_str_exact("0.0006").unwrap()
        );
        assert_eq!(
            s.client_order_id.as_deref(),
            Some("0xe5ef414515074ad0a89093bd82919e3e")
        );
        assert_eq!(s.exchange_order_id.as_deref(), Some("61391108446"));
    }

    fn market_req() -> PlaceOrderRequest {
        PlaceOrderRequest {
            instrument: "BTC".into(),
            instrument_type: InstrumentType::Futures,
            side: Side::Sell,
            order_type: OrderType::Market,
            price: None,
            quantity: Decimal::from_str_exact("0.002").unwrap(),
            reduce_only: true,
            position_side: OrderPositionSide::Both,
            time_in_force: None,
            client_order_id: "0xclient".into(),
        }
    }

    #[test]
    fn filled_ack_separates_limit_price_from_real_avg_price() {
        // 卖出平仓 IOC 限价 78818 与真实成交均价 82950 必须分字段存放。
        let limit_px = Decimal::from(78_818);
        let qty = Decimal::from_str_exact("0.002").unwrap();
        let ack = place_outcome_to_ack(
            &market_req(),
            limit_px,
            qty,
            PlaceOutcome::Filled {
                oid: 456,
                avg_px: Decimal::from(82_950),
                total_sz: qty,
            },
        );
        assert_eq!(ack.status, OrderStatus::Filled);
        assert_eq!(ack.exchange_order_id.as_deref(), Some("456"));
        assert_eq!(ack.placed_price, Some(limit_px));
        assert_eq!(ack.placed_quantity, Some(qty));
        assert_eq!(ack.filled_price, Some(Decimal::from(82_950)));
        assert_eq!(ack.filled_quantity, Some(qty));

        // 挂单：无成交价/量；委托要素照旧回显。
        let resting = place_outcome_to_ack(
            &market_req(),
            limit_px,
            qty,
            PlaceOutcome::Resting { oid: 789 },
        );
        assert_eq!(resting.status, OrderStatus::New);
        assert_eq!(resting.placed_price, Some(limit_px));
        assert_eq!(resting.filled_price, None);
        assert_eq!(resting.filled_quantity, None);
    }

    fn filled_query_state() -> OrderState {
        let raw = serde_json::json!({
          "status": "order",
          "order": {
            "order": {
              "coin":"BTC","side":"A","limitPx":"78818","sz":"0.0",
              "origSz":"0.002","oid":61391108446u64,"tif":"Ioc",
              "cloid":"0xe5ef414515074ad0a89093bd82919e3e",
              "timestamp":1790696255000i64
            },
            "status":"filled",
            "statusTimestamp":1790696255998i64
          }
        });
        map_query_order(&raw, "BTC")
    }

    #[test]
    fn terminal_query_uses_fill_vwap_and_refuses_without_real_price() {
        let mut s = filled_query_state();
        assert_eq!(
            s.average_price, None,
            "orderStatus 不含均价，不得用 limitPx"
        );
        assert!(terminal_order_needs_fill_price(&s));
        assert!(apply_query_fill_price(
            &mut s,
            Ok(Some(Decimal::from(82_955)))
        ));
        assert_eq!(s.average_price, Some(Decimal::from(82_955)));

        // 查不到/非正/失败：不收敛，且不得编造价格。
        for fetched in [
            Ok(None),
            Ok(Some(Decimal::ZERO)),
            Err(anyhow::anyhow!("network")),
        ] {
            let mut s = filled_query_state();
            assert!(!apply_query_fill_price(&mut s, fetched));
            assert_eq!(s.average_price, None);
        }
    }

    #[test]
    fn terminal_order_needs_fill_price_only_when_contracted_quantity_is_nonzero() {
        let mut s = filled_query_state();
        assert!(terminal_order_needs_fill_price(&s));

        // 非终态无需查成交。
        s.status = OrderStatus::New;
        assert!(!terminal_order_needs_fill_price(&s));

        // 撤单但零成交：无需成交价。
        s.status = OrderStatus::Canceled;
        s.filled_quantity = Decimal::ZERO;
        assert!(!terminal_order_needs_fill_price(&s));

        // 部分成交后撤单：需要真实成交均价。
        s.filled_quantity = Decimal::from_str_exact("0.001").unwrap();
        assert!(terminal_order_needs_fill_price(&s));
    }

    #[test]
    fn query_order_ts_prefers_order_timestamp_then_status_timestamp() {
        let with_order_ts = serde_json::json!({
          "order": {
            "order": {"timestamp": 111},
            "statusTimestamp": 222
          }
        });
        assert_eq!(query_order_ts_ms(&with_order_ts), Some(111));
        let only_status_ts = serde_json::json!({
          "order": {"order": {}, "statusTimestamp": "222"}
        });
        assert_eq!(query_order_ts_ms(&only_status_ts), Some(222));
        assert_eq!(query_order_ts_ms(&serde_json::json!({})), None);
    }

    fn fill_row(oid: u64, px: &str, sz: &str, tid: &str, time: i64) -> Value {
        serde_json::json!({
            "coin": "BTC",
            "oid": oid,
            "px": px,
            "sz": sz,
            "tid": tid,
            "time": time,
        })
    }

    type FetchLog = Arc<std::sync::Mutex<Vec<Value>>>;

    async fn fetch_with_pages(
        pages: Vec<Value>,
        oid: u64,
        expected_qty: Option<Decimal>,
        start_ms: i64,
    ) -> (anyhow::Result<Option<Decimal>>, FetchLog) {
        let pages = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(
            pages,
        )));
        let log: FetchLog = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log2 = Arc::clone(&log);
        let result =
            fetch_order_fill_avg_with(oid, expected_qty, "0xuser", start_ms, None, move |body| {
                let pages = Arc::clone(&pages);
                let log2 = Arc::clone(&log2);
                async move {
                    log2.lock().unwrap().push(body);
                    pages
                        .lock()
                        .unwrap()
                        .pop_front()
                        .ok_or_else(|| anyhow::anyhow!("unexpected extra page"))
                }
            })
            .await;
        (result, log)
    }

    #[test]
    fn fill_query_window_omits_end_time_and_keeps_future_order_ts() {
        // 订单时间晚于本机时钟：不把 start 压到 now；endTime 省略由服务端取当前时间。
        assert_eq!(fill_query_window(Some(5_000), 1_000), (4_000, None));
        assert_eq!(fill_query_window(None, 1_000_000), (939_000, None));
        let body = fill_query_body("0xuser", 4_000, None);
        assert_eq!(body["type"], "userFillsByTime");
        assert_eq!(body["startTime"], 4_000);
        assert!(body.get("endTime").is_none());
        let paginated = fill_query_body("0xuser", 4_000, Some(5_000));
        assert_eq!(paginated["endTime"], 5_000);
    }

    #[tokio::test]
    async fn fetch_fills_paginates_ascending_truncated_page_and_dedupes() {
        // 第 1 页 2000 条（满页）按升序；页尾边界与第 2 页重叠，靠 tid 去重。
        let mut page1 = Vec::with_capacity(2000);
        for i in 0..2000i64 {
            let time = 1_000 + i;
            if i == 500 {
                page1.push(fill_row(456, "82950", "0.001", "t1", time));
            } else {
                page1.push(fill_row(1, "100", "1", &format!("p1-{i}"), time));
            }
        }
        let page2 = serde_json::json!([
            fill_row(1, "100", "1", "p1-1999", 2_999),
            fill_row(456, "82960", "0.001", "t2", 3_000),
        ]);
        let expected = Some(Decimal::from_str_exact("0.002").unwrap());
        let (result, log) =
            fetch_with_pages(vec![Value::Array(page1), page2], 456, expected, 1_000).await;
        let avg = result.expect("分页聚合应成功").expect("应有均价");
        assert_eq!(avg, Decimal::from(82_955));
        let reqs = log.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0]["startTime"], 1_000);
        assert!(reqs[0].get("endTime").is_none());
        // 下一页以当前页最后时间（闭区间重叠）作为 startTime。
        assert_eq!(reqs[1]["startTime"], 2_999);
        assert!(reqs[1].get("endTime").is_none());
    }

    #[tokio::test]
    async fn fetch_fills_paginates_descending_truncated_page_and_dedupes() {
        // 降序返回：下一页用当前页最旧时间作为 endTime，重叠边界去重。
        let mut page1 = Vec::with_capacity(2000);
        for i in 0..2000i64 {
            let time = 5_000 - i;
            if i == 100 {
                page1.push(fill_row(456, "83000", "0.001", "t1", time));
            } else {
                page1.push(fill_row(1, "100", "1", &format!("p1-{i}"), time));
            }
        }
        let page2 = serde_json::json!([
            fill_row(1, "100", "1", "p1-1999", 3_001),
            fill_row(456, "82900", "0.001", "t2", 3_000),
        ]);
        let expected = Some(Decimal::from_str_exact("0.002").unwrap());
        let (result, log) =
            fetch_with_pages(vec![Value::Array(page1), page2], 456, expected, 1_000).await;
        let avg = result.expect("分页聚合应成功").expect("应有均价");
        assert_eq!(avg, Decimal::from(82_950));
        let reqs = log.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[1]["startTime"], 1_000);
        assert_eq!(reqs[1]["endTime"], 3_001);
    }

    #[tokio::test]
    async fn fetch_fills_single_short_page_aggregates_vwap() {
        let page = serde_json::json!([
            fill_row(456, "82950", "0.001", "t1", 10),
            fill_row(456, "82960", "0.001", "t2", 11),
            fill_row(999, "1", "100", "t3", 12),
        ]);
        let (result, log) = fetch_with_pages(vec![page], 456, None, 1_000).await;
        assert_eq!(result.unwrap(), Some(Decimal::from(82_955)));
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn fetch_fills_rejects_incomplete_when_five_full_pages_reach_cap() {
        // 连续 5 页满页（官方仅保留最近 10000 条）仍无法保证完整 → Err，禁止用子集。
        let mut pages = Vec::new();
        for p in 0..5i64 {
            let rows: Vec<Value> = (0..2000i64)
                .map(|i| {
                    let time = p * 2_000 + i;
                    fill_row(1, "100", "1", &format!("tid-{time}"), time)
                })
                .collect();
            pages.push(Value::Array(rows));
        }
        let (result, log) = fetch_with_pages(pages, 456, None, 0).await;
        assert!(result.is_err(), "满 5 页仍截断应报错");
        assert_eq!(log.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn fetch_fills_rejects_no_progress_and_malformed_full_pages() {
        // 同一页重复返回（无新增 tid）→ Err。
        let rows: Vec<Value> = (0..2000i64)
            .map(|i| fill_row(1, "100", "1", &format!("tid-{i}"), 1_000 + i))
            .collect();
        let page = Value::Array(rows);
        let (result, log) = fetch_with_pages(vec![page.clone(), page], 456, None, 1_000).await;
        assert!(result.is_err());
        assert_eq!(log.lock().unwrap().len(), 2);

        // 满页含缺 px 的非法行 → Err（不能按 1999 条误判为完整页）。
        let mut bad = Vec::with_capacity(2000);
        for i in 0..1999i64 {
            bad.push(fill_row(1, "100", "1", &format!("tid-{i}"), 1_000 + i));
        }
        bad.push(serde_json::json!({"oid": 1, "sz": "1", "tid": "bad", "time": 3_000}));
        let (result, log) = fetch_with_pages(vec![Value::Array(bad)], 456, None, 1_000).await;
        assert!(result.is_err());
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn fetch_fills_rejects_mixed_or_same_time_full_page() {
        // 时间乱序混合：无法判定分页方向 → Err。
        let mut mixed = Vec::with_capacity(2000);
        for i in 0..2000i64 {
            let time = if i == 1_999 { 0 } else { 1_000 + i };
            mixed.push(fill_row(1, "100", "1", &format!("tid-{i}"), time));
        }
        let (result, _) = fetch_with_pages(vec![Value::Array(mixed)], 456, None, 1_000).await;
        assert!(result.is_err());

        // 全相同时间：无法安全推进时间窗 → Err。
        let same: Vec<Value> = (0..2000i64)
            .map(|i| fill_row(1, "100", "1", &format!("tid-{i}"), 5_000))
            .collect();
        let (result, log) = fetch_with_pages(vec![Value::Array(same)], 456, None, 1_000).await;
        assert!(result.is_err());
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn fetch_fills_rejects_quantity_shortfall() {
        // 预期成交量 0.002，但只查到 0.001（可能被截断）→ Err，不用子集算 VWAP。
        let page = serde_json::json!([fill_row(456, "82950", "0.001", "t1", 10)]);
        let expected = Some(Decimal::from_str_exact("0.002").unwrap());
        let (result, _) = fetch_with_pages(vec![page], 456, expected, 1_000).await;
        assert!(result.is_err());
    }

    #[test]
    fn query_oid_prefers_valid_exchange_oid_then_falls_back() {
        let mut state = filled_query_state();
        state.exchange_order_id = Some("abc".into());
        assert_eq!(resolve_query_oid(&state, Some("456")), Some(456));
        state.exchange_order_id = Some("789".into());
        assert_eq!(resolve_query_oid(&state, Some("456")), Some(789));
        state.exchange_order_id = Some("\"790\"".into());
        assert_eq!(resolve_query_oid(&state, None), Some(790));
        state.exchange_order_id = None;
        assert_eq!(resolve_query_oid(&state, Some("456")), Some(456));
    }

    #[test]
    fn map_query_order_normalizes_string_oid() {
        let raw = serde_json::json!({
          "status": "order",
          "order": {
            "order": {
              "coin":"BTC","side":"A","limitPx":"78818","sz":"0.0","origSz":"0.002",
              "oid":"61391108446","tif":"Ioc",
              "cloid":"0xe5ef414515074ad0a89093bd82919e3e"
            },
            "status":"canceled",
            "statusTimestamp":1790696255998i64
          }
        });
        let s = map_query_order(&raw, "BTC");
        assert_eq!(s.exchange_order_id.as_deref(), Some("61391108446"));
    }
}

#[cfg(test)]
mod balance_tests {
    use super::*;

    #[test]
    fn clearinghouse_maps_balance_fields() {
        // Arrange：完整 clearinghouseState（永续账户 USDC）。
        let v = serde_json::json!({
            "marginSummary": {
                "accountValue": "12345.67",
                "totalMarginUsed": "2345.67",
                "totalNtlPos": "50000.0",
                "totalRawUsd": "10000.0"
            },
            "withdrawable": "8500.25",
            "time": 1_731_081_600_000i64
        });

        // Act
        let b = map_clearinghouse_balance(&v).expect("应有余额");

        // Assert：权益/可用/保证金逐项映射；HL 无未实现盈亏独立字段。
        assert_eq!(b.currency, "USDC");
        assert_eq!(b.equity, Decimal::from_str_exact("12345.67").unwrap());
        assert_eq!(b.available, Decimal::from_str_exact("8500.25").unwrap());
        assert_eq!(
            b.margin_used,
            Some(Decimal::from_str_exact("2345.67").unwrap())
        );
        assert_eq!(b.unrealized_pnl, None);
        assert_eq!(b.update_ms, Some(1_731_081_600_000));
    }

    #[test]
    fn clearinghouse_without_account_value_is_none() {
        // marginSummary/accountValue 缺失：无效应答，不编造零余额。
        assert!(map_clearinghouse_balance(&serde_json::json!({})).is_none());
        assert!(map_clearinghouse_balance(&serde_json::json!({
            "marginSummary": {"totalMarginUsed": "1"}
        }))
        .is_none());
    }

    #[test]
    fn clearinghouse_defaults_missing_optional_fields() {
        // Arrange：账户价值 + 可用资金齐全，缺保证金/时间。
        let v = serde_json::json!({
            "marginSummary": {"accountValue": "100"},
            "withdrawable": "90"
        });

        // Act
        let b = map_clearinghouse_balance(&v).expect("应有余额");

        // Assert：可用原样映射，其余可选字段 None（不臆造）。
        assert_eq!(b.equity, Decimal::from(100));
        assert_eq!(b.available, Decimal::from(90));
        assert_eq!(b.margin_used, None);
        assert_eq!(b.unrealized_pnl, None);
        assert_eq!(b.update_ms, None);
    }

    #[test]
    fn clearinghouse_without_withdrawable_is_none() {
        // 可用资金缺失：无效应答，绝不能返回 available=0。
        let v = serde_json::json!({"marginSummary": {"accountValue": "100"}});
        assert!(map_clearinghouse_balance(&v).is_none());
    }
}

#[cfg(test)]
mod rule_row_tests {
    use super::*;
    use std::sync::Arc;
    use trading_models::OrderRule;

    /// 测试用已知私钥（官方 SDK 公共测试向量，非真实资产私钥）。
    const TEST_SECRET: &str = "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e";

    /// 构造一行 BTC 规则并写入指定网络与 asset 索引。
    fn btc_row(asset_index: u32, is_testnet: bool) -> OrderRule {
        let mut row = OrderRule::new(
            EXCHANGE,
            "BTC",
            InstrumentType::Futures,
            trading_models::QtyUnit::Base,
            Decimal::ONE,
            "USDC",
            "USDC",
            Decimal::from_str_exact("0.00001").unwrap(),
            "hyperliquid:meta",
            0,
        );
        row.extra
            .insert("asset_index".to_string(), asset_index.to_string());
        row.with_testnet(is_testnet)
    }

    fn user_with(table: OrderRuleTable, testnet: bool) -> HyperliquidUser {
        HyperliquidUser::new(
            reqwest::Client::new(),
            Arc::new(table),
            Arc::new(trading_core::quote::QuoteTable::new()),
            "0x0000000000000000000000000000000000000a93",
            TEST_SECRET,
            testnet,
            Decimal::from_str_exact("0.05").unwrap(),
        )
        .expect("user")
    }

    #[test]
    fn mainnet_user_gets_mainnet_asset_index() {
        // 两网同名 BTC 共存：主网主体必须取到主网 index=0。
        let table = OrderRuleTable::new();
        table.put(btc_row(0, false));
        table.put(btc_row(3, true));

        let mainnet = user_with(table, false);
        let row = mainnet.rule_row("BTC").expect("主网 BTC 行");
        assert_eq!(HyperliquidUser::asset_index(&row), Some(0));
    }

    #[test]
    fn testnet_user_gets_testnet_asset_index() {
        let table = OrderRuleTable::new();
        table.put(btc_row(0, false));
        table.put(btc_row(3, true));

        let testnet = user_with(table, true);
        let row = testnet.rule_row("BTC").expect("测试网 BTC 行");
        assert_eq!(HyperliquidUser::asset_index(&row), Some(3));
    }

    #[test]
    fn user_address_is_the_provided_api_key_not_derived() {
        // 与 Go 一致：user 地址必须取配置传入的 api_key，并原样保留大小写。
        // 地址为格式合法的示例（非真实资产钱包），私钥 TEST_SECRET 为官方 SDK 公共测试向量。
        let api_key = "0x0a93F6118Da879b057542c24495889bda88D158E";
        let user = HyperliquidUser::new(
            reqwest::Client::new(),
            Arc::new(OrderRuleTable::new()),
            Arc::new(trading_core::quote::QuoteTable::new()),
            api_key,
            TEST_SECRET,
            true,
            Decimal::from_str_exact("0.05").unwrap(),
        )
        .expect("user");
        assert_eq!(user.user_address(), api_key);
        // 不得使用私钥推导地址（那是另一个钱包）。
        assert_ne!(user.user_address(), user.signer.address_hex());
    }
}
