//! Polymarket 用户主体（一套钱包地址/私钥）：实现 [`ExchangeApi`] + 账户事件流。
//!
//! 鉴权链（官方文档 2026-12-13）：
//! * L1：私钥 EIP-712 签 `ClobAuth` → `GET /auth/derive-api-key`（不存在则
//!   `POST /auth/api-key`）派生 L2 三元组，进程内缓存（不落盘、不进凭证表）；
//! * L2：三元组 HMAC-SHA256 签每笔私有请求头；
//! * 订单本体另签 EIP-712 `Order`（EOA signature_type=0）。
//!
//! 客户单号映射：交易所无 cloid 概念，`place_order` 成功后登记
//! oid↔cloid 双表（[`IdMap`]），查单/用户流回报据此补全
//! [`OrderState::client_order_id`]；进程重启表清空，在途单靠宿主用落库
//! exchange_order_id 走 REST 查单 + 仓位对账收敛（实现plan §5 裁定，零新增持久化）。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use dashmap::DashMap;
use futures_util::stream::BoxStream;
use k256::ecdsa::SigningKey;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use trading_core::order_rule::OrderRuleTable;
use trading_core::quote::QuoteTable;
use trading_models::{Instrument, MarketKind, OrderStatus, OrderType, Side, Venue};

use crate::api::{
    AccountEventStream, ExchangeApi, OrderAck, OrderLookup, OrderRef, PlaceDefer, PlaceErrorKind,
    PlaceOrderRequest, PositionMarketMeta, PositionSnapshot, PriceBasis, ReferencePrice,
};
use crate::polymarket::auth;
use crate::polymarket::codec;
use crate::polymarket::endpoint::Endpoints;
use crate::polymarket::mapping;
use crate::polymarket::market;
use crate::polymarket::pricing;
use crate::polymarket::rules;
use crate::polymarket::services;

/// 交易所规范名（registry 精确名）。
pub(crate) const EXCHANGE: &str = "polymarket";
/// 持仓分页上限（防御坏游标死循环；500×20 远超单账户合理持仓数）。
const POSITIONS_MAX_PAGES: usize = 20;

// =====================================================================
// L2 凭据与 id 映射
// =====================================================================

/// 派生的 CLOB L2 API 凭据（进程内缓存，Debug 打码）。
#[derive(Clone)]
pub(crate) struct L2Creds {
    pub api_key: String,
    pub secret_b64: String,
    pub passphrase: String,
}

impl std::fmt::Debug for L2Creds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("L2Creds")
            .field("api_key", &"<redacted>")
            .field("secret_b64", &"<redacted>")
            .field("passphrase", &"<redacted>")
            .finish()
    }
}

/// 交易所订单 id ↔ 本系统客户单号双向内存映射（重启即空，见模块头）。
///
/// 有界策略（审查 N1）：条目值带登记序号，容量硬上限 [`ID_MAP_CAP`]，超限
/// 按最旧先淘；回报通道（用户流终态帧/撤单 ack/查单终态）命中终态时成对删除。
/// 被淘汰/删除的条目与重启丢表同语义——宿主按落库 exchange_order_id REST
/// 查单 + 仓位对账收敛（实现plan §5 裁定②），回报晚到的孤儿帧只缺 cloid 补全，
/// 不改变订单收敛结果。
#[derive(Debug, Default)]
pub(crate) struct IdMap {
    oid_to_cloid: DashMap<String, (String, u64)>,
    cloid_to_oid: DashMap<String, (String, u64)>,
    /// 登记序号（淘旧依据；单表分配，双表存同值）。
    seq: AtomicU64,
}

/// IdMap 容量硬上限：远超单进程合理在途订单量，正常靠终态清理不触顶；
/// 触顶说明回报通道长期异常，此时淘旧兜底防无界增长。
const ID_MAP_CAP: usize = 10_000;

impl IdMap {
    pub(crate) fn put(&self, oid: impl Into<String>, cloid: impl Into<String>) {
        let (o, c) = (oid.into(), cloid.into());
        let s = self.seq.fetch_add(1, Ordering::Relaxed);
        self.oid_to_cloid.insert(o.clone(), (c.clone(), s));
        self.cloid_to_oid.insert(c, (o, s));
        self.evict_over_cap();
    }

    /// 超容淘汰：反复找最小序号条目成对删除直至回到上限内。
    /// 仅在触顶后每 put 一次扫一遍 O(n)，n 有界（ID_MAP_CAP）。
    fn evict_over_cap(&self) {
        while self.oid_to_cloid.len() > ID_MAP_CAP {
            // 迭代期间不得再取同一分片锁：先取出目标再删。
            let victim = self
                .oid_to_cloid
                .iter()
                .min_by_key(|e| e.value().1)
                .map(|e| (e.key().clone(), e.value().clone()));
            let Some((oid, (cloid, s))) = victim else {
                break;
            };
            tracing::warn!(oid = %oid, cloid = %cloid, "IdMap 触顶淘汰最旧映射，按重启语义收敛");
            self.remove_pair(&oid, &cloid, s);
        }
    }

    /// 成对删除（双向值一致才删，防并发重登误删新条目）。
    fn remove_pair(&self, oid: &str, cloid: &str, s: u64) {
        let hit = self
            .oid_to_cloid
            .remove_if(oid, |_, v| v.0 == cloid && v.1 == s)
            .is_some();
        if hit {
            self.cloid_to_oid
                .remove_if(cloid, |_, v| v.0 == oid && v.1 == s);
        }
    }

    /// 终态清理入口（用户流终态帧 / 撤单成功 ack / 查单终态）：成对删除。
    pub(crate) fn remove(&self, oid: &str) {
        if let Some((_, (cloid, s))) = self.oid_to_cloid.remove(oid) {
            self.cloid_to_oid
                .remove_if(&cloid, |_, v| v.0 == oid && v.1 == s);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.oid_to_cloid.len()
    }

    pub(crate) fn oid_of(&self, cloid: &str) -> Option<String> {
        self.cloid_to_oid.get(cloid).map(|x| x.0.clone())
    }
    pub(crate) fn cloid_of(&self, oid: &str) -> Option<String> {
        self.oid_to_cloid.get(oid).map(|x| x.0.clone())
    }
}

/// `/data/orders` 分页上限（防御坏游标死循环，与持仓分页同款）。
const OPEN_ORDERS_MAX_PAGES: usize = 20;
/// keyset 游标起止（py-clob-client 同值：base64 "MA=="=0、"LTE="=-1=结束）。
const OPEN_ORDERS_FIRST_CURSOR: &str = "MA==";
const OPEN_ORDERS_END_CURSOR: &str = "LTE=";

/// 拉取开放订单（L2 签名 GET `/data/orders`，游标分页）→ 订单行列表。
/// 信封 `{data,next_cursor}` 与裸数组两种形态兼容；失败上抛（调用方 warn 兜底）。
pub(crate) async fn fetch_open_orders(
    http: &Client,
    rest: &str,
    signer: &str,
    creds: &L2Creds,
) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    let mut cursor = OPEN_ORDERS_FIRST_CURSOR.to_string();
    for _ in 0..OPEN_ORDERS_MAX_PAGES {
        let ts = chrono::Utc::now().timestamp() as u64;
        let msg = auth::l2_message(ts, "GET", "/data/orders", None);
        let sig = auth::l2_signature(&creds.secret_b64, &msg)?;
        let v = http
            .get(format!("{rest}/data/orders"))
            .query(&[("next_cursor", cursor.as_str())])
            .header("POLY_ADDRESS", signer)
            .header("POLY_SIGNATURE", sig)
            .header("POLY_TIMESTAMP", ts.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let rows = match &v {
            Value::Array(a) => {
                out.extend(a.iter().cloned());
                break;
            }
            obj => obj
                .get("data")
                .and_then(|x| x.as_array())
                .cloned()
                .unwrap_or_default(),
        };
        out.extend(rows);
        let Some(next) = v.get("next_cursor").and_then(|x| x.as_str()) else {
            break;
        };
        if next.is_empty() || next == OPEN_ORDERS_END_CURSOR || next == cursor {
            break;
        }
        cursor = next.to_string();
    }
    Ok(out)
}

/// 一条（重）连接后的在途单状态回填事件（审查 N2）：`/data/orders` 行 →
/// [`OrderState`]，命中 IdMap 则补 cloid；未命中（重启后表空）留空 cid 由
/// 宿主按落库 exchange_order_id 反查改写（event.rs 通用回查路径）。
/// 任何失败只 warn 返回空——WS 帧与仓位对账是既有兜底，回填是增强非依赖。
pub(crate) async fn backfill_open_orders(
    http: Client,
    rest: String,
    signer: String,
    creds: L2Creds,
    ids: Arc<IdMap>,
) -> Vec<crate::api::AccountEvent> {
    let rows = match fetch_open_orders(&http, &rest, &signer, &creds).await {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!(error = %e, "polymarket 在途单回填失败（WS/对账兜底不受影响）");
            return Vec::new();
        }
    };
    let mut evs = Vec::with_capacity(rows.len());
    for row in &rows {
        let oid = row.get("id").and_then(|x| x.as_str()).unwrap_or_default();
        let cloid = if oid.is_empty() {
            None
        } else {
            ids.cloid_of(oid)
        };
        evs.push(crate::api::AccountEvent::Order(mapping::map_order(
            row, "", cloid,
        )));
    }
    if !evs.is_empty() {
        tracing::info!(count = evs.len(), "polymarket 在途单状态回填完成");
    }
    evs
}

// =====================================================================
// 用户主体
// =====================================================================

/// Polymarket 用户主体：api_key=maker 钱包地址、api_secret=EVM 私钥。
pub(crate) struct PolymarketUser {
    http: Client,
    rules: Arc<OrderRuleTable>,
    quotes: Arc<QuoteTable>,
    key: SigningKey,
    /// 资金钱包地址（下单 maker / 持仓查询 user），保持配置原样。
    maker: String,
    /// 私钥推导地址（签名者 signer / L2 POLY_ADDRESS）。
    signer: String,
    /// 0=EOA（maker==signer）；1=POLY_PROXY（api_key 填代理钱包时）。
    signature_type: u8,
    endpoints: Endpoints,
    l2: tokio::sync::Mutex<Option<L2Creds>>,
    ids: Arc<IdMap>,
    /// salt 序列：毫秒时间戳×1024 + 计数，单调且 < 2^53（JS 安全整数口径）。
    salt_seq: AtomicU64,
}

impl PolymarketUser {
    /// 构造：私钥推导 signer 地址；`maker` 为空时回退为 signer 地址（纯 EOA 账户）。
    /// `signature_type` 可选：显式 0/1/2 原样采用；缺省按 maker==signer→0、否则→1 兼容推导；
    /// >2 直接拒绝。
    pub(crate) fn new(
        http: Client,
        rules: Arc<OrderRuleTable>,
        quotes: Arc<QuoteTable>,
        maker: &str,
        secret: &str,
        signature_type: Option<u8>,
        endpoints: Endpoints,
    ) -> Result<Self> {
        let s = secret.strip_prefix("0x").unwrap_or(secret);
        if s.len() != 64 {
            anyhow::bail!(
                "polymarket 私钥须为 32 字节十六进制（64 字符），收到 {} 字符",
                s.len()
            );
        }
        let bytes = hex::decode(s).map_err(|e| anyhow::anyhow!("私钥十六进制非法: {e}"))?;
        let key = SigningKey::from_slice(&bytes)
            .map_err(|e| anyhow::anyhow!("secp256k1 私钥非法: {e}"))?;
        let point = key.verifying_key().to_encoded_point(false);
        let signer = codec::address_lower(&keccak_addr_tail(&point.as_bytes()[1..]));
        let maker = maker.trim().to_string();
        let maker = if maker.is_empty() {
            signer.clone()
        } else {
            maker
        };
        let signature_type = match signature_type {
            Some(v) if v <= 2 => v,
            Some(v) => anyhow::bail!(
                "polymarket credentials 的 signature_type 非法：{v}（仅支持 0=EOA / 1=POLY_PROXY / 2=GNOSIS_SAFE）"
            ),
            // 缺省兼容：maker 与签名者一致 → EOA(0)；否则视为代理钱包(1)。
            None => {
                if codec::address_lower(&codec::evm_address(&maker)?) == signer {
                    0
                } else {
                    1
                }
            }
        };
        Ok(Self {
            http,
            rules,
            quotes,
            key,
            maker,
            signer,
            signature_type,
            endpoints,
            l2: tokio::sync::Mutex::new(None),
            ids: Arc::new(IdMap::default()),
            salt_seq: AtomicU64::new(0),
        })
    }

    // 当前仅单测引用，生产未接入；保留供后续直连签名使用。
    #[allow(dead_code)]
    pub(crate) fn maker_address(&self) -> &str {
        &self.maker
    }

    #[cfg(test)]
    pub(crate) fn signature_type(&self) -> u8 {
        self.signature_type
    }

    /// id 映射句柄（用户流共享登记）。
    // 当前仅单测引用，生产未接入；保留供用户流共享登记使用。
    #[allow(dead_code)]
    pub(crate) fn ids(&self) -> Arc<IdMap> {
        Arc::clone(&self.ids)
    }

    fn rule_key(&self, token: &str) -> trading_models::OrderRuleKey {
        trading_models::OrderRuleKey::new(EXCHANGE, trading_models::InstrumentType::Spot, token)
    }

    fn rule_row(&self, token: &str) -> Option<Arc<trading_models::OrderRule>> {
        self.rules.get(&self.rule_key(token))
    }

    /// 读内存行情盘口（市价定价与 prepare 预检共用）。
    fn book_of(&self, token: &str) -> Option<(Option<Decimal>, Option<Decimal>)> {
        let q = self
            .quotes
            .get(&Instrument::new(Venue::Polymarket, MarketKind::Spot, token))?;
        q.book.map(|b| (b.bid, b.ask))
    }

    /// L2 凭据（缓存命中直接返回；否则 L1 派生）。`force` 用于 401 后刷新。
    async fn creds(&self, force: bool) -> Result<L2Creds> {
        let mut guard = self.l2.lock().await;
        if !force {
            if let Some(c) = guard.as_ref() {
                return Ok(c.clone());
            }
        }
        let ts = chrono::Utc::now().timestamp() as u64;
        let l1 = auth::sign_clob_auth(&self.key, &self.signer, ts, 0)?;
        let url = format!("{}/auth/derive-api-key", self.endpoints.rest);
        let req = self
            .http
            .get(&url)
            .header("POLY_ADDRESS", &self.signer)
            .header("POLY_SIGNATURE", &l1)
            .header("POLY_TIMESTAMP", ts.to_string())
            .header("POLY_NONCE", "0");
        let mut resp = req.send().await?.error_for_status();
        if resp.is_err() {
            // 尚无凭据 → 创建（官方两入口，响应同形）。
            resp = self
                .http
                .post(format!("{}/auth/api-key", self.endpoints.rest))
                .header("POLY_ADDRESS", &self.signer)
                .header("POLY_SIGNATURE", &l1)
                .header("POLY_TIMESTAMP", ts.to_string())
                .header("POLY_NONCE", "0")
                .send()
                .await?
                .error_for_status();
        }
        let v = resp?.json::<Value>().await?;
        let creds = L2Creds {
            api_key: need_str(&v, "apiKey")?,
            secret_b64: need_str(&v, "secret")?,
            passphrase: need_str(&v, "passphrase")?,
        };
        *guard = Some(creds.clone());
        Ok(creds)
    }

    /// 带 L2 签名头发私有请求；401 清缓存并给出可读错误（下轮重建）。
    ///
    /// 错误分桶（审计 B1/D4）：429/5xx 与网络错归「应答不确定」（Indeterminate，
    /// 走 mark_unknown/对账收敛），文案不带「拒绝下单」；仅 POST `/order` 的其余
    /// 4xx 业务拒绝保留「polymarket 拒绝下单」前缀（Rejected）；撤单/查单/查余额
    /// 按动作命名文案，不再复用下单口径。
    async fn signed(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&str>,
    ) -> Result<Value> {
        let creds = self.creds(false).await?;
        let action = request_action(&method, path);
        let is_order_post = method == reqwest::Method::POST && path == "/order";
        let url = format!("{}{}", self.endpoints.rest, path);
        let ts = chrono::Utc::now().timestamp() as u64;
        let msg = auth::l2_message(ts, method.as_str(), path, body);
        let sig = auth::l2_signature(&creds.secret_b64, &msg)?;
        let mut req = self
            .http
            .request(method, &url)
            .query(query)
            .header("POLY_ADDRESS", &self.signer)
            .header("POLY_SIGNATURE", sig)
            .header("POLY_TIMESTAMP", ts.to_string())
            .header("POLY_API_KEY", &creds.api_key)
            .header("POLY_PASSPHRASE", &creds.passphrase);
        if let Some(b) = body {
            req = req
                .header("Content-Type", "application/json")
                .body(b.to_string());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("polymarket {action}网络错误（应答不确定）：{e}"))?;
        let status = resp.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            self.l2.lock().await.take();
            anyhow::bail!("polymarket L2 鉴权失败（401），凭据缓存已清除");
        }
        let v = resp.json::<Value>().await.unwrap_or(Value::Null);
        if !status.is_success() {
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                anyhow::bail!("polymarket {action}应答不确定（HTTP {}）", status.as_u16());
            }
            let err = v
                .get("error")
                .or_else(|| v.get("message"))
                .and_then(|x| x.as_str())
                .unwrap_or("HTTP 错误");
            if is_order_post {
                anyhow::bail!("polymarket 拒绝下单：{err}（HTTP {}）", status.as_u16());
            }
            anyhow::bail!("polymarket {action}被拒：{err}（HTTP {}）", status.as_u16());
        }
        Ok(v)
    }

    fn next_salt(&self) -> u64 {
        let seq = self.salt_seq.fetch_add(1, Ordering::Relaxed) % 1024;
        chrono::Utc::now().timestamp_millis().max(0) as u64 * 1024 + seq
    }

    /// 拉取一页公开持仓（无认证 data-api）。
    async fn positions_page(&self, cursor: Option<&str>) -> Result<Value> {
        let mut q: Vec<(&str, String)> =
            vec![("user", self.maker.clone()), ("limit", "500".to_string())];
        if let Some(c) = cursor {
            q.push(("cursor", c.to_string()));
        }
        let v = self
            .http
            .get(format!("{}/v2/positions", self.endpoints.data_rest))
            .query(&q)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        Ok(v)
    }
}

/// 按 method/path 生成私有请求动作名（错误文案分桶用；GET 查单/查余额与
/// 撤单不再复用「下单」口径）。
fn request_action(method: &reqwest::Method, path: &str) -> &'static str {
    if method == reqwest::Method::POST && path == "/order" {
        "下单"
    } else if method == reqwest::Method::DELETE {
        "撤单"
    } else if path.starts_with("/data/order") {
        "查单"
    } else if path.starts_with("/balance-allowance") {
        "查余额"
    } else {
        "查询"
    }
}

/// 40+ 位地址 → keccak 尾 20 字节（EVM 地址推导）。
fn keccak_addr_tail(pubkey_no_prefix: &[u8]) -> [u8; 20] {
    use sha3::{Digest, Keccak256};
    let out = Keccak256::digest(pubkey_no_prefix);
    let mut tail = [0u8; 20];
    tail.copy_from_slice(&out[12..]);
    tail
}

/// JSON 字符串字段必填；缺失即协议错误。
fn need_str(v: &Value, key: &str) -> Result<String> {
    v.get(key)
        .and_then(|x| x.as_str())
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("polymarket 响应缺字段 {key}"))
}

/// 下单要素计算结果（预检与下单共用；纯数据）。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PreparedOrder {
    pub price: Decimal,
    pub quantity: Decimal,
    /// USD 侧金额（两段舍入后）。
    pub usd: Decimal,
    /// wire orderType：限价=GTC、市价=FAK。
    pub wire_type: &'static str,
    /// 实际委托形态（市价→限价口径回报 placed_type）。
    pub placed_type: Option<OrderType>,
    pub domain_version: String,
    pub exchange_address: String,
}

/// claim 前预检 / 下单前置共用的纯换算：tick 对齐、步长向下、市价对手价。
///
/// 返回稳定中文前缀「polymarket 预检」，供 classify 归为 Rejected：
/// 此阶段尚未触网，交易所必然未受理。
pub(crate) fn prepare_order(
    row: &trading_models::OrderRule,
    book: Option<(Option<Decimal>, Option<Decimal>)>,
    req: &PlaceOrderRequest,
) -> Result<PreparedOrder, PlaceDeferOrErr> {
    let defer = |e: anyhow::Error| PlaceDeferOrErr::Err(e);
    let is_buy = req.side == Side::Buy;
    let tick = match row.price_tick {
        Some(t) => t,
        None => {
            return Err(defer(anyhow::anyhow!(
                "polymarket 预检：规则缺 tick_size：{}",
                req.instrument
            )))
        }
    };
    let (_price_dp, amount_dp) = pricing::tick_precision(tick).map_err(defer)?;
    let qty = pricing::floor_size(req.quantity);
    if qty <= Decimal::ZERO {
        return Err(defer(anyhow::anyhow!(
            "polymarket 预检：数量不足最小步长 0.01：{}",
            req.quantity
        )));
    }
    let (price, placed_type) = match req.order_type {
        OrderType::Limit => {
            let p = req
                .price
                .ok_or_else(|| {
                    anyhow::anyhow!("polymarket 预检：限价单必须提供价格：{}", req.instrument)
                })
                .map_err(defer)?;
            (pricing::align_price(p, tick, is_buy).map_err(defer)?, None)
        }
        OrderType::Market => {
            // 盘口未热/缺对手价 → Deferrable：不建单、下轮再试（deribit 先例）。
            let (bid, ask) = match book {
                Some(b) => b,
                None => return Err(PlaceDeferOrErr::Defer(PlaceDefer::DataNotReady)),
            };
            match pricing::market_bound_price(bid, ask, is_buy) {
                Ok(p) => (p, Some(OrderType::Limit)),
                Err(_) => return Err(PlaceDeferOrErr::Defer(PlaceDefer::DataNotReady)),
            }
        }
        other => {
            return Err(defer(anyhow::anyhow!(
                "polymarket 不支持的订单类型：{other:?}"
            )))
        }
    };
    let usd = pricing::round_usd(pricing::raw_usd(price, qty), amount_dp);
    Ok(PreparedOrder {
        price,
        quantity: qty,
        usd,
        wire_type: if req.order_type == OrderType::Market {
            "FAK"
        } else {
            "GTC"
        },
        placed_type,
        domain_version: row
            .extra
            .get("domain_version")
            .cloned()
            .unwrap_or_else(|| "2".to_string()),
        exchange_address: row
            .extra
            .get("exchange_address")
            .cloned()
            .unwrap_or_else(|| rules::EXCHANGE_CTF_CONTRACT.to_string()),
    })
}

/// 预检失败二相：Deferrable（行情/规格未热，等下轮）与确定性错误。
#[derive(Debug)]
pub(crate) enum PlaceDeferOrErr {
    Defer(PlaceDefer),
    Err(anyhow::Error),
}

impl PlaceDeferOrErr {
    /// provider 预检接缝只允许 Deferrable 语义：确定性错误在 provider 处
    /// 同样按「本轮不建单」处理（规格缺失等待预热，拒单交由下单路径）。
    pub(crate) fn into_defer(self) -> PlaceDefer {
        match self {
            PlaceDeferOrErr::Defer(d) => d,
            PlaceDeferOrErr::Err(e) => {
                tracing::debug!(error = %e, "polymarket provider 预检确定性失败，按 DataNotReady 挂起");
                PlaceDefer::DataNotReady
            }
        }
    }
}

// =====================================================================
// ExchangeApi
// =====================================================================

#[async_trait]
impl ExchangeApi for PolymarketUser {
    fn exchange(&self) -> &str {
        EXCHANGE
    }

    async fn place_order(&self, req: &PlaceOrderRequest) -> Result<OrderAck> {
        let token = req.instrument.trim();
        // 前置：规则（tick/min 单量）+ 盘口（市价定价）。预检错误未触网 → Rejected。
        // 规则缺或市价缺本地 WS 盘口时按需拉一次公开 GET /book（同一响应复用）。
        let local_book = self.book_of(token);
        let need_rule = self.rule_row(token).is_none();
        let need_market_book = req.order_type == OrderType::Market && local_book.is_none();
        let fetched_book = if need_rule || need_market_book {
            match services::fetch_book(&self.http, &self.endpoints, token).await {
                Ok(v) => Some(v),
                Err(e) => {
                    if need_rule {
                        // 规格获取失败可能只是网络抖动：不归 Rejected（订单确定未发出但
                        // 下轮可重试；保守走 UNKNOWN 由查单/对账收敛）。
                        anyhow::bail!("polymarket 规格获取失败：{e}");
                    }
                    anyhow::bail!("polymarket 预检：市价盘口获取失败：{token}：{e}");
                }
            }
        } else {
            None
        };
        let row = match self.rule_row(token) {
            Some(r) => r,
            None => {
                let v = fetched_book.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("polymarket 规格获取失败：未拉取 /book：{token}")
                })?;
                let parsed = rules::parse_book(token, v, chrono::Utc::now().timestamp_millis())
                    .map_err(|e| anyhow::anyhow!("polymarket 规格获取失败：{e}"))?;
                self.rules.put(parsed);
                self.rule_row(token)
                    .ok_or_else(|| anyhow::anyhow!("polymarket 规则写入后读不到：{token}"))?
            }
        };
        let book = match local_book {
            Some(b) => Some(b),
            None if req.order_type == OrderType::Market => {
                let v = fetched_book
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("polymarket 预检：市价盘口获取失败：{token}"))?;
                let levels = market::parse_book_levels(v);
                if levels.0.is_none() && levels.1.is_none() {
                    anyhow::bail!("polymarket 预检：市价盘口为空：{token}");
                }
                Some(levels)
            }
            None => None,
        };
        let prepared = match prepare_order(&row, book, req) {
            Ok(p) => p,
            Err(PlaceDeferOrErr::Err(e)) => return Err(e),
            Err(PlaceDeferOrErr::Defer(_)) => {
                anyhow::bail!("polymarket 预检：行情未就绪（市价缺对手价）：{token}")
            }
        };
        // 最小单量校验（对齐后仍不足 → 拒）。
        if let Some(min) = row.qty_min {
            if prepared.quantity < min {
                anyhow::bail!(
                    "polymarket 预检：数量 {} 低于市场最小单量 {}",
                    prepared.quantity,
                    min
                );
            }
        }

        let is_buy = req.side == Side::Buy;
        // BUY：maker=USD、taker=份额；SELL 相反（文档 Amounts 映射）。
        let (maker_amount, taker_amount) = if is_buy {
            (prepared.usd, prepared.quantity)
        } else {
            (prepared.quantity, prepared.usd)
        };
        let salt = self.next_salt();
        let timestamp_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let fields = auth::OrderFields {
            salt,
            maker: &self.maker,
            signer: &self.signer,
            token_id: token,
            maker_amount,
            taker_amount,
            side: if is_buy { 0 } else { 1 },
            signature_type: self.signature_type,
            timestamp_ms,
            domain_version: &prepared.domain_version,
            exchange_address: &prepared.exchange_address,
        };
        let signature = auth::sign_order(&self.key, &fields)?;

        // 请求体：先序列化一次定稿字符串（HMAC 必须覆盖逐字节一致的 body）。
        let creds = self.creds(false).await?;
        let order = serde_json::json!({
            "salt": salt,
            "maker": self.maker,
            "signer": self.signer,
            "side": if is_buy { "BUY" } else { "SELL" },
            "expiration": "0",
            "tokenId": token,
            "makerAmount": auth::amount_to_micro(maker_amount)?,
            "takerAmount": auth::amount_to_micro(taker_amount)?,
            "signature": signature,
            "signatureType": self.signature_type,
            "timestamp": timestamp_ms.to_string(),
            "metadata": "0x0000000000000000000000000000000000000000000000000000000000000000",
            "builder": "0x0000000000000000000000000000000000000000000000000000000000000000",
        });
        let body = serde_json::json!({
            "deferExec": false,
            "order": order,
            "orderType": prepared.wire_type,
            "owner": creds.api_key,
        })
        .to_string();

        let v = self
            .signed(reqwest::Method::POST, "/order", &[], Some(&body))
            .await?;
        // 受理三态：success=true → 登记 id 并回 NEW（终态由用户流收敛）；
        // success=false → 交易所明确拒绝（未受理）。
        let accepted = v.get("success").and_then(|x| x.as_bool()).unwrap_or(false);
        if !accepted {
            let err = v
                .get("errorMsg")
                .and_then(|x| x.as_str())
                .unwrap_or("unknown");
            tracing::warn!(error = err, token, "polymarket 下单被交易所拒绝");
            anyhow::bail!("polymarket 拒绝下单：{err}");
        }
        let oid = need_str(&v, "orderID")?;
        self.ids.put(oid.clone(), req.client_order_id.clone());
        Ok(OrderAck {
            accepted: true,
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: Some(oid),
            // 初始态归一 New：matched/delayed 等细分由用户流回报驱动状态机。
            status: OrderStatus::New,
            message: v.get("status").and_then(|x| x.as_str()).map(str::to_string),
            placed_type: prepared.placed_type,
            placed_price: Some(prepared.price),
            placed_quantity: Some(prepared.quantity),
            filled_price: None,
            filled_quantity: None,
        })
    }

    fn classify_place_error(&self, err: &anyhow::Error) -> PlaceErrorKind {
        // 确定性拒绝（预检/交易所业务拒）→ Rejected；401/网络/解析 → Indeterminate。
        let msg = err.to_string();
        if msg.contains("polymarket 拒绝下单") || msg.contains("polymarket 预检") {
            PlaceErrorKind::Rejected
        } else {
            PlaceErrorKind::Indeterminate
        }
    }

    async fn cancel_order(&self, instrument: &str, order: &OrderRef) -> Result<OrderAck> {
        let _ = instrument;
        // 撤单需要服务端 order id：优先单号引用，其次内存映射。
        let oid = order
            .exchange_order_id
            .clone()
            .or_else(|| self.ids.oid_of(&order.client_order_id))
            .ok_or_else(|| {
                anyhow::anyhow!("polymarket 预检：缺交易所单号（未受理或重启后），无法撤单")
            })?;
        let body = serde_json::json!({ "order_id": oid }).to_string();
        let v = self
            .signed(reqwest::Method::DELETE, "/order", &[], Some(&body))
            .await?;
        // 撤销结果分桶：canceled 数组 / not_canceled 映射（文档 Cancellation Results）。
        let canceled = v
            .get("canceled")
            .and_then(|x| x.as_array())
            .map(|a| a.iter().any(|id| id.as_str() == Some(oid.as_str())))
            .unwrap_or(false);
        if !canceled {
            let reason = v
                .get("not_canceled")
                .and_then(|x| x.get(&oid))
                .and_then(|x| x.as_str())
                .unwrap_or("未列入 canceled");
            anyhow::bail!("polymarket 拒绝撤单：{reason}");
        }
        // 撤单成功即终态：清理映射（N1 有界策略的事件驱动入口之一）。
        self.ids.remove(&oid);
        Ok(OrderAck {
            accepted: true,
            client_order_id: order.client_order_id.clone(),
            exchange_order_id: Some(oid),
            status: OrderStatus::Canceled,
            message: None,
            placed_type: None,
            placed_price: None,
            placed_quantity: None,
            filled_price: None,
            filled_quantity: None,
        })
    }

    async fn query_order(&self, instrument: &str, order: &OrderRef) -> OrderLookup {
        let oid = match order
            .exchange_order_id
            .clone()
            .or_else(|| self.ids.oid_of(&order.client_order_id))
        {
            Some(o) => o,
            // 无服务端 id：无从查询，不代表不存在。
            None => return OrderLookup::Unavailable,
        };
        let path = format!("/data/order/{oid}");
        match self.signed(reqwest::Method::GET, &path, &[], None).await {
            Ok(v) if !v.is_null() && v.get("id").is_some() => {
                let state = mapping::map_order(&v, instrument, Some(order.client_order_id.clone()));
                // 查单见终态同样清理映射（N1；回报已收敛或即将收敛）。
                if state.status.is_terminal() {
                    self.ids.remove(&oid);
                }
                OrderLookup::Found(state)
            }
            // 空应答 = 交易所确认查无。
            Ok(_) => OrderLookup::NotExists,
            Err(e) => {
                tracing::warn!(error = %e, "polymarket 查单失败");
                OrderLookup::Unavailable
            }
        }
    }

    async fn get_positions(&self) -> Result<Vec<crate::api::PositionInfo>> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..POSITIONS_MAX_PAGES {
            let v = self.positions_page(cursor.as_deref()).await?;
            out.extend(mapping::parse_positions_body(&v));
            cursor = mapping::next_cursor(&v);
            if cursor.is_none() {
                break;
            }
        }
        Ok(out)
    }

    async fn get_position_snapshot(&self) -> Result<PositionSnapshot> {
        let mut snapshot = PositionSnapshot::default();
        let mut cursor: Option<String> = None;
        for _ in 0..POSITIONS_MAX_PAGES {
            let v = self.positions_page(cursor.as_deref()).await?;
            for (position, condition_id) in mapping::parse_position_rows(&v) {
                if let Some(condition_id) = condition_id {
                    snapshot.market_meta.push(PositionMarketMeta {
                        token_id: position.instrument.clone(),
                        condition_id,
                    });
                }
                snapshot.positions.push(position);
            }
            cursor = mapping::next_cursor(&v);
            if cursor.is_none() {
                break;
            }
        }
        Ok(snapshot)
    }

    /// CLOB L2 `GET /balance-allowance`（抵押品 USDC 余额；SDK fetchBalanceAllowance 同源）。
    /// query 键为 snake_case：`asset_type=COLLATERAL` + `signature_type`（0=EOA/1=Proxy）；
    /// L2 HMAC 只签 path 不含 query（与 `/data/orders` 口径一致）。
    async fn get_balance(&self) -> Result<Vec<crate::api::BalanceInfo>> {
        let query = [
            ("asset_type", "COLLATERAL".to_string()),
            ("signature_type", self.signature_type.to_string()),
        ];
        let v = self
            .signed(reqwest::Method::GET, "/balance-allowance", &query, None)
            .await?;
        Ok(vec![mapping::map_balance_allowance(&v)?])
    }

    async fn set_leverage(&self, _instrument: &str, _leverage: u32) -> Result<()> {
        anyhow::bail!("polymarket 为 outcome token 现货式持仓，无杠杆概念，不支持设置杠杆")
    }

    async fn get_reference_price(&self, instrument: &str) -> Result<ReferencePrice> {
        let token = instrument.trim();
        let v = self
            .http
            .get(format!("{}/midpoint", self.endpoints.rest))
            .query(&[("token_id", token)])
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let price: Decimal = v
            .get("mid")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| anyhow::anyhow!("polymarket midpoint 无有效价格：{token}"))?;
        Ok(ReferencePrice {
            instrument: token.to_string(),
            basis: PriceBasis::Mid,
            price,
        })
    }
}

#[async_trait]
impl AccountEventStream for PolymarketUser {
    async fn subscribe_account_events(
        &self,
    ) -> Result<BoxStream<'static, crate::api::AccountEvent>> {
        let creds = self.creds(false).await?;
        // 每次（重）连接成功后经 GET /data/orders 回填在途单状态（N2）；
        // 闭包只捕获廉价 clone 句柄，失败在闭包内 warn 消化。
        let http = self.http.clone();
        let rest = self.endpoints.rest.clone();
        let signer = self.signer.clone();
        let bcreds = creds.clone();
        let bids = Arc::clone(&self.ids);
        let backfill: crate::polymarket::user_stream::BackfillFn = Arc::new(move || {
            let (http, rest, signer, creds, ids) = (
                http.clone(),
                rest.clone(),
                signer.clone(),
                bcreds.clone(),
                Arc::clone(&bids),
            );
            Box::pin(async move { backfill_open_orders(http, rest, signer, creds, ids).await })
        });
        crate::polymarket::user_stream::connect(
            self.endpoints.user_ws(),
            creds,
            Arc::clone(&self.ids),
            backfill,
        )
    }
}

#[cfg(test)]
mod idmap_tests {
    use super::*;

    /// 官方 SDK 公共测试私钥（无资产；与 hyperliquid fixture 同把）。
    const TEST_SECRET: &str = "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e";

    #[test]
    fn id_map_roundtrip() {
        let m = IdMap::default();
        m.put("0xoid", "0xcloid");
        assert_eq!(m.oid_of("0xcloid").as_deref(), Some("0xoid"));
        assert_eq!(m.cloid_of("0xoid").as_deref(), Some("0xcloid"));
        assert_eq!(m.oid_of("nope"), None);
    }

    #[test]
    fn id_map_bounded_by_cap() {
        // N1：持续登记远超上限的映射，len 必须钉死在 CAP（无界增长修复）。
        let m = IdMap::default();
        for i in 0..ID_MAP_CAP + 500 {
            m.put(format!("0xo{i}"), format!("0xc{i}"));
            if i % 97 == 0 {
                assert!(
                    m.len() <= ID_MAP_CAP,
                    "put 后长度必须 ≤ CAP，实际 {}",
                    m.len()
                );
            }
        }
        assert_eq!(m.len(), ID_MAP_CAP);
    }

    #[test]
    fn id_map_evicts_oldest_and_keeps_inflight() {
        // 触顶淘汰按登记序号最旧优先；后登记的在途映射不受影响，
        // 且被淘条目的双向索引同时消失（无残链）。
        let m = IdMap::default();
        for i in 0..ID_MAP_CAP {
            m.put(format!("0xo{i}"), format!("0xc{i}"));
        }
        assert_eq!(m.len(), ID_MAP_CAP);
        m.put("0xfresh-oid", "0xfresh-cloid");
        assert_eq!(m.len(), ID_MAP_CAP, "触顶后净增 0");
        assert!(m.cloid_of("0xfresh-oid").is_some(), "最新在途映射不得被淘");
        assert!(m.oid_of("0xfresh-cloid").is_some());
        assert_eq!(m.cloid_of("0xo0"), None, "最旧条目应被淘");
        assert_eq!(m.oid_of("0xc0"), None, "反向索引不得残留");
        assert!(m.cloid_of(&format!("0xo{}", ID_MAP_CAP - 1)).is_some());
    }

    #[test]
    fn id_map_remove_clears_pair_and_spares_others() {
        // 终态清理只删目标对；其余在途映射（含同 cloid 前缀/同 seq 邻居）不受影响。
        let m = IdMap::default();
        m.put("0xa", "0xca");
        m.put("0xb", "0xcb");
        m.put("0xc", "0xcc");
        m.remove("0xb");
        assert_eq!(m.len(), 2);
        assert_eq!(m.cloid_of("0xb"), None);
        assert_eq!(m.oid_of("0xcb"), None);
        assert_eq!(m.cloid_of("0xa").as_deref(), Some("0xca"));
        assert_eq!(m.cloid_of("0xc").as_deref(), Some("0xcc"));
        // 幂等：重复 remove 不炸不吞。
        m.remove("0xb");
        m.remove("0xnever");
        assert_eq!(m.len(), 2);
    }

    fn user_with(maker: &str) -> PolymarketUser {
        user_with_secret_at(maker, TEST_SECRET).expect("user")
    }

    fn user_with_secret(secret: &str) -> Result<PolymarketUser> {
        user_with_secret_at("", secret)
    }

    fn user_with_secret_at(maker: &str, secret: &str) -> Result<PolymarketUser> {
        PolymarketUser::new(
            Client::new(),
            Arc::new(OrderRuleTable::new()),
            Arc::new(QuoteTable::new()),
            maker,
            secret,
            None,
            Endpoints::official(),
        )
    }

    #[test]
    fn empty_maker_falls_back_to_derived_signer_as_eoa() {
        // 纯 EOA 账户：api_key 留空 → maker=私钥推导地址，signature_type=0。
        let u = user_with("");
        assert_eq!(u.signature_type, 0);
        assert_eq!(u.maker_address(), u.signer);
        // 推导地址形态自洽：0x + 40 位小写 hex。
        assert_eq!(u.signer.len(), 42);
        assert!(u.signer.starts_with("0x"));
        assert!(u.signer[2..].chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn proxy_maker_maps_to_signature_type1() {
        // api_key 填了别的钱包（代理钱包场景）→ signature_type=1，地址原样保留。
        let u = user_with("0x8ba1f109551bD432803012645Ac136ddd64DBA72");
        assert_eq!(u.signature_type, 1);
        assert_eq!(
            u.maker_address(),
            "0x8ba1f109551bD432803012645Ac136ddd64DBA72"
        );
    }

    fn user_with_signature_type_at(
        maker: &str,
        secret: &str,
        signature_type: Option<u8>,
    ) -> Result<PolymarketUser> {
        PolymarketUser::new(
            Client::new(),
            Arc::new(OrderRuleTable::new()),
            Arc::new(QuoteTable::new()),
            maker,
            secret,
            signature_type,
            Endpoints::official(),
        )
    }

    #[test]
    fn explicit_signature_type_two_overrides_proxy_default() {
        // 显式 GNOSIS_SAFE(2)：即使 maker 与 signer 不同也按配置使用 2。
        let u = user_with_signature_type_at(
            "0x8ba1f109551bD432803012645Ac136ddd64DBA72",
            TEST_SECRET,
            Some(2),
        )
        .expect("user");
        assert_eq!(u.signature_type, 2);
        assert_eq!(
            u.maker_address(),
            "0x8ba1f109551bD432803012645Ac136ddd64DBA72"
        );
    }

    #[test]
    fn explicit_signature_type_out_of_range_is_error() {
        let e = user_with_signature_type_at("", TEST_SECRET, Some(3))
            .err()
            .expect(">2 应拒绝");
        assert!(e.to_string().contains("signature_type"), "报错原文：{e}");
    }

    #[test]
    fn signer_is_lowercase_evm_form() {
        // 推导地址自洽：0x + 40 位小写 hex（EIP-55 大写校验和不在接入层职责）。
        let u = user_with("");
        assert_eq!(
            u.signer,
            codec::address_lower(&codec::evm_address(&u.signer).unwrap())
        );
    }

    #[test]
    fn bad_secret_is_error() {
        assert!(user_with_secret("0x123").is_err());
        assert!(user_with_secret(&"g".repeat(64)).is_err());
    }

    /// 下单要素纯函数矩阵（tick 对齐 + 金额映射 + wire 类型）。
    fn spot_row(tick: &str) -> trading_models::OrderRule {
        let v = serde_json::json!({"tick_size": tick, "min_order_size": "5"});
        rules::parse_book("tok", &v, 0).unwrap()
    }

    fn req(order_type: OrderType, price: Option<&str>, qty: &str, side: Side) -> PlaceOrderRequest {
        PlaceOrderRequest {
            instrument: "tok".into(),
            instrument_type: trading_models::InstrumentType::Spot,
            side,
            order_type,
            price: price.map(|p| p.parse().unwrap()),
            quantity: qty.parse().unwrap(),
            reduce_only: false,
            position_side: crate::api::OrderPositionSide::Both,
            time_in_force: None,
            client_order_id: "0xcid".into(),
        }
    }

    #[test]
    fn prepare_limit_aligns_and_encodes() {
        let p = prepare_order(
            &spot_row("0.01"),
            None,
            &req(OrderType::Limit, Some("0.527"), "10.999", Side::Buy),
        )
        .unwrap();
        assert_eq!(p.price, "0.52".parse::<Decimal>().unwrap());
        assert_eq!(p.quantity, "10.99".parse::<Decimal>().unwrap());
        // 0.52 × 10.99 = 5.7148（4 位金额，2dp×2dp 精确）。
        assert_eq!(p.usd, "5.7148".parse::<Decimal>().unwrap());
        assert_eq!(p.wire_type, "GTC");
        assert_eq!(p.placed_type, None);
        assert_eq!(p.domain_version, "2");
        assert_eq!(p.exchange_address, rules::EXCHANGE_CTF_CONTRACT);
    }

    #[test]
    fn prepare_market_uses_book_side_and_marks_limit() {
        // 买吃 ask=0.53（已在网格），转限价口径回报。
        let p = prepare_order(
            &spot_row("0.01"),
            Some((Some("0.51".parse().unwrap()), Some("0.53".parse().unwrap()))),
            &req(OrderType::Market, None, "10", Side::Buy),
        )
        .unwrap();
        assert_eq!(p.price, "0.53".parse::<Decimal>().unwrap());
        assert_eq!(p.wire_type, "FAK");
        assert_eq!(p.placed_type, Some(OrderType::Limit));
    }

    #[test]
    fn prepare_market_without_book_defers_not_fails() {
        // 行情未热 → Deferrable（不建单、下轮重试），不得判死。
        let r = prepare_order(
            &spot_row("0.01"),
            None,
            &req(OrderType::Market, None, "10", Side::Buy),
        );
        assert!(matches!(
            r,
            Err(PlaceDeferOrErr::Defer(PlaceDefer::DataNotReady))
        ));
    }

    #[test]
    fn prepare_rejects_bad_inputs() {
        // 数量不足一步。
        assert!(prepare_order(
            &spot_row("0.01"),
            None,
            &req(OrderType::Limit, Some("0.5"), "0.001", Side::Buy)
        )
        .is_err());
        // 限价缺价。
        assert!(prepare_order(
            &spot_row("0.01"),
            None,
            &req(OrderType::Limit, None, "10", Side::Buy)
        )
        .is_err());
        // 价格越界。
        assert!(prepare_order(
            &spot_row("0.01"),
            None,
            &req(OrderType::Limit, Some("1.5"), "10", Side::Buy)
        )
        .is_err());
    }

    #[test]
    fn salt_monotonic_and_within_safe_integer() {
        let u = user_with("");
        let a = u.next_salt();
        let b = u.next_salt();
        assert!(b >= a);
        assert!(
            a < (1u64 << 53),
            "salt 必须保持 JS Number 安全整数口径（文档 NOTE）"
        );
    }
}

// =====================================================================
// REST 流程回归：本地 mock server（零外联，全部验证走仿真通道）
// =====================================================================

#[cfg(test)]
mod rest_tests {
    use super::*;
    use crate::api::OrderPositionSide;
    use std::net::SocketAddr;
    use std::sync::Mutex;

    /// 服务器收到的请求（方法、路径、头部、原文 body）。
    #[derive(Debug, Clone)]
    struct Seen {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    impl Seen {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }
    }

    /// 起一次性 mock server：路由表 method+path → (status, body)，逐请求记录。
    /// 返回（基址, 记录）。连接用完即 close，测试结束 tokio task 自然回收。
    async fn mock_server(
        routes: Vec<(&'static str, &'static str, u16, String)>,
    ) -> (String, Arc<Mutex<Vec<Seen>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
        let routes = Arc::new(routes);
        let seen_task = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let routes = Arc::clone(&routes);
                let seen = Arc::clone(&seen_task);
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    // 读头（直到空行），再按 Content-Length 读体。
                    let mut buf = Vec::new();
                    let mut byte = [0u8; 1];
                    let head = loop {
                        if sock.read(&mut byte).await.unwrap_or(0) == 0 {
                            break buf.clone();
                        }
                        buf.push(byte[0]);
                        if buf.ends_with(b"\r\n\r\n") {
                            break buf.clone();
                        }
                        if buf.len() > 64 * 1024 {
                            return;
                        }
                    };
                    let head_s = String::from_utf8_lossy(&head).to_string();
                    let mut lines = head_s.split("\r\n");
                    let Some(reqline) = lines.next() else { return };
                    let mut it = reqline.split(' ');
                    let (Some(method), Some(path)) = (it.next(), it.next()) else {
                        return;
                    };
                    let mut headers = Vec::new();
                    for l in lines {
                        if l.is_empty() {
                            break;
                        }
                        if let Some((k, v)) = l.split_once(':') {
                            headers.push((k.trim().to_string(), v.trim().to_string()));
                        }
                    }
                    let clen: usize = headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, v)| v.parse().ok())
                        .unwrap_or(0);
                    let mut body = vec![0u8; clen];
                    if clen > 0 {
                        sock.read_exact(&mut body).await.ok();
                    }
                    let body = String::from_utf8_lossy(&body).to_string();
                    seen.lock().unwrap().push(Seen {
                        method: method.to_string(),
                        path: path.to_string(),
                        headers,
                        body,
                    });
                    let (status, resp_body) = routes
                        .iter()
                        .find(|(m, p, _, _)| *m == method && path.starts_with(p))
                        .map(|(_, _, s, b)| (*s, b.clone()))
                        .unwrap_or((404, "{\"error\":\"no route\"}".to_string()));
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    const TEST_SECRET: &str = "e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e";
    /// L2 api secret 的 base64 形态（mock server 用同一把 key 复算 HMAC 验签）。
    const L2_SECRET_B64: &str = "dGVzdC1zZWNyZXQ=";
    const L2_API_KEY: &str = "7b1e2d60-6f9a-4dd7-8f3e-21b8f94c77a2";

    fn derive_ok() -> String {
        serde_json::json!({
            "apiKey": L2_API_KEY,
            "secret": L2_SECRET_B64,
            "passphrase": "pp-9fH3kL7m"
        })
        .to_string()
    }

    /// 指向 mock 的用户主体 + 预置规则（token=1075，tick 0.01，min 1）。
    async fn user_at(base: &str) -> PolymarketUser {
        user_at_with_maker(base, "").await
    }

    async fn user_at_with_maker(base: &str, maker: &str) -> PolymarketUser {
        let rules = Arc::new(OrderRuleTable::new());
        let row = rules::parse_book(
            "1075",
            &serde_json::json!({"tick_size": "0.01", "min_order_size": "1"}),
            0,
        )
        .unwrap();
        rules.put(row);
        PolymarketUser::new(
            Client::new(),
            rules,
            Arc::new(QuoteTable::new()),
            maker,
            TEST_SECRET,
            None,
            Endpoints {
                rest: base.to_string(),
                data_rest: base.to_string(),
                ws: base.to_string(),
            },
        )
        .unwrap()
    }

    fn place_req(
        order_type: OrderType,
        price: Option<&str>,
        qty: &str,
        side: Side,
    ) -> PlaceOrderRequest {
        PlaceOrderRequest {
            instrument: "1075".into(),
            instrument_type: trading_models::InstrumentType::Spot,
            side,
            order_type,
            price: price.map(|p| p.parse().unwrap()),
            quantity: qty.parse().unwrap(),
            reduce_only: false,
            position_side: OrderPositionSide::Both,
            time_in_force: None,
            client_order_id: "0xe5ef414515074ad0a89093bd82919e3e".into(),
        }
    }

    #[tokio::test]
    async fn derive_l2_sends_l1_headers() {
        let (base, seen) =
            mock_server(vec![("GET", "/auth/derive-api-key", 200, derive_ok())]).await;
        let u = user_at(&base).await;
        let creds = u.creds(false).await.expect("derive");
        assert_eq!(creds.api_key, L2_API_KEY);
        let req = &seen.lock().unwrap()[0];
        assert_eq!(req.method, "GET");
        // L1 头四件套齐备，签名为 65 字节 hex。
        assert!(req.header("POLY_ADDRESS").unwrap().starts_with("0x"));
        let sig = req.header("POLY_SIGNATURE").unwrap();
        assert_eq!(sig.len(), 132);
        assert!(req.header("POLY_TIMESTAMP").unwrap().parse::<u64>().is_ok());
        assert_eq!(req.header("POLY_NONCE"), Some("0"));
    }

    #[tokio::test]
    async fn place_limit_gtc_flow_with_verifiable_l2() {
        let ok = serde_json::json!({
            "success": true, "errorMsg": "", "orderID": "0xff354cd7",
            "status": "live", "makingAmount": "5.2", "takingAmount": "10"
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_at(&base).await;
        let ack = u
            .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
            .await
            .expect("ack");
        assert!(ack.accepted);
        assert_eq!(ack.status, OrderStatus::New);
        assert_eq!(ack.exchange_order_id.as_deref(), Some("0xff354cd7"));
        assert_eq!(ack.placed_price, Some(dec("0.52")));
        assert_eq!(ack.placed_quantity, Some(dec("10")));
        // 映射登记（供用户流回报补全 cloid）。
        assert_eq!(
            u.ids
                .oid_of("0xe5ef414515074ad0a89093bd82919e3e")
                .as_deref(),
            Some("0xff354cd7")
        );

        let post = seen.lock().unwrap().pop().unwrap();
        assert_eq!(post.path, "/order");
        // L2 头 + 五件套。
        assert_eq!(post.header("POLY_API_KEY"), Some(L2_API_KEY));
        assert_eq!(post.header("POLY_PASSPHRASE"), Some("pp-9fH3kL7m"));
        // 服务端立场复算 HMAC：timestamp+POST+/order+body —— 逐字节钉死签名链。
        let ts = post.header("POLY_TIMESTAMP").unwrap();
        let msg = format!("{}POST/order{}", ts, post.body);
        let expect = auth::l2_signature(L2_SECRET_B64, &msg).unwrap();
        assert_eq!(post.header("POLY_SIGNATURE"), Some(expect.as_str()));

        // body 结构与文档示例逐字段核对。
        let body: Value = serde_json::from_str(&post.body).unwrap();
        assert_eq!(body["orderType"], "GTC");
        assert_eq!(body["deferExec"], false);
        assert_eq!(body["owner"], L2_API_KEY);
        let o = &body["order"];
        assert_eq!(o["side"], "BUY");
        assert_eq!(o["makerAmount"], "5200000"); // 0.52×10 USD ×1e6
        assert_eq!(o["takerAmount"], "10000000"); // 10 份 ×1e6
        assert_eq!(o["expiration"], "0");
        assert_eq!(o["signatureType"], 0);
        assert_eq!(o["tokenId"], "1075");
        assert_eq!(o["signature"].as_str().unwrap().len(), 132);
        assert!(o["timestamp"].is_string(), "timestamp wire 为字符串毫秒");
    }

    #[tokio::test]
    async fn place_market_maps_to_fak_with_book_bound() {
        let ok = serde_json::json!({"success": true, "orderID": "0xfak1", "status": "matched"})
            .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_at(&base).await;
        // 市价需盘口：写入 best bid/ask。
        u.quotes.put(
            &Instrument::new(Venue::Polymarket, MarketKind::Spot, "1075"),
            trading_models::Quote {
                last: None,
                mark: None,
                mid: Some(dec("0.52")),
                book: Some(trading_models::TopOfBook::new(
                    Some(dec("0.51")),
                    Some(dec("0.53")),
                )),
                ts_exchange_ms: 1,
                ts_recv_ms: 1,
            },
        );
        let ack = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .expect("ack");
        // 市价→对手价限价口径回报。
        assert_eq!(ack.placed_type, Some(OrderType::Limit));
        assert_eq!(ack.placed_price, Some(dec("0.53")));
        let post = seen.lock().unwrap().pop().unwrap();
        let body: Value = serde_json::from_str(&post.body).unwrap();
        assert_eq!(body["orderType"], "FAK");
    }

    #[tokio::test]
    async fn place_market_without_book_and_rest_book_failure_is_precheck_reject() {
        // 无本地 WS 盘口且公开 REST /book 失败：明确预检错误（未触网），classify 归 Rejected。
        let (base, seen) =
            mock_server(vec![("GET", "/auth/derive-api-key", 200, derive_ok())]).await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("市价盘口获取失败"), "报错原文：{e}");
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Rejected);
        // 未产生下单请求。
        assert!(seen
            .lock()
            .unwrap()
            .iter()
            .all(|r| !(r.method == "POST" && r.path.starts_with("/order"))));
    }

    fn book_ok(bid: &str, ask: &str) -> String {
        serde_json::json!({
            "market": "0xcond",
            "asset_id": "1075",
            "bids": [{"price": bid, "size": "100"}],
            "asks": [{"price": ask, "size": "100"}],
            "min_order_size": "1",
            "tick_size": "0.01",
            "neg_risk": false
        })
        .to_string()
    }

    fn user_with_rules_at(base: &str, with_rule: bool) -> PolymarketUser {
        let rules = Arc::new(OrderRuleTable::new());
        if with_rule {
            let row = rules::parse_book(
                "1075",
                &serde_json::json!({"tick_size": "0.01", "min_order_size": "1"}),
                0,
            )
            .unwrap();
            rules.put(row);
        }
        PolymarketUser::new(
            Client::new(),
            rules,
            Arc::new(QuoteTable::new()),
            "",
            TEST_SECRET,
            None,
            Endpoints {
                rest: base.to_string(),
                data_rest: base.to_string(),
                ws: base.to_string(),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn place_market_falls_back_to_rest_book_when_ws_missing() {
        let ok = serde_json::json!({"success": true, "orderID": "0xfak-rest", "status": "matched"})
            .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/book", 200, book_ok("0.51", "0.53")),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_at(&base).await;
        let ack = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .expect("ack");
        assert_eq!(ack.placed_price, Some(dec("0.53")));
        assert_eq!(ack.placed_type, Some(OrderType::Limit));
        let reqs = seen.lock().unwrap();
        let book_reqs: Vec<&Seen> = reqs
            .iter()
            .filter(|r| r.method == "GET" && r.path.starts_with("/book"))
            .collect();
        assert_eq!(book_reqs.len(), 1, "缺本地盘口应按需拉一次 REST /book");
        assert!(
            book_reqs[0].path.contains("token_id=1075"),
            "path={}",
            book_reqs[0].path
        );
        let post = reqs
            .iter()
            .find(|r| r.method == "POST" && r.path == "/order")
            .expect("应发起下单");
        let body: Value = serde_json::from_str(&post.body).unwrap();
        assert_eq!(body["orderType"], "FAK");
    }

    #[tokio::test]
    async fn place_market_sell_uses_rest_book_bid() {
        let ok = serde_json::json!({"success": true, "orderID": "0xfak-sell", "status": "matched"})
            .to_string();
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/book", 200, book_ok("0.51", "0.53")),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_at(&base).await;
        let ack = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Sell))
            .await
            .expect("ack");
        assert_eq!(ack.placed_price, Some(dec("0.51")));
    }

    #[tokio::test]
    async fn place_market_rest_book_http_error_is_precheck_reject() {
        let (base, seen) = mock_server(vec![
            ("GET", "/book", 500, "{\"error\":\"boom\"}".to_string()),
            ("POST", "/order", 200, "{}".to_string()),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("polymarket 预检") && e.to_string().contains("市价盘口获取失败"),
            "报错原文：{e}"
        );
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Rejected);
        assert!(seen
            .lock()
            .unwrap()
            .iter()
            .all(|r| !(r.method == "POST" && r.path.starts_with("/order"))));
    }

    #[tokio::test]
    async fn place_market_rest_book_empty_is_precheck_reject() {
        let empty = serde_json::json!({
            "asset_id": "1075", "bids": [], "asks": [],
            "min_order_size": "1", "tick_size": "0.01"
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/book", 200, empty),
            ("POST", "/order", 200, "{}".to_string()),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("polymarket 预检") && e.to_string().contains("盘口为空"),
            "报错原文：{e}"
        );
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Rejected);
        assert!(seen
            .lock()
            .unwrap()
            .iter()
            .all(|r| !(r.method == "POST" && r.path.starts_with("/order"))));
    }

    #[tokio::test]
    async fn place_market_missing_rule_and_book_uses_single_rest_book_fetch() {
        let ok = serde_json::json!({"success": true, "orderID": "0xfak-one", "status": "matched"})
            .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/book", 200, book_ok("0.51", "0.53")),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_with_rules_at(&base, false);
        let ack = u
            .place_order(&place_req(OrderType::Market, None, "10", Side::Buy))
            .await
            .expect("ack");
        assert_eq!(ack.placed_price, Some(dec("0.53")));
        let reqs = seen.lock().unwrap();
        assert_eq!(
            reqs.iter()
                .filter(|r| r.method == "GET" && r.path.starts_with("/book"))
                .count(),
            1,
            "规则与盘口同缺时应复用同一次 /book 响应"
        );
    }

    #[tokio::test]
    async fn signed_429_and_5xx_are_indeterminate_without_reject_wording() {
        for status in [429u16, 503] {
            let (base, _) = mock_server(vec![
                ("GET", "/auth/derive-api-key", 200, derive_ok()),
                (
                    "POST",
                    "/order",
                    status,
                    "<html>upstream error</html>".to_string(),
                ),
            ])
            .await;
            let u = user_at(&base).await;
            let e = u
                .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
                .await
                .unwrap_err();
            let msg = e.to_string();
            assert!(
                msg.contains("应答不确定"),
                "HTTP {status} 应归应答不确定：{msg}"
            );
            assert!(
                !msg.contains("拒绝下单"),
                "HTTP {status} 不应带拒绝下单：{msg}"
            );
            assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Indeterminate);
        }
    }

    #[tokio::test]
    async fn signed_network_error_is_indeterminate_without_reject_wording() {
        let u = user_at("http://127.0.0.1:1").await;
        *u.l2.lock().await = Some(L2Creds {
            api_key: L2_API_KEY.to_string(),
            secret_b64: L2_SECRET_B64.to_string(),
            passphrase: "pp".to_string(),
        });
        let e = u
            .signed(reqwest::Method::POST, "/order", &[], Some("{}"))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("应答不确定"), "网络错应归应答不确定：{msg}");
        assert!(!msg.contains("拒绝下单"), "网络错不应带拒绝下单：{msg}");
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Indeterminate);
    }

    #[tokio::test]
    async fn signed_401_clears_l2_cache_and_stays_indeterminate() {
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "POST",
                "/order",
                401,
                serde_json::json!({"error":"unauthorized"}).to_string(),
            ),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(
            msg.contains("401") && msg.contains("鉴权失败"),
            "报错原文：{msg}"
        );
        assert!(!msg.contains("拒绝下单"), "401 不应带拒绝下单：{msg}");
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Indeterminate);
        assert!(u.l2.lock().await.is_none(), "401 后必须清空 L2 缓存");
    }

    #[tokio::test]
    async fn signed_non_order_failures_do_not_say_reject_order() {
        // GET 查单 404 → 查单文案。
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "GET",
                "/data/order/",
                404,
                serde_json::json!({"error":"order not found"}).to_string(),
            ),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .signed(reqwest::Method::GET, "/data/order/0xff", &[], None)
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("查单"), "GET 查单失败文案应含查单：{msg}");
        assert!(!msg.contains("拒绝下单"), "查单失败不得复用拒绝下单：{msg}");

        // DELETE 撤单 500 → 撤单 + 应答不确定。
        let (base2, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("DELETE", "/order", 500, "{\"error\":\"boom\"}".to_string()),
        ])
        .await;
        let u2 = user_at(&base2).await;
        let e = u2
            .cancel_order("1075", &OrderRef::new("0xc").with_exchange("0xff354cd7"))
            .await
            .unwrap_err();
        let msg = e.to_string();
        assert!(
            msg.contains("撤单") && msg.contains("应答不确定"),
            "报错原文：{msg}"
        );
        assert!(!msg.contains("拒绝下单"), "撤单失败不得复用拒绝下单：{msg}");

        // GET 查余额 403 → 查余额文案。
        let (base3, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "GET",
                "/balance-allowance",
                403,
                "{\"error\":\"forbidden\"}".to_string(),
            ),
        ])
        .await;
        let u3 = user_at(&base3).await;
        let e = u3.get_balance().await.unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("查余额"), "查余额失败文案应含查余额：{msg}");
        assert!(
            !msg.contains("拒绝下单"),
            "查余额失败不得复用拒绝下单：{msg}"
        );
    }

    #[tokio::test]
    async fn place_rejected_by_exchange_is_classified_rejected() {
        let rej = serde_json::json!({
            "success": false, "errorMsg": "not enough balance / allowance",
            "orderID": "", "status": ""
        })
        .to_string();
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("POST", "/order", 200, rej),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
            .await
            .unwrap_err();
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Rejected);
        // 原始 errorMsg 透传（报错引用原文）。
        assert!(e.to_string().contains("not enough balance / allowance"));
    }

    #[tokio::test]
    async fn place_http_4xx_is_rejected_with_error_field() {
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "POST",
                "/order",
                400,
                serde_json::json!({"error":"Price breaks minimum tick size rule","code":"tick_rule"})
                    .to_string(),
            ),
        ])
        .await;
        let u = user_at(&base).await;
        let e = u
            .place_order(&place_req(OrderType::Limit, Some("0.527"), "10", Side::Buy))
            .await
            .unwrap_err();
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Rejected);
        assert!(e.to_string().contains("tick size"));
    }

    #[tokio::test]
    async fn network_error_is_indeterminate() {
        // 空路由 404 也走错误路径？不——测真实断网：指向不可达端口。
        let u = PolymarketUser::new(
            Client::new(),
            Arc::new(OrderRuleTable::new()),
            Arc::new(QuoteTable::new()),
            "",
            TEST_SECRET,
            None,
            Endpoints {
                rest: "http://127.0.0.1:1".into(),
                data_rest: "http://127.0.0.1:1".into(),
                ws: "ws://127.0.0.1:1".into(),
            },
        )
        .unwrap();
        let e = u
            .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
            .await
            .unwrap_err();
        // 规格获取失败发生在触网前但带重试语义 → 保守 Indeterminate。
        assert_eq!(u.classify_place_error(&e), PlaceErrorKind::Indeterminate);
    }

    #[tokio::test]
    async fn cancel_flow_canceled_and_not_canceled() {
        let ok = serde_json::json!({"canceled": ["0xff354cd7"], "not_canceled": {}}).to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("DELETE", "/order", 200, ok),
        ])
        .await;
        let u = user_at(&base).await;
        // 预登映射：撤单成功属终态，须成对清理（N1 有界策略入口）。
        u.ids().put("0xff354cd7", "0xc");
        let ack = u
            .cancel_order("1075", &OrderRef::new("0xc").with_exchange("0xff354cd7"))
            .await
            .expect("canceled");
        assert_eq!(ack.status, OrderStatus::Canceled);
        assert_eq!(u.ids().cloid_of("0xff354cd7"), None, "终态后映射应清除");
        assert_eq!(u.ids().oid_of("0xc"), None);
        let del = seen.lock().unwrap().pop().unwrap();
        let body: Value = serde_json::from_str(&del.body).unwrap();
        assert_eq!(body["order_id"], "0xff354cd7");

        // not_canceled → 明确失败（已撮合不可撤）。
        let nc = serde_json::json!({"canceled": [], "not_canceled": {"0xff354cd7": "order already matched"}})
            .to_string();
        let (base2, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("DELETE", "/order", 200, nc),
        ])
        .await;
        let u2 = user_at(&base2).await;
        let e = u2
            .cancel_order("1075", &OrderRef::new("0xc").with_exchange("0xff354cd7"))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("order already matched"),
            "报错原文：{e}"
        );

        // 无服务端 id（重启后映射空）→ 预检错误，不触网。
        let e = u2
            .cancel_order("1075", &OrderRef::new("0xunknown"))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("缺交易所单号"), "报错原文：{e}");
    }

    #[tokio::test]
    async fn query_found_not_exists_unavailable() {
        let found = serde_json::json!({
            "id": "0xff354cd7", "market": "0xcond", "asset_id": "1075",
            "side": "BUY", "price": "0.52", "original_size": "10",
            "size_matched": "10", "order_type": "GTC", "status": "MATCHED"
        })
        .to_string();
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/data/order/", 200, found),
        ])
        .await;
        let u = user_at(&base).await;
        match u
            .query_order("1075", &OrderRef::new("0xc").with_exchange("0xff354cd7"))
            .await
        {
            OrderLookup::Found(s) => {
                assert_eq!(s.status, OrderStatus::Filled);
                assert_eq!(s.filled_quantity, dec("10"));
                assert_eq!(s.client_order_id.as_deref(), Some("0xc"));
            }
            other => panic!("期望 Found，实际 {other:?}"),
        }

        // 空应答 → NotExists（交易所确认查无）。
        let (base2, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/data/order/", 200, "null".to_string()),
        ])
        .await;
        let u2 = user_at(&base2).await;
        assert!(matches!(
            u2.query_order("1075", &OrderRef::new("0xc").with_exchange("0xnone"))
                .await,
            OrderLookup::NotExists
        ));

        // 无 id → Unavailable（查询本身无从发起）。
        assert!(matches!(
            u2.query_order("1075", &OrderRef::new("0c")).await,
            OrderLookup::Unavailable
        ));
    }

    #[tokio::test]
    async fn positions_paginates_with_cursor() {
        let page1 = serde_json::json!({
            "data": [{"token_id": "1075", "condition_id": "0xmarket", "current_size": "125.5", "avg_price": "0.42",
                       "entry_cost_usdc": "52.71", "current_price": "0.49", "current_value": "61.5",
                       "unrealized_pnl": "8.79", "status": "OPEN"},
                      {"token_id": "zero", "condition_id": "0xmarket", "current_size": "0"}],
            "pagination": {"limit": 500, "has_more": true, "next_cursor": "CURSOR2"}
        })
        .to_string();
        let page2 = serde_json::json!({
            "data": [{"token_id": "777", "condition_id": "0xmarket", "current_size": "20", "avg_price": "0.6",
                       "entry_cost_usdc": "12", "current_price": "0.5", "current_value": "10",
                       "status": "OPEN"}],
            "pagination": {"limit": 500, "has_more": false, "next_cursor": ""}
        })
        .to_string();

        // 顺序化 mock：第一次回 page1、第二次回 page2。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bodies = Arc::new(std::sync::Mutex::new(vec![
            page1.clone(),
            page2.clone(),
            page1,
            page2,
        ]));
        let seen2: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
        let bodies_task = Arc::clone(&bodies);
        let seen_task = Arc::clone(&seen2);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    continue;
                };
                let bodies = Arc::clone(&bodies_task);
                let seen = Arc::clone(&seen_task);
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = Vec::new();
                    let mut b = [0u8; 1];
                    loop {
                        if sock.read(&mut b).await.unwrap_or(0) == 0 {
                            return;
                        }
                        buf.push(b[0]);
                        if buf.ends_with(b"\r\n\r\n") {
                            break;
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).to_string();
                    let path = head
                        .lines()
                        .next()
                        .and_then(|l| l.split(' ').nth(1).map(str::to_string))
                        .unwrap_or_default();
                    seen.lock().unwrap().push(Seen {
                        method: "GET".into(),
                        path: path.clone(),
                        headers: Vec::new(),
                        body: String::new(),
                    });
                    let resp_body = bodies.lock().unwrap().remove(0);
                    let resp = format!(
                        "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let u = user_at(&format!("http://{addr}")).await;
        let rows = u.get_positions().await.expect("positions");
        assert_eq!(rows.len(), 2, "两页应合并");
        assert_eq!(rows[0].instrument, "1075");
        assert_eq!(rows[1].instrument, "777");
        assert_eq!(rows[0].entry_price, dec("0.42"));
        assert_eq!(rows[0].margin, Some(dec("52.71")));

        let snapshot = u.get_position_snapshot().await.expect("snapshot");
        assert_eq!(snapshot.positions.len(), 2);
        assert_eq!(snapshot.market_meta.len(), 2, "0 量行不产生市场元数据");
        assert!(snapshot
            .market_meta
            .iter()
            .all(|meta| meta.condition_id == "0xmarket"));
        // 第二页请求必须带 cursor；get_positions 与 snapshot 两条路径各翻一轮。
        let seen = seen2.lock().unwrap();
        assert_eq!(seen.len(), 4);
        assert!(!seen[0].path.contains("cursor="), "首屏不带游标");
        assert!(
            seen[1].path.contains("cursor=CURSOR2"),
            "翻页带游标：{}",
            seen[1].path
        );
        assert!(!seen[2].path.contains("cursor="));
        assert!(seen[3].path.contains("cursor=CURSOR2"));
    }

    #[tokio::test]
    async fn reference_price_uses_midpoint() {
        let (base, _) = mock_server(vec![(
            "GET",
            "/midpoint",
            200,
            "{\"mid\":\"0.085\"}".to_string(),
        )])
        .await;
        let u = user_at(&base).await;
        let r = u.get_reference_price("1075").await.unwrap();
        assert_eq!(r.price, dec("0.085"));
        assert_eq!(r.basis, PriceBasis::Mid);
    }

    #[tokio::test]
    async fn set_leverage_unsupported() {
        let u = user_at("http://127.0.0.1:1").await;
        let e = u.set_leverage("1075", 3).await.unwrap_err();
        assert!(e.to_string().contains("不支持"), "报错原文：{e}");
    }

    /// N2：（重）连后 GET /data/orders 回填——两页游标拼接、命中 IdMap 补 cloid、
    /// 未命中行留空 cid（宿主按落库 oid 回查）、请求带 L2 五头。
    #[tokio::test]
    async fn backfill_open_orders_pages_and_maps_cloid() {
        let page1 = serde_json::json!({
            "data": [
                {"id":"0xoid1","asset_id":"1075","side":"BUY","price":"0.52",
                 "size_matched":"3","original_size":"10","status":"LIVE","order_type":"GTC"},
                {"id":"0xoid2","asset_id":"1076","side":"SELL","price":"0.61",
                 "size_matched":"0","original_size":"5","status":"LIVE","order_type":"GTC"}
            ],
            "next_cursor": "Mg=="
        })
        .to_string();
        let page2 = serde_json::json!({
            "data": [{"id":"0xoid3","asset_id":"1077","side":"BUY","price":"0.30",
                      "size_matched":"0","original_size":"20","status":"LIVE","order_type":"GTC"}],
            "next_cursor": "LTE="
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/data/orders?next_cursor=MA%3D%3D", 200, page1),
            ("GET", "/data/orders?next_cursor=Mg%3D%3D", 200, page2),
        ])
        .await;
        let u = user_at(&base).await;
        u.ids().put("0xoid1", "0xc1");
        let creds = u.creds(false).await.expect("l2");
        let evs = backfill_open_orders(
            u.http.clone(),
            u.endpoints.rest.clone(),
            u.signer.clone(),
            creds.clone(),
            Arc::clone(&u.ids),
        )
        .await;
        assert_eq!(evs.len(), 3, "两页共 3 行应全部回填");
        match (&evs[0], &evs[1], &evs[2]) {
            (
                crate::api::AccountEvent::Order(a),
                crate::api::AccountEvent::Order(b),
                crate::api::AccountEvent::Order(c),
            ) => {
                assert_eq!(
                    a.client_order_id.as_deref(),
                    Some("0xc1"),
                    "命中映射补 cloid"
                );
                assert_eq!(a.exchange_order_id.as_deref(), Some("0xoid1"));
                assert_eq!(a.instrument, "1075");
                assert_eq!(a.status, OrderStatus::New);
                assert_eq!(a.filled_quantity, dec("3"));
                assert_eq!(b.client_order_id, None, "未命中留空由宿主按 oid 回查");
                assert_eq!(c.instrument, "1077");
            }
            other => panic!("期望三条 Order，得到 {other:?}"),
        }
        let reqs = seen.lock().unwrap();
        let order_reqs: Vec<&Seen> = reqs
            .iter()
            .filter(|r| r.method == "GET" && r.path.starts_with("/data/orders"))
            .collect();
        assert_eq!(order_reqs.len(), 2, "应按游标翻页两次");
        assert!(order_reqs[1]
            .path
            .starts_with("/data/orders?next_cursor=Mg%3D%3D"));
        // L2 五头齐备（回填走签名而非匿名口）。
        let h = &order_reqs[0];
        assert_eq!(h.header("POLY_API_KEY"), Some(L2_API_KEY));
        assert!(h.header("POLY_SIGNATURE").is_some());
        assert!(h.header("POLY_PASSPHRASE").is_some());
    }

    /// N2 兜底面：/data/orders 出错 → 空事件 + 不 panic（WS/对账兜底不受影响）；
    /// 裸数组应答形态兼容。
    #[tokio::test]
    async fn backfill_degrades_on_error_and_accepts_bare_array() {
        let (base, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "GET",
                "/data/orders",
                500,
                "{\"error\":\"boom\"}".to_string(),
            ),
        ])
        .await;
        let u = user_at(&base).await;
        let creds = u.creds(false).await.expect("l2");
        let evs = backfill_open_orders(
            u.http.clone(),
            u.endpoints.rest.clone(),
            u.signer.clone(),
            creds.clone(),
            Arc::clone(&u.ids),
        )
        .await;
        assert!(evs.is_empty(), "失败应降级为空");

        let bare = serde_json::json!([{"id":"0xoid9","asset_id":"1","price":"0.5",
            "size_matched":"0","original_size":"1","status":"LIVE"}])
        .to_string();
        let (base2, _) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/data/orders", 200, bare),
        ])
        .await;
        let u2 = user_at(&base2).await;
        let creds2 = u2.creds(false).await.expect("l2");
        let evs2 = backfill_open_orders(
            u2.http.clone(),
            u2.endpoints.rest.clone(),
            u2.signer.clone(),
            creds2,
            Arc::clone(&u2.ids),
        )
        .await;
        assert_eq!(evs2.len(), 1, "裸数组也应解析一行");
    }

    fn dec(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    /// 指向 mock 的用户主体（指定 signature_type），规则预置 token=1075。
    async fn user_at_with_signature_type(base: &str, signature_type: Option<u8>) -> PolymarketUser {
        let rules = Arc::new(OrderRuleTable::new());
        let row = rules::parse_book(
            "1075",
            &serde_json::json!({"tick_size": "0.01", "min_order_size": "1"}),
            0,
        )
        .unwrap();
        rules.put(row);
        PolymarketUser::new(
            Client::new(),
            rules,
            Arc::new(QuoteTable::new()),
            "",
            TEST_SECRET,
            signature_type,
            Endpoints {
                rest: base.to_string(),
                data_rest: base.to_string(),
                ws: base.to_string(),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn signature_type_two_is_used_by_balance_and_order_signing() {
        let ok = serde_json::json!({
            "success": true, "errorMsg": "", "orderID": "0xsig2",
            "status": "live", "makingAmount": "5.2", "takingAmount": "10"
        })
        .to_string();
        let bal = serde_json::json!({
            "balance": "1000000",
            "allowances": {"0xabc": "1000000"}
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/balance-allowance", 200, bal),
            ("POST", "/order", 200, ok),
        ])
        .await;
        let u = user_at_with_signature_type(&base, Some(2)).await;

        let rows = u.get_balance().await.expect("balance");
        assert_eq!(rows.len(), 1);
        let ack = u
            .place_order(&place_req(OrderType::Limit, Some("0.52"), "10", Side::Buy))
            .await
            .expect("ack");
        assert!(ack.accepted);

        let reqs = seen.lock().unwrap();
        let bal_req = reqs
            .iter()
            .find(|r| r.path.starts_with("/balance-allowance"))
            .expect("balance request");
        assert!(
            bal_req.path.contains("signature_type=2"),
            "余额查询必须使用配置的 signature_type：{}",
            bal_req.path
        );
        let post = reqs
            .iter()
            .find(|r| r.method == "POST" && r.path == "/order")
            .expect("order request");
        let body: Value = serde_json::from_str(&post.body).unwrap();
        let o = &body["order"];
        assert_eq!(o["signatureType"], 2, "请求体 signatureType 必须为 2");

        // EIP-712 签名必须与 signature_type=2 的字段复算一致（且不同于 type=0）。
        let key = SigningKey::from_slice(&hex::decode(TEST_SECRET).unwrap()).unwrap();
        let expected = |sig_type: u8| {
            let fields = auth::OrderFields {
                salt: o["salt"].as_u64().unwrap(),
                maker: o["maker"].as_str().unwrap(),
                signer: o["signer"].as_str().unwrap(),
                token_id: o["tokenId"].as_str().unwrap(),
                maker_amount: dec("5.20"),
                taker_amount: dec("10"),
                side: 0,
                signature_type: sig_type,
                timestamp_ms: o["timestamp"].as_str().unwrap().parse().unwrap(),
                domain_version: "2",
                exchange_address: rules::EXCHANGE_CTF_CONTRACT,
            };
            auth::sign_order(&key, &fields).unwrap()
        };
        let sig2 = expected(2);
        let sig0 = expected(0);
        assert_eq!(o["signature"].as_str(), Some(sig2.as_str()));
        assert_ne!(sig2, sig0);
    }

    #[tokio::test]
    async fn get_balance_reads_collateral_allowance_with_l2() {
        let bal = serde_json::json!({
            "balance": "1234567",
            "allowances": {"0xabc": "1234567"}
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/balance-allowance", 200, bal),
        ])
        .await;
        let u = user_at(&base).await;
        let rows = u.get_balance().await.expect("balance");
        assert_eq!(rows.len(), 1);
        let b = &rows[0];
        assert_eq!(b.currency, "USDC");
        assert_eq!(b.equity, dec("1.234567"));
        assert_eq!(b.available, dec("1.234567"));
        assert_eq!(b.margin_used, None);
        assert_eq!(b.unrealized_pnl, None);
        assert_eq!(b.update_ms, None);

        let reqs = seen.lock().unwrap();
        let r = reqs
            .iter()
            .find(|r| r.path.starts_with("/balance-allowance"))
            .expect("balance request");
        assert_eq!(r.method, "GET");
        assert!(r.path.contains("asset_type=COLLATERAL"), "path={}", r.path);
        assert!(r.path.contains("signature_type=0"), "path={}", r.path);
        assert_eq!(r.header("POLY_API_KEY"), Some(L2_API_KEY));
        assert!(r.header("POLY_PASSPHRASE").is_some());
        let ts = r.header("POLY_TIMESTAMP").unwrap();
        let msg = format!("{ts}GET/balance-allowance");
        let expect = auth::l2_signature(L2_SECRET_B64, &msg).unwrap();
        assert_eq!(r.header("POLY_SIGNATURE"), Some(expect.as_str()));
    }

    #[tokio::test]
    async fn get_balance_uses_signature_type1_for_proxy_wallet() {
        let bal = serde_json::json!({
            "balance": "2500000",
            "allowances": {"0xE111180000d2663C0091e4f400237545B87B996B": "2500000"}
        })
        .to_string();
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            ("GET", "/balance-allowance", 200, bal),
        ])
        .await;
        // maker 为与私钥 signer 不同的代理钱包 → signature_type=1。
        let u = user_at_with_maker(&base, "0x8ba1f109551bD432803012645Ac136ddd64DBA72").await;
        assert_eq!(u.signature_type, 1);

        let rows = u.get_balance().await.expect("balance");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].currency, "USDC");
        assert_eq!(rows[0].equity, dec("2.5"));
        assert_eq!(rows[0].available, dec("2.5"));

        let reqs = seen.lock().unwrap();
        let r = reqs
            .iter()
            .find(|r| r.path.starts_with("/balance-allowance"))
            .expect("balance request");
        assert!(r.path.contains("asset_type=COLLATERAL"), "path={}", r.path);
        assert!(r.path.contains("signature_type=1"), "path={}", r.path);
        assert!(!r.path.contains("signature_type=0"), "path={}", r.path);
    }

    #[tokio::test]
    async fn get_balance_401_clears_l2_cache_and_errors() {
        let (base, seen) = mock_server(vec![
            ("GET", "/auth/derive-api-key", 200, derive_ok()),
            (
                "GET",
                "/balance-allowance",
                401,
                "{\"error\":\"unauthorized\"}".to_string(),
            ),
        ])
        .await;
        let u = user_at(&base).await;
        // 先派生并缓存 L2 凭据。
        u.creds(false).await.expect("derive l2");
        assert!(u.l2.lock().await.is_some());

        let err = u.get_balance().await.expect_err("401 应报错");
        let msg = err.to_string();
        assert!(msg.contains("401"), "错误应包含 401：{msg}");
        assert!(msg.contains("鉴权失败"), "错误应说明鉴权失败：{msg}");
        assert!(msg.contains("缓存已清除"), "错误应说明缓存已清除：{msg}");
        // 401 后进程内 L2 缓存必须清空，下一轮重新派生。
        assert!(u.l2.lock().await.is_none(), "401 后 l2 缓存应清空");
        u.creds(false).await.expect("re-derive l2");
        let derive_calls = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path.starts_with("/auth/derive-api-key"))
            .count();
        assert_eq!(derive_calls, 2, "缓存清空后应重新派生一次");
    }
}
