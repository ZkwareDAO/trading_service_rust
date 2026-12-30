//! Polymarket 预测市场适配器（二元 outcome token CLOB；骨架对齐 [`crate::hyperliquid`]）。
//!
//! 系统约定 Polymarket 份额的 `instrument_type=spot`：份额是 outcome token 的
//! 现货式持仓（单 token 只多不空，空头敞口=持有对立 token），无杠杆概念
//! （`set_leverage` 返回不支持）。标的原生符号 = CLOB token id（asset id，
//! 十进制大整数字符串）；condition id / slug 等市场元信息不进符号口径，
//! 差异不外泄到行情 key 与编排层。
//!
//! 接口口径（官方文档 docs.polymarket.com，2026-12-13 核实）：
//! * REST 交易 `https://clob.polymarket.com`：`POST /order`（下单）、
//!   `DELETE /order(s)`（撤单）、`GET /data/order/{id}`、`GET /data/orders`、
//!   `GET /data/trades`（查单/成交）；
//! * 公共行情 `GET /book`、`GET /midpoint`（无认证）；
//! * 持仓 `https://data-api.polymarket.com/v2/positions`（无认证，按钱包地址）；
//! * WS `wss://ws-subscriptions-clob.polymarket.com/ws/{market,user}`，
//!   应用层每 10s 发文本 `PING`、服务端回 `PONG`；
//! * 双层鉴权：L1 = 钱包私钥 EIP-712 签 `ClobAuth`（派生 CLOB API 凭据）、
//!   订单本体另签 EIP-712 `Order`；L2 = API 凭据 HMAC-SHA256 签请求头。
//!   凭证口径：api_key= maker 钱包地址、api_secret=签名私钥；L2 三元组
//!   （apiKey/secret/passphrase）运行时经 `GET /auth/derive-api-key` 派生并
//!   进程内缓存，不新增凭证变体、不落盘。
//!
//! 与 hyperliquid 的显著形态差异（均已在实现处注释）：
//! * 交易所无客户单号概念：回报只带服务端 order id，适配器维护
//!   oid↔cloid 内存映射补全 [`crate::api::OrderState::client_order_id`]；
//!   进程重启映射清空，在途单靠 REST 查单（用落库的 exchange_order_id）+
//!   仓位对账收敛，不新增持久化列；
//! * 无真市价单：市价在适配器内转「盘口对手价上界 + FAK」，与 HL 的
//!   「mid±滑点 IOC」同类（转换发生在适配器内）；
//! * 无 reduce_only 字段：平仓单即卖出手中份额，余额不足由交易所拒单兜底。
//!
//! 见 `docs/扩展交易所.md` 第三节、实现plan §2 W2-W6。

pub(crate) mod account_consumer;
pub(crate) mod auth;
pub(crate) mod codec;
pub(crate) mod endpoint;
pub(crate) mod mapping;
pub(crate) mod market;
pub(crate) mod pricing;
/// 对外暴露：provider 由 registry 装配引用。
pub mod provider;
pub(crate) mod rules;
pub(crate) mod services;
pub(crate) mod user_stream;
pub(crate) mod venue;
/// 规则预热降噪门（终态登记/退避/WARN 限频）；对外供服务侧 Gamma 判终注入。
pub mod warm_gate;
