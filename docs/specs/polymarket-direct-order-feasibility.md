# W37 调研：Polymarket 能否直接用 trading_service_rust 下单开仓

- 任务：W37 调研（纯调研，不实现、不下真实单、不碰实盘）
- 日期：2026-12-17
- 仓库基线：`origin/main@cec9635`（分支 `docs/w37-polymarket-direct-order-feasibility`）
- 安全声明：本调研只读源码与仓库内既有文档，**未读取、打开、复制或打印任何包含 key / 私钥 / secret / passphrase 的配置文件**；未访问需要真实凭证的接口；未下任何真实订单。测试私钥均为仓库既有公开 fixture（无资产）。

---

## 0. 核心结论摘要

1. **总体判定：条件可行**。HTTP API / 南向 WS 直接入口（`POST /api/v1/orders`、`SouthCommand`）在 EOA 口径下主链路完整、无致命断点，可到 `PolymarketUser::place_order`（EIP-712 签名订单 + L2 HMAC 签名 → `POST /order`）；但**规则引擎市价单存在确定性 Bug（会被改写成 GTC 限价挂单）**，且每个 `connect()` 重建 `PolymarketUser` 导致 `IdMap`/`L2Creds` 跨实例失联，实盘前建议先修 P0 缺口。
2. **支持的订单形态**：限价单 → `GTC`（`expiration="0"` 无到期）；市价单 → 适配器内转「盘口对手价限价 + `FAK`」（买吃卖一、卖吃买一，剩余未成交由交易所撤销），**不是 FOK**，且未实现滑点/深度游走。`StopMarket` / `TakeMarket` 直接拒绝；`time_in_force` 入参被忽略。
3. **支持的市场签名域**：`GET /book` 的 `neg_risk` 与 `version:"v2"` 已映射到 `domain_version` / `exchange_address`（CTF 标准 `"2"` / CTF 负风险 `"2"` / Protocol V2 `"3"`），三类域都具备签名选择能力；但依赖 `/book` 字段完整，缺失时回退 CTF 标准域（存在错签风险），且 11 字段 `Order` EIP-712 与三合约地址尚未经真实 CLOB 实盘验签。
4. **mock/paper 可用**：`config/venue.toml [polymarket]` 三个端点可覆盖到本地 mock server，仓库既有单测用公开测试私钥 + 127.0.0.1 mock 覆盖了下单/查单/撤单/余额/账户流/盘口全过程。无官方测试网，`is_testnet=true` 在构造账户主体时直接拒绝。
5. **真实账户可行但仍有缺口/待验证**：EOA（`signature_type=0`，或 `api_key` 留空自动推导）路径完整；真实资金开仓前**没有 allowance 预检**（`get_balance` 只报账户级 USDC 余额，按 W35/M4 裁定不报 spender allowance），只能靠交易所拒单（如 `not enough balance / allowance`）。`signature_type=1/2` 虽然已透传到签名与请求体，但模块头明确「Proxy/Safe/Deposit 的 ERC-7739 包裹本期不做」，真实可用性未验证，**不能直接当作可开仓**。
6. **新发现的高危缺陷（P0）**：
   - **P0-1 `PolymarketProvider::user` 每次 `connect()` 都新建 `PolymarketUser`（无 per-account 缓存）**：每次下单/撤单/查单/查余额都是新实例（新空 `IdMap` + 新 `l2` 缓存），下单实例写入的 `oid↔cloid` 不会到达 `user_stream` 实例，且每次 REST 调用重复 L1 派生。后果：WS 订单帧拿不到 `client_order_id`，瞬时成交若 WS 帧先于 `apply_ack` 到达会因无 `exchange_order_id` 无法回查而被丢帧（靠最迟 60s 的 REST 终态兜底补收敛）；`UNKNOWN` 且无 `exchange_order_id` 的订单 `query_order` 恒 `Unavailable`，无法自动收敛（`provider.rs:69-107`、`registry.rs:167-175`、`account_consumer.rs:73-76`、`venue.rs:770,836-845`、`event.rs:55-66`、`engine.rs:569-645`）。
   - **P0-2 规则引擎市价单被静默改写为 `GTC` 限价挂单**：`PolymarketProvider::prepare_placement` 在 `prepared.placed_type.is_some()` 时把 `request.order_type` 改写为 `Limit`（`provider.rs:161-168`），规则引擎把改写后的 request 交给 placer → `PolymarketUser::place_order` 见 `Limit` 将 wire `orderType` 置为 `"GTC"` 而非 `"FAK"`（`engine.rs:445,454-455,492-500`；`placer.rs:102`；`venue.rs:589-593`）。**规则引擎的市价开/平仓当前不可直接启用**。
7. **错误分桶**：429/5xx/网络错/401 归 `Indeterminate`（服务层落 `UNKNOWN` 等回报/查单收敛），预检失败与 POST `/order` 的 4xx 业务拒绝/`success=false` 归 `Rejected`（终态）。分类仍基于中文错误文案前缀匹配；W33 的结构化错误分类未合入本基线，W35 M3/D4 相关口径仍以文案约定为准。
8. **入口建议**：程序化策略优先走**南向 WS（`SouthCommand` / `strategy-client`）**（`signal_id` 必填去重、可复用 `client_order_id`、有 ack/order_event 回调）；人工/运维/一次性验证优先走 **HTTP API `POST /api/v1/orders`**（同步返回 PLACING，轮询结果，无 WS 握手/无 `signal_id`，但 REST 未见鉴权中间件，需网络隔离）。条件触发/风控自动化走规则引擎（需等规则/盘口预热，且市价规则先修 P0-2）。

---

## 1. 现有 Polymarket 下单/开仓链路

### 1.1 `place_order` 入口与参数

- 统一请求结构 `PlaceOrderRequest` 字段：`instrument`（即 CLOB token id）、`instrument_type`（Polymarket 仅接受 `spot`）、`side`、`order_type`、`price`、`quantity`、`reduce_only`、`position_side`、`time_in_force`、`client_order_id`（见 `crates/trading-exchange/src/polymarket/venue.rs:533-606` 消费与 `crates/trading-exchange/src/polymarket/provider.rs:143-169` 预检透传）。
- provider 路由与产品限制：
  - 注册表按精确名 `"polymarket"` 路由（`crates/trading-exchange/src/polymarket/provider.rs:17,121-124`；`crates/trading-exchange/src/registry.rs:65-70`）。
  - `build_api` 仅接受 `instrument_type=spot`，其余报错「polymarket 仅支持 outcome token 份额（instrument_type=spot）」（`crates/trading-exchange/src/polymarket/provider.rs:171-187`）；`default_instrument_type()` 返回 `"spot"`（`crates/trading-exchange/src/polymarket/provider.rs:131-134`）。
  - `prepare_placement`（规则引擎 claim 前同步预检）：按 `(polymarket, Spot, token)` 查规则表，缺规则或市价缺盘口返回 `PlaceDefer::DataNotReady`（`crates/trading-exchange/src/polymarket/provider.rs:143-169`；`crates/trading-exchange/src/polymarket/venue.rs:533-627`）。
- 适配器 `PolymarketUser::place_order`（`crates/trading-exchange/src/polymarket/venue.rs:639-782`）：
  1. 取 `token = req.instrument.trim()`（`:640`）。
  2. 本地规则/盘口不足时按需拉公开 `GET /book`：缺规则（`need_rule`）或缺本地 WS 盘口且为市价单（`need_market_book`）时只拉一次并复用（`:643-660`）；随后解析/缓存规则行（`:661-673`）与盘口最优价（`:674-687`）。
  3. `prepare_order` 完成 tick 对齐、数量向下取整到 0.01、市价对手价转换（`:688-694`，实现见 `:533-606`）。
  4. 对齐后若低于 `min_order_size` 拒绝（`:695-704`）。
  5. 构造并签 EIP-712 订单（`:706-728`）。
  6. 构造 `POST /order` 请求体并 L2 签名发送（`:730-757`）。
  7. 解析响应：`success=true` 且 `orderID` 存在 → 登记 oid↔cloid 映射、回 `OrderAck { accepted:true, status:New, placed_type/placed_price/placed_quantity }`；`success=false` → 抛「polymarket 拒绝下单：{errorMsg}」（`:758-781`）。
- 预检/定价规则：
  - `tick_size` 来自规则行 `price_tick`，缺失即拒（`crates/trading-exchange/src/polymarket/venue.rs:540-548`）；数量 `floor_size` 向下取整 2 位小数，不足一步报「数量不足最小步长 0.01」（`:550-556`；`crates/trading-exchange/src/polymarket/pricing.rs:62-68`）。
  - 限价：`align_price` 对齐 tick，买单向下/卖单向上，钳制在 `[tick, 1-tick]`（`crates/trading-exchange/src/polymarket/venue.rs:558-566`；`crates/trading-exchange/src/polymarket/pricing.rs:37-59`）。
  - 市价：`market_bound_price` 买取 `best_ask`/卖取 `best_bid`，缺侧返回 `Defer(DataNotReady)`（`crates/trading-exchange/src/polymarket/venue.rs:567-577`；`crates/trading-exchange/src/polymarket/pricing.rs:94-101`）。
  - `OrderType::StopMarket` / `TakeMarket`（以及其它）直接报「polymarket 不支持的订单类型」（`crates/trading-exchange/src/polymarket/venue.rs:578-582`；枚举见 `crates/trading-models/src/order.rs:11-17`）。
  - USD 金额两段舍入 `round_usd`（`crates/trading-exchange/src/polymarket/venue.rs:584`；`crates/trading-exchange/src/polymarket/pricing.rs:76-82`）。

### 1.2 EIP-712 签名（`auth::sign_order`）

文件：`crates/trading-exchange/src/polymarket/auth.rs`

- 订单 typed data：
  - 类型串 `ORDER_TYPE`：`Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)`（`:30`）。
  - `OrderFields` 结构含 `salt/maker/signer/token_id/maker_amount/taker_amount/side(0=BUY,1=SELL)/signature_type/timestamp_ms/domain_version/exchange_address`（`:117-136`）。
  - `sign_order`：Keccak-256 计算 structHash（`:149-162`），域分隔符使用域名 `"Polymarket CTF Exchange"`、version = `f.domain_version`、chainId=137、verifyingContract = `f.exchange_address`（`:164`；`:42,86-94`）；`metadata` 与 `builder` 固定全零 32 字节（`:146-147`）；返回 `0x`+r+s+v（v=27+recoveryId，`:189-201`）。
- `domain_version` / `exchange_address` 来源：规则行 `extra`，由 `rules::parse_book` 从 `GET /book` 解析（见 2.4），缺省回退 `"2"` 与 CTF 标准合约（`crates/trading-exchange/src/polymarket/venue.rs:595-604`；`crates/trading-exchange/src/polymarket/rules.rs:41-47,65-70`）。
- `makerAmount` / `takerAmount` 映射：
  - BUY：`makerAmount = USD 金额`、`takerAmount = 份额数量`；SELL 相反（`crates/trading-exchange/src/polymarket/venue.rs:706-712`）。
  - 金额统一编码为 6 位小数整数微单位字符串（`auth::amount_to_micro`，`crates/trading-exchange/src/polymarket/auth.rs:54-60`；wire 同源 `crates/trading-exchange/src/polymarket/venue.rs:739-740`）。
- `signature_type`：
  - 构造时取 `credentials.signature_type` 可选值，显式 0/1/2 原样采用；`>2` 拒绝；缺省时 `maker==signer` → 0，否则 → 1（`crates/trading-exchange/src/polymarket/venue.rs:267-321`，尤其 `:294-307`）。
  - 该值同时写入 EIP-712 `signatureType` 字段与 wire 请求体 `signatureType`（`crates/trading-exchange/src/polymarket/venue.rs:723,742`；`crates/trading-exchange/src/polymarket/auth.rs:158`）。
  - 模块头偏差声明：「EOA 之外（Proxy/Safe/Deposit 的 ERC-7739 包裹）本期不做」（`crates/trading-exchange/src/polymarket/auth.rs:18`）。
- L1/L2 鉴权链：
  - L1 `ClobAuth` EIP-712（domain `ClobAuthDomain`/`1`/137，固定 message）（`crates/trading-exchange/src/polymarket/auth.rs:37-40,170-187`）。
  - `creds()` 先 `GET /auth/derive-api-key`，失败回退 `POST /auth/api-key`，L2 三元组（apiKey/secret/passphrase）仅进程内缓存、Debug 打码（`crates/trading-exchange/src/polymarket/venue.rs:354-393`，`:51-67`）。
  - L2 头签名：`urlsafeBase64WithPadding(HMAC-SHA256(base64Decode(secret), timestamp + METHOD + path [+ body]))`（`crates/trading-exchange/src/polymarket/auth.rs:204-224`）；请求头为 `POLY_ADDRESS`（signer 地址）/`POLY_SIGNATURE`/`POLY_TIMESTAMP`/`POLY_API_KEY`/`POLY_PASSPHRASE`（`crates/trading-exchange/src/polymarket/venue.rs:415-423`）。
  - 注意：L2 签名消息对 POST 必须覆盖逐字节一致的 body，`place_order` 先序列化定稿字符串再同时用于签名与发送（`crates/trading-exchange/src/polymarket/venue.rs:730-753`；`signed()` `:413-428`）。

### 1.3 `POST /order` 请求体与响应解析

- 请求体（`crates/trading-exchange/src/polymarket/venue.rs:730-757`）：
  - 内层 `order`：`salt`（时间戳毫秒×1024+序号，保持 JS 安全整数，`:456-459,713`）、`maker`（`self.maker`，即 `api_key` 或推导地址）、`signer`（私钥推导地址）、`side`（`"BUY"`/`"SELL"`）、`expiration:"0"`、`tokenId`、`makerAmount`（微单位字符串）、`takerAmount`、`signature`（EIP-712 65 字节 hex）、`signatureType`、`timestamp`（字符串毫秒）、`metadata`/`builder`（全零 32 字节 hex）。
  - 外层：`deferExec:false`、`order`、`orderType`（`"GTC"` 或 `"FAK"`，`:589-593`）、`owner`（= L2 `creds.api_key`）。
  - 路径：`POST {rest}/order`（`signed()`，`:756`；端点为官方常量或 `venue.toml` 覆盖，见 `crates/trading-exchange/src/polymarket/endpoint.rs:9-13`）。
- 响应解析（`crates/trading-exchange/src/polymarket/venue.rs:758-781`）：
  - `success=true` → 取 `orderID`（缺字段报「polymarket 响应缺字段 orderID」，归 Indeterminate）→ `ids.put(oid, client_order_id)` → `OrderAck{accepted:true,status:New,message:status字段,placed_type,placed_price,placed_quantity}`；`matched`/`delayed` 等细分由用户流回报驱动状态机（`:771-781`）。
  - `success=false` → 取 `errorMsg`（缺省 `"unknown"`）→ 抛「polymarket 拒绝下单：{err}」（`:760-768`）。
  - HTTP 非 2xx：429/5xx →「polymarket {动作}应答不确定（HTTP xxx）」；401 → 清 L2 缓存并「L2 鉴权失败」；POST `/order` 其余 4xx →「polymarket 拒绝下单：{err}（HTTP xxx）」；非下单动作 →「polymarket {动作}被拒」；网络错误 →「polymarket {动作}网络错误（应答不确定）」（`crates/trading-exchange/src/polymarket/venue.rs:401-454`；动作词见 `:483-495`）。
- 撤单/查单：
  - `DELETE /order` body `{order_id}`，解析 `canceled`/`not_canceled`（`crates/trading-exchange/src/polymarket/venue.rs:794-834`）。
  - `GET /data/order/{oid}` 三态 `Found/NotExists/Unavailable`（`:836-863`）；`GET /data/orders` 游标分页回填在途单（`:156-238`）。

### 1.4 成交回报与持仓落库路径

- 成交/订单回报（`user_stream` → `account_stream` → `event`）：
  - `PolymarketUser::subscribe_account_events` 拿 L2 凭据并连接 `/ws/user`，每次（重）连先做一轮 `GET /data/orders` 在途单回填（`crates/trading-exchange/src/polymarket/venue.rs:922-951,156-238`）。
  - 用户流帧解析：`event_type:"order"` → `mapping::map_order` → `AccountEvent::Order`，按 `IdMap` 补 `client_order_id`，终态帧清理映射；`event_type:"trade"` → 定向/全量 `AccountEvent::Account` 脏信号（真值走 REST `/v2/positions`）（`crates/trading-exchange/src/polymarket/user_stream.rs:54-94`）；重连时头部先补全量脏 + 回填事件（`:142-175`）。
  - 订单 JSON 映射到统一 `OrderState`：状态表 `LIVE/DELAYED/UNMATCHED→New`，`MATCHED/MINED/CONFIRMED→Filled`，`CANCELED/CANCELLED/EXPIRED→Canceled`，`REJECTED/FAILED→Rejected`；`MATCHED` 且 `size_matched < original_size` 细化为 `Partial`；成交均价用委托价近似（`crates/trading-exchange/src/polymarket/mapping.rs:23-31,47-92`）。
  - 通用账户消费循环：`AccountEvent::Order` 经 `translate::order_event` 交给 `OrderEventSink`（宿主 `AppState::on_order_event` → `event::apply_and_route`），更新内存订单状态机并回推策略；`AccountEvent::Account` 触发去抖后的 REST 持仓对账（`crates/trading-exchange/src/account_stream.rs:90-217`，尤其 `:148-155,187-210`；`crates/trading-exchange/src/translate.rs:94-125`；`crates/trading-service/src/event.rs:43-99`）。
  - 账户流启动：per-account 连接器 `PmVenueConnector::spawn_for` 校验凭证可解析后复用 `account_stream::run`（`crates/trading-exchange/src/polymarket/account_consumer.rs:54-103`）。
- 持仓落库：
  - `get_positions()` 拉 data-api `GET /v2/positions?user={maker}&limit=500[&cursor=]` 游标分页（`crates/trading-exchange/src/polymarket/venue.rs:462-478,865-877`），`mapping::map_position` 映射为 `PositionInfo`（`token_id/current_size/avg_price/entry_cost_usdc/current_price/current_value/unrealized_pnl`，零量过滤，`leverage=1`）（`crates/trading-exchange/src/polymarket/mapping.rs:98-143`）。
  - 宿主 `PositionEngine::on_position_snapshot` → `reconcile` → 映射 `Position` → `diff_positions` 落 `PositionRepo`（`crates/trading-service/src/positions/engine.rs:181-249,274-380`）；`PositionProfile::polymarket()` 宣告 Spot 对账与行情重估（`crates/trading-exchange/src/position_profile.rs:98-114`；`crates/trading-exchange/src/polymarket/provider.rs:126-129`；`crates/trading-service/src/state.rs:204-210`）。
  - 重估：公共行情 `market.rs` 写 `QuoteTable` 后回调 `QuoteObserver`（`PositionEngine::on_quote` → `revalue_by_price`）（`crates/trading-exchange/src/polymarket/market.rs:153-177`；`crates/trading-service/src/positions/engine.rs:250-262`）。
  - **链路缺陷（P0-1）：`PolymarketUser` 每实例独立 `IdMap`/`L2Creds`，跨链路不共享。**
    - `PolymarketProvider::user` 每次调用都 `PolymarketUser::new(...).map(Arc::new)`，无任何按账户缓存（`crates/trading-exchange/src/polymarket/provider.rs:69-107`）；`ExchangeRegistry::connect` 直接转发 `provider.build_api`，同样无缓存（`crates/trading-exchange/src/registry.rs:167-175`）。
    - 因此下单/撤单/查单（`service.rs:334-336`、`rules/placer.rs:56-60`）各拿到一次性实例，账户流连接器 `PmVenueConnector` 拿到的又是另一个实例（`crates/trading-exchange/src/polymarket/account_consumer.rs:73-76`）：
      1. `place_order` 成功后 `self.ids.put(oid, cloid)`（`venue.rs:770`）随临时 `PolymarketUser` 销毁，`user_stream` 的 `ids.cloid_of(oid)` 恒为 `None`（`user_stream.rs:64-74`），`client_order_id` 补全实际失效；
      2. 瞬时成交竞态：FAK 市价/跨价限价若 WS 终态帧先于 HTTP 响应后的 `apply_ack` 到达，`event.rs` 的 `resolve_cid_by_exchange_id`（`crates/trading-service/src/event.rs:55-66`；`crates/trading-store/src/orders.rs:342-372`）查不到尚未写入的 `exchange_order_id`，事件被丢弃，只能等 60s 周期的 `reconcile_terminal_orders` 兜底（`crates/trading-service/src/rules/engine.rs:569-645`；`crates/trading-service/src/config.rs:55` 默认 `position_reconcile_interval=60s`）；
      3. 每次 REST 调用都重新走 L1 `GET /auth/derive-api-key`（新实例 `l2: Mutex<None>`，`venue.rs:354-393`），多一次 RTT 与限频压力；
      4. 若 `POST /order` 前/中失败落 `UNKNOWN` 且无 `exchange_order_id`，`query_order` 无 `oid` 且空 `IdMap` → `OrderLookup::Unavailable`（`venue.rs:836-845`），`reconcile_terminal_orders` 永远跳过（`engine.rs:597-598`），只能靠持仓对账/人工排查 `GET /data/orders`。
  - 已知口径偏差（非阻断）：`snapshot_one` 对非 Deribit/CTP 的现货分支统一写 `settle_currency="USDT"`，而 Polymarket 规则/余额接口口径为 USDC（`crates/trading-service/src/positions/engine.rs:334-336`；`crates/trading-exchange/src/polymarket/rules.rs:54-56`；`crates/trading-exchange/src/polymarket/mapping.rs:176-183`）。

### 1.5 完整调用链与断点检查

**(a) HTTP API：`POST /api/v1/orders`**

```
api/mod.rs:60-70 路由
→ handlers/orders.rs:105-158 place_order（parse_json → parse_side/parse_itype/parse_order_type）
→ service.rs:144-... submit_order_core（resolve_trading_account → 归一符号 → 取量/对齐 → 内存建 PLACING 单 → spawn）
   → service.rs:332-350 connect(exchange, Some(connect_hint(Spot)="spot"), account)
   → registry.rs:167+ connect → PolymarketProvider::build_api（provider.rs:171-187）→ PolymarketProvider::user（provider.rs:69-107）
   → PolymarketUser::place_order（venue.rs:639-782）
```

- 主链路通畅，无入口级断点；但存在 **P0-1 每 `connect()` 新建 `PolymarketUser`** 的跨实例缺陷（见 §1.4），影响回报补全与瞬时成交竞态。注意点：
  - `POST /api/v1/orders` 的 `instrument_type` 缺省按 `"spot"` 解析（`crates/trading-service/src/api/handlers/orders.rs:77-91`），正好匹配 Polymarket；显式传 `futures` 会在 connect 阶段失败。
  - 下单是异步的：handler 同步返回内存 `PLACING` 订单 DTO，交易所受理/拒绝在后台任务里落为 `NEW`/`REJECTED`/`UNKNOWN`，需经 `GET /api/v1/orders` 轮询（`crates/trading-service/src/service.rs:332-460`；`crates/trading-service/src/api/handlers/orders.rs:146-157`）。
  - `REST` 请求体没有 `client_order_id` / `signal_id`，cid 服务端生成并忽略请求夹带值（`crates/trading-service/src/api/handlers/orders.rs:123-124`）。
  - `order_cash` 市价换算缺本地参考价时，会调用适配器 `get_reference_price`（Polymarket 走公开 `GET /midpoint`）（`crates/trading-service/src/service.rs:181-250`；`crates/trading-exchange/src/polymarket/venue.rs:897-918`）。

**(b) 策略规则引擎：`create_rule` → 扫描 → `rules/placer.rs`**

```
WS service.rs:836-... create_rule / REST rule_writes.rs:173-210 upsert_rule
→ 规则表（规则行含 exchange/instrument/instrument_type; 缺省 spot：service.rs:597-603; rule_writes.rs:101）
→ rules/engine.rs: collect_fires（prepare_self :270-291; prepare_placement :439-455; claim_self :459; 建单 :463-489）
→ rules/placer.rs:53-148 ExchangeRulePlacer::place（connect :56-69 → 期货杠杆段跳过：仅 Futures 且 supports；place_order :102；错误分桶 :127-145）
→ PolymarketUser::place_order
```

- 无代码级断点，但**存在 1 个确定性语义 Bug + 若干预热/运行期限制**：
  - **P0-2 市价规则单误发 GTC**：`PolymarketProvider::prepare_placement` 在 `prepared.placed_type.is_some()`（市价单被转保护价限价）时把 `out.order_type = OrderType::Limit`（`crates/trading-exchange/src/polymarket/provider.rs:161-168`）；规则引擎把改写后的 `request` 同步到订单并交给 `ExchangeRulePlacer::place`（`crates/trading-service/src/rules/engine.rs:445,454-455,492-500`；`crates/trading-service/src/rules/placer.rs:102`）；`PolymarketUser::place_order` 收到 `OrderType::Limit` 后 `prepare_order` 给出 `wire_type="GTC"`（`crates/trading-exchange/src/polymarket/venue.rs:557-566,589-593`），于是市价开/平仓规则实际挂出不会自动撤的 GTC 限价单。**修复前规则引擎只可考虑限价单。**
  - `PolymarketProvider::prepare_placement` 同步预检要求规则表已有 `(polymarket, Spot, token)` 行，且市价单要求本地 `QuoteTable` 有盘口，否则返回 `DataNotReady`，规则保持 active、不 claim、下轮重试（`crates/trading-exchange/src/polymarket/provider.rs:143-169`；`crates/trading-service/src/rules/engine.rs:439-455`）。
  - **热加载限制**：交易所级公共服务（规则预热 + 市场行情 WS）只在进程启动时按启动时刻账户表去重后的 `active_exchanges` 启动（`crates/trading-service/src/lib.rs:409-418`，代码注释明示运行期热加载新增交易所需重启）；若启动时无 Polymarket 账户、之后经 account reload 新增，`prepare_placement` 无规则/无盘口且无预热 worker，规则会永久卡在 `DataNotReady`（除非该 token 已经过直接下单懒加载写入共享规则表）。
  - **确定性预检错误被吞成 `DataNotReady`**：`PlaceDeferOrErr::into_defer` 把确定性错误（如价格越界、数量不足 0.01）也映射为 `DataNotReady` 并只打 debug 日志（`crates/trading-exchange/src/polymarket/venue.rs:618-626`），规则引擎按 200ms 扫描周期持续空转重试（`crates/trading-service/src/config.rs:57-59`；`crates/trading-service/src/rules/engine.rs:295-302`），不会给出拒绝反馈/不会退休规则。
  - 规则行通过 `services::spawn_rule_warm` 每 5s 按行情兴趣集懒加载 `GET /book`（`crates/trading-exchange/src/polymarket/services.rs:23,44-69`）；兴趣集来自活跃仓位 ∪ 未退休规则条件/动作标的（`crates/trading-service/src/interest.rs:34-80`，含 polymarket/spot 映射 `:41`）。
  - 盘口来自公共行情 WS `/ws/market`，按兴趣集订阅/动态增删、500ms reconcile（`crates/trading-exchange/src/polymarket/market.rs:31-33,180-292`）。
  - 因此新建规则后的首次触发在预热完成前可能持续 `DataNotReady`（秒级），随后可正常下单；不是永久断点。
  - 额外注意：规则引擎 `prepare_placement` 未检查 `min_order_size`（该检查只在 `PolymarketUser::place_order` 内 `:695-704`），不足最小单量会在 placer 处被业务拒绝并退休规则。
  - 规则 `order_cash` 换算的参考价仅取本地 `QuoteTable`（无 REST 兜底），行情未到则本轮跳过不 claim（`crates/trading-service/src/rules/engine.rs:262-287`）。

**(c) 南向 WS 策略客户端：`strategy-client` / `SouthCommand`**

```
strategy-client.rs:182-272 组装 SouthCommand
→ service.rs:608 dispatch → service.rs:736-806 place_order（要求 exchange/instrument/side/signal_id 必填；signal_id 在途判重）
→ service.rs:144 submit_order_core → 同上
```

- 无断点。WS 下单必带 `signal_id`，重复在途 `signal_id` 静默忽略；允许沿用合法自带 `client_order_id`（`crates/trading-service/src/service.rs:750-773`）；回调经 `Callback::ToStrategy` 推 ack/error/order_snapshot（`:387-460,794-805`）。
- 协议缺 `time_in_force` 字段，WS 路径固定 `TimeInForce::Gtc`（`crates/trading-service/src/service.rs:779-780`；`crates/trading-core/src/protocol.rs:34-110`）。

---

## 2. 前置条件与限制

### 2.1 凭证形态与签名类型

- credentials 采用 `ApiSecretCreds`：`api_key` = maker 钱包地址（可空，回退私钥推导地址）、`api_secret` = EVM 私钥（32 字节 hex，64 字符）、`is_testnet`、可选 `signature_type`；`api_passphrase` 对 Polymarket 不消费（`crates/trading-exchange/src/port.rs:130-155`；`crates/trading-exchange/src/polymarket/provider.rs:79-96`；`crates/trading-exchange/src/polymarket/venue.rs:244-307`）。
- `signature_type` 支持 0=EOA / 1=POLY_PROXY / 2=GNOSIS_SAFE，`>2` 在 `credential_from_json` 与 `PolymarketUser::new` 两处拒绝（`crates/trading-exchange/src/port.rs:210-229`；`crates/trading-exchange/src/polymarket/provider.rs:84-106`；`crates/trading-exchange/src/polymarket/venue.rs:294-307`）。
- 缺省推导：`api_key` 为空或与私钥推导地址相同 → 0（EOA）；否则 → 1（proxy）（`crates/trading-exchange/src/polymarket/venue.rs:288-307`）。**Gnosis Safe 账户必须显式配置 `"signature_type": 2`**，否则会被缺省推导成 1。已有测试锁定 type=2 时签名/请求体 `signatureType=2` 且签名可用同字段复算（`:2262-2330`）。
- **限制**：`auth.rs` 模块头明确「EOA 之外（Proxy/Safe/Deposit 的 ERC-7739 包裹）本期不做」（`crates/trading-exchange/src/polymarket/auth.rs:18`）。因此 `signature_type=1/2` 目前只是把枚举值写入 EIP-712 struct 与请求体，并未实现官方对 Proxy/Safe 的调用包裹/签名差异；真实账户下是否被交易所接受**未验证**（见 §3.3 待拍板）。
- L1 派生 L2：`GET /auth/derive-api-key`（失败回退 `POST /auth/api-key`），`POLY_ADDRESS` 为私钥推导的 signer 地址；L2 三元组仅为进程内缓存、不落盘（`crates/trading-exchange/src/polymarket/venue.rs:354-393`）。L2 请求头五件套 + HMAC 签名（`:401-454`）。
- 测试网：官方 CLOB 无测试网，`is_testnet=true` 在 `PolymarketProvider::user` 构造时直接 `bail`（`crates/trading-exchange/src/polymarket/provider.rs:79-96`；`crates/trading-exchange/src/polymarket/endpoint.rs:1-6`）。本地联调只能走端点覆盖 mock（`PolymarketConfig` 三字段覆盖，`crates/trading-exchange/src/polymarket/provider.rs:19-44`；`crates/trading-service/src/venue_config.rs:305-314,539-542`）。

### 2.2 allowance / 授权检查

- `get_balance()` 调用 L2 `GET /balance-allowance?asset_type=COLLATERAL&signature_type=<0|1|2>`，响应仅映射 `balance`（基础单位 /1e6 → USDC），`equity = available = balance`；显式注释「`available` 不含各 spender 的 `allowances`，账户级抵押余额；allowance 校验留给下单前置/交易端」（`crates/trading-exchange/src/polymarket/venue.rs:882-891`；`crates/trading-exchange/src/polymarket/mapping.rs:154-184`；W35/M4 组长裁定方案 a）。
- **现状：下单链路没有任何 allowance 预检**（`PolymarketUser::place_order` 与 `prepare_order` 都未读取 `allowances`）。不足时完全依赖交易所拒单；现有单测 fixture 的拒单文案即 `not enough balance / allowance`（`crates/trading-exchange/src/polymarket/venue.rs:1843-1863`）。
- 真实链上需要（编码未校验、由交易所/链上兜底）：
  - BUY：USDC 对订单所属市场的 exchange 合约（标准/neg_risk/V2 三个地址之一）的 allowance ≥ `makerAmount`；
  - SELL：持有对应 outcome token 且（视合约）对 exchange 的 ERC-1155/outcome token 授权；
  - 三个 exchange 合约地址常量见 `crates/trading-exchange/src/polymarket/rules.rs:25-28`。
- 风险：余额够但 allowance 不足时，订单会被拒绝（`Rejected` → 终态），规则单随之退休；无「先预检再发单」保护。

### 2.3 WS 盘口依赖 vs W36 `GET /book` 降级

- 本地盘口来源：公共行情 WS `/ws/market`（`crates/trading-exchange/src/polymarket/market.rs:1-13,180-292`），写 `QuoteTable`（`book`=bid/ask 最优、`mid`）与 `tick_size_change` 更新规则（`:140-177`）。
- W36 降级（已合入本基线，commit `d69f683`）：`PolymarketUser::place_order` 在规则缺失或 `order_type=Market` 且本地盘口缺失时，按需调用公开无认证 `GET /book?token_id=...`（`crates/trading-exchange/src/polymarket/venue.rs:643-687`；`crates/trading-exchange/src/polymarket/services.rs:94-107`；`crates/trading-exchange/src/polymarket/market.rs:58-69` 共享盘口极值解析）：
  - 规则与盘口同缺时复用同一次响应（单测 `venue.rs:1681-1704`）；
  - 本地 WS 盘口存在时不请求 REST `/book`（`:1477-1511`）；
  - `/book` 获取失败/空盘口 → 明确「polymarket 预检：…」错误，归 `Rejected`、不产生 `POST /order`（`:1514-1531,1628-1678`）；
  - 但「规则获取失败」（`规格获取失败`，文案不含「预检」）按保守语义归 `Indeterminate`（`:650-653,1887-1910`）。
- 限价单不依赖盘口即可下单（仅需 tick/min 规则；规则缺失时同样会拉一次 `/book`）。
- 规则引擎的 claim 前预检仍依赖本地 `QuoteTable` 盘口（市价单）与已预热规则行，不会走 `PolymarketUser::place_order` 的 REST 降级（`crates/trading-exchange/src/polymarket/provider.rs:143-169`）；`resolve_open_rule` 的 `order_cash` 参考价也只读本地行情（`crates/trading-service/src/rules/engine.rs:236-287`）。且热加载新增 Polymarket 账户不会启动公共服务（`crates/trading-service/src/lib.rs:409-418`）。

### 2.4 `neg_risk` 与非负风险市场

- `GET /book` 解析（`crates/trading-exchange/src/polymarket/rules.rs:35-72`）：
  - `tick_size` 必填（缺失报错），`min_order_size` 缺省 1，`neg_risk` 缺省 false，`version=="v2"` 判定 V2；
  - 域选择优先级：`version=="v2"` → `domain_version="3"` + `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`；否则 `neg_risk=true` → `"2"` + `0xe2222d279d744050d28e00520010520000310F59`；否则 `"2"` + `0xE111180000d2663C0091e4f400237545B87B996B`（`rules.rs:25-28,40-47`）；
  - 结果存 `OrderRule.extra` 的 `neg_risk` / `domain_version` / `exchange_address`（`:65-70`），下单签名直接取用（`crates/trading-exchange/src/polymarket/venue.rs:595-604`）。
- 结论：三类市场（标准 CTF、CTF 负风险、Protocol V2）的签名域选择**均已实现**，有单测锁定（`crates/trading-exchange/src/polymarket/rules.rs:125-142`）。
- 风险/边界：
  - 依赖 `/book` 响应携带 `neg_risk` 与 `version:"v2"` 字段；若某市场 `/book` 缺字段，会回退 CTF 标准域（`venue.rs:595-604` 默认值），签名域错误将导致交易所拒单或验签失败；
  - 规则行只在首次拉取时写入（预热只补缺失 token，`services.rs:72-91`），市场域信息变化不刷新（`tick_size_change` 仅更新 tick，`market.rs:140-150`）；
  - 规则引擎预检用的 `row.extra` 同上；若规则未预热即 `DataNotReady`，不会误签。

### 2.5 `tick_size` / `min_order_size` 拉取与对齐校验

- 拉取：`GET /book` 的 `tick_size` / `min_order_size` → `OrderRule`（`price_tick`、`price_min=tick`、`price_max=1-tick`、`qty_min`、`qty_step=0.01`）由 `rules::parse_book` 完成（`crates/trading-exchange/src/polymarket/rules.rs:35-72`）；来源包括规则预热（`services.rs:44-69`）与下单前置懒加载（`venue.rs:661-673`）。
- 对齐：
  - tick 必须在官方精度表内（`0.1/0.01/0.005/0.0025/0.001/0.0001`），未知 tick 报错（`crates/trading-exchange/src/polymarket/pricing.rs:18-29`）；
  - 价格 `align_price` 保守对齐（买向下、卖向上）并钳制到 `[tick, 1-tick]`（`:37-59`）；
  - 数量 `floor_size` 固定 2 位小数向下取整（`:62-68`），随后校验不低于 `qty_min`（`venue.rs:695-704`）；
  - 服务层 `submit_order_core`/规则引擎在规则行存在时还会先做 `align_quantity`（按 `qty_step`/`qty_min`/`qty_max` 对齐，`crates/trading-core/src/order_rule.rs:86-103`；`crates/trading-service/src/service.rs:253-261`），规则行缺失时透传、由适配器兜底。
- 注意：`tick_size_change` WS 事件只更新已有规则行的 tick/上下限（`crates/trading-exchange/src/polymarket/market.rs:140-150`）；规则表为空时跳过，等待懒加载补齐。非兴趣集 token（未持仓、无规则）只在直接下单时懒加载一次规则，不订阅 WS，收不到 `tick_size_change`，且规则表无 TTL/过期重拉机制（预热只补缺失 token，`crates/trading-exchange/src/polymarket/services.rs:72-91`），市场切换 tick 档位后缓存可能陈旧导致拒单。另未做最小名义额（notional）本地预检，交由交易所拒单兜底（`rules::parse_book` 不写 `notional_min`，`crates/trading-exchange/src/polymarket/rules.rs:49-70`）。

### 2.6 市价单（FOK/保护价）vs 限价单（GTC）

- 限价单：`wire_type="GTC"`，`expiration="0"`（不过期），价格对齐 tick（`crates/trading-exchange/src/polymarket/venue.rs:557-566,589-593,737`）。
- 市价单：适配器内按盘口对手价转为带保护价的限价 + `FAK`：
  - 买：`price=best_ask`；卖：`price=best_bid`（`pricing::market_bound_price`，`crates/trading-exchange/src/polymarket/pricing.rs:94-101`）；
  - `wire_type="FAK"`，`OrderAck.placed_type = Some(OrderType::Limit)`，回报显示真实限价与数量（`venue.rs:567-577,589-594,771-781`；provider prepare 同步回写 `provider.rs:161-168`）；
  - **不是 FOK**：只按对手一档价格挂限价 FAK，可能部分成交、剩余由交易所撤销（映射层把 `MATCHED` 且未满量细化 `Partial`，`mapping.rs:71-81`）；没有滑点参数/深度游走；缺少对手价时预检失败或 `DataNotReady`。
- 不支持：`StopMarket`/`TakeMarket`（`venue.rs:578-582`）；`PlaceOrderRequest.time_in_force` 被 Polymarket 忽略（`prepare_order` 只按 `order_type` 决定 GTC/FAK）；`reduce_only` 不消费（现货式只多不空，平仓=Sell 持有份额，`mod.rs:28-30`）。
- `reduce_only` / 双向持仓：`order_position_side` 按账户 `position_mode` 计算，但 Polymarket 适配器不消费该字段（`service.rs:314-323`；`venue.rs:639-782`）。

### 2.7 错误分桶（W36 后语义及与 W33/D4 的关系）

- 枚举：`PlaceErrorKind { Rejected, Indeterminate }`（`crates/trading-exchange/src/api.rs:312-321`）；消费点：
  - HTTP/WS 统一下单内核：`Rejected` → 订单 `apply_rejection` 终态（REJECTED）+ 回调 error；`Indeterminate` → `mark_unknown`（UNKNOWN 非终态，等回报/查单/对账收敛）（`crates/trading-service/src/service.rs:428-457`）。
  - 规则 placer：同上，`Rejected` → retire 规则（终态）；`Indeterminate` → `mark_unknown` 等收敛（`crates/trading-service/src/rules/placer.rs:127-145`）。
- Polymarket 分类实现：按错误文案前缀匹配（`crates/trading-exchange/src/polymarket/venue.rs:784-792`）：
  - `Rejected`：文案含「polymarket 拒绝下单」（POST `/order` 的 4xx 业务错误、`success=false`、`errorMsg`）或「polymarket 预检」（tick/min 预检、市价无盘口/盘口空、规则缺 tick 等，未触网）；
  - `Indeterminate`：其余，包括 429/5xx（「应答不确定」）、网络错误、401 鉴权失败（清 L2 缓存）、响应缺字段、`规格获取失败`（保守）、查单/撤单/查余额错误等。
  - 已有测试覆盖：429/503 与网络错为 Indeterminate 且不含「拒绝下单」（`:1706-1753,1887-1910`）；401 清缓存且 Indeterminate（`:1755-1780`）；POST 4xx 与 `success=false` 为 Rejected（`:1843-1885`）；预检错误为 Rejected 且未发 `/order`（`:1513-1531,1628-1678`）。
- 与 W33/D4 的关系：
  - 本基线（`cec9635`）没有 W33 的「结构化错误分类」实现；`classify_place_error` 仍是文案前缀匹配，没有错误码/枚举结构化分类。历史计划明确记录 W33（结构化错误分类）未合入（`docs/plans/2026-12-16-polymarket-positions-balance-fix.md:20-22`），W35 M3 亦未做（`docs/plans/2026-12-16-w35-polymarket-review-minors.md:3,23`）。
  - W36（`d69f683`）按审计 B1/D4 已把 429/5xx/网络错从「拒绝下单」改为「应答不确定」，并让撤单/查单/查余额文案动作化（`venue.rs:397-454`；`docs/plans/2026-12-16-polymarket-order-readiness.md:3,128-129`）。
  - 残留脆弱点：分类依赖中文文案前缀，改文案会静默改变落库终态语义；HTTP 200 但响应体非 JSON 时 `v=Null`（`venue.rs:438`）会走 `success=false` 分支归 `Rejected`（`:760-768`），极端情况下可能把代理层异常响应误判为业务拒绝；建议 W33 落地时结构化。
  - **未触网失败落 `Indeterminate` 的后果**：`need_rule` 阶段 `GET /book` 失败输出「polymarket 规格获取失败」不含「预检」（`venue.rs:650-653`），`creds()` L1 派生失败也未发 `POST /order`，二者都归 `Indeterminate` → 订单 `UNKNOWN`；但此时没有 `exchange_order_id`，新实例 `query_order` 返回 `Unavailable`（`venue.rs:844-845`），自动 REST 兜底无法收敛（`engine.rs:597-598`）。语义上这些情况可归 `Rejected` 或允许重试，待修复。

---

## 3. 「直接用它开仓」的可行性结论

### 3.1 可行性矩阵

| 场景 | 限价 GTC | 市价（对手价 FAK） | 标准 CTF | neg_risk / V2 | 结论 |
| --- | --- | --- | --- | --- | --- |
| **mock/paper**（`venue.toml [polymarket]` 指向本地 mock；`api_secret` 用任意合法 EVM 私钥/仓库测试 fixture；`is_testnet=false`） | ✅ 可用（已有 mock 全流程单测） | ✅ 可用（需 mock `/book` 或 WS 盘口） | ✅ | ✅（mock 需按 `/book` 返回字段；签名域选择已被单测覆盖） | **现在就能跑通**；无内建 Polymarket paper 撮合引擎，必须自备/复用 mock HTTP+WS |
| **真实账户 · EOA（`signature_type=0` 或 `api_key` 留空）· HTTP/WS 直接下单** | ✅ 代码链路完整（建议首笔验证用限价 GTC） | ⚠️ 代码链路完整，但仅对手一档、FAK、可部分成交，且受 P0-1 `IdMap` 竞态影响最大 | ✅ 签名域已实现，待实盘验签 | ✅ 依赖 `/book` 字段完整，待实盘验证 | **具备直接开仓能力（条件可行）**；需真实 USDC 余额+allowance、区域/账户权限合规；建议先修 P0 或至少完成最小额限价实盘验证 |
| **真实账户 · EOA · 规则引擎** | ⚠️ 可用但需公共服务在启动时已拉起（不可热加载首启） | ❌ **不可用（P0-2：被改写为 GTC 限价挂单）** | ✅（限价） | ✅（限价） | 规则引擎市价开/平仓**修复前禁止启用**；限价规则需启动时已有 Polymarket 账户且完成预热 |
| **真实账户 · Proxy(1) / Safe(2)** | ⚠️ 仅透传 `signatureType`，ERC-7739 未做 | ⚠️ 同左 | ⚠️ | ⚠️ | **不建议直接用于真实资金**；需补签名/包裹逻辑并实盘核验，待主人拍板 |
| **`is_testnet=true`** | ❌ 构造账户主体即拒绝 | ❌ | — | — | 无官方测试网；改用 mock 端点覆盖 |
| **Stop/Take 市价单 / FOK / 到期单 / 滑点控制** | ❌ 不支持/忽略 | ❌ | — | — | 仅 Limit（GTC）与 Market（FAK 对手价） |

### 3.2 最小修改清单（只列缺口，不实现）

按优先级：

1. **P0-1 共享 per-account `PolymarketUser`（或共享 `Arc<IdMap>` + L2 凭据缓存）**
   - `PolymarketProvider::user` 每次 `connect()` 都新建实例（`provider.rs:69-107`；`registry.rs:167-175`），导致 `IdMap`/`L2Creds` 跨下单与账户流失联、瞬时成交丢帧风险、每次 REST 重复 L1 派生、`UNKNOWN` 无 oid 无法收敛（见 §1.4）。
   - 最小改动：在 `PolymarketProvider` 内按账户（及凭证/版本）缓存共享的 `IdMap` / `l2` 缓存（或缓存整个 `Arc<PolymarketUser>`，账户 reload 版本变化时失效重建）；`user_stream` 与 `place_order` 使用同一份。
2. **P0-2 修复规则引擎市价单被改写为 GTC 限价挂单**
   - `provider.rs:161-168` 将 `out.order_type` 设为 `Limit` 后，`venue.rs:589-593` 只能按 `Limit` 发 `GTC`。
   - 最小改动：保留 `PlaceOrderRequest.order_type == Market` 语义传给 `place_order`（或引入独立字段表达已定价的保护价/FAK，仅在订单回显层用 `Limit`），确保规则引擎市价单 wire 仍为 `"FAK"`；补规则→provider→adapter 联测锁定。
3. **P0-3 下单前置 allowance 校验（真实资金安全项）**
   - 现状：`/balance-allowance` 已返回 `allowances: {spender: amount}`，但 `map_balance_allowance` 丢弃（`mapping.rs:154-184`；W35/M4 裁定账户级余额不含 allowance）；本仓也没有链上 `approve`/`setApprovalForAll` 能力。
   - 最小改动：新增纯函数从 `/balance-allowance` 响应解析指定 spender 的 allowance；在 `PolymarketUser::place_order` 发单前按订单所属市场的 `exchange_address`（规则行 `extra`，`venue.rs:595-604`）校验 BUY 的 USDC allowance ≥ makerAmount（及 SELL 所需 outcome token 授权，如官方口径确认），不足直接返回含「polymarket 预检」错误（Rejected，不触网/不触所）。
   - 备选：只做告警不改拒单，或依赖交易所拒单（现状）。
4. **P1 `signature_type=1/2` 真实可用性收口（若主人要接 Proxy/Safe）**
   - 核对官方 py-clob-client / SDK 对 POLY_PROXY / GNOSIS_SAFE 的签名与订单字段要求（含 ERC-7739 包裹、funder/maker/signer 关系、L1/L2 地址口径）；当前 `auth.rs:18` 明确未做。若短期只用 EOA(0) 可不动。
5. **P1 未触网失败分桶与热加载/预热体验**
   - `need_rule` `/book` 失败与 `creds()` L1 派生失败发生在 `POST /order` 之前，却归 `Indeterminate` 且无 `oid` 可查（`venue.rs:650-653,354-393,844-845`）；建议归 `Rejected` 或明确可重试语义。
   - `PlaceDeferOrErr::into_defer` 把确定性预检错误吞成 `DataNotReady` 每 200ms 空转（`venue.rs:618-626`）；建议规则引擎区分确定错误（拒单/告警）与行情未就绪。
   - 热加载新增 Polymarket 账户不会启动规则预热/行情公共服务（`lib.rs:409-418`）；若需热增，需补公共服务按需启动或重启提示。
   - `prepare_placement` 依赖规则表与本地盘口，新品首轮存在秒级 `DataNotReady` 窗口（`services.rs:23` 5s 预热 + WS reconcile 500ms）；若要求「规则命中即刻下单」，需权衡同步预检契约是否允许按需 `/book`。
6. **P1 订单类型/TIF 与滑点保护**
   - `StopMarket`/`TakeMarket` 在 `prepare_order` 被拒（`venue.rs:578-582`）；`time_in_force` 被忽略（`venue.rs:589-593`）；市价单无滑点参数/深度游走，仅一档对手价 FAK（`pricing.rs:94-101`）。若策略需要 IOC/FOK/到期/止损止盈市价单或可配置滑点，需要适配器内转换或映射（注意：Polymarket 官方无原生市价单，只有 GTC/FAK/FOK 等 wire 语义，需核对文档）。
   - `order_cash` 市价单在本地盘口缺失时用 `GET /midpoint` 算份数（`service.rs:181-250`；`venue.rs:897-918`），随后适配器按对手价 `ask` 报价，买单可能轻微超现金预算（`mid < ask`）。
7. **P1/P2 数据一致性与小项**
   - `tick_size` 缓存陈旧：非兴趣集 token 不订阅 WS `tick_size_change`，规则表无 TTL/重拉（`market.rs:140-150`、`services.rs:72-91`）。
   - `account-tool add-account` 模板补 Polymarket 提示：当前交互模板只有 CTP 与通用 REST 两段，未展示 `signature_type` 与 Polymarket `api_key=maker 地址 / api_secret=私钥` 口径（`crates/trading-service/src/bin/account-tool.rs:498-504`）；`credential_from_json` 本身已支持校验 `signature_type<=2`（`port.rs:210-229`）。
   - 仓位结算币种口径：`positions/engine.rs:334-336` 对非 Deribit/CTP 统一 `settle_currency="USDT"`，Polymarket 实际为 USDC（`rules.rs:54-56`、`mapping.rs:176-183`）。若下游按结算币种聚合/展示，建议按档案或交易所归为 USDC。
   - `get_positions` 游标翻页的 H1（`next==cursor` 自环/出口去重，W34 文档记录为独立 W31 未修，`docs/plans/2026-12-16-polymarket-positions-balance-fix.md:21`）；当前实现仅有 `POSITIONS_MAX_PAGES=20` 页上限保护（`venue.rs:44-45,865-877`）。
   - REST API 未见鉴权中间件（`api/mod.rs:48-90` 直接挂路由，无 auth 层），默认监听 `127.0.0.1:9100`（`config.rs:13-14`）；实盘启用建议保持回环或前置网关鉴权。

### 3.3 风险点与待主人拍板项

**风险点**

- **真实资金/不可撤销**：一旦 `POST /order` 发出并成交，链上结算不可撤回；市价 FAK 可能部分成交并以对手价上限成交，存在滑点与深度不足风险；适配器没有最大滑点/单笔金额上限保护（除服务端账户/规则层之外无适配器级限额）。
- **规则引擎市价单语义事故（P0-2）**：规则引擎下市价开/平仓会被改写为 GTC 限价挂单，止损/市价语义失效且挂单不会自动撤，可能造成意外持仓或资金占用。
- **IdMap/L2 跨实例失联（P0-1）**：瞬时成交（FAK/跨价限价）WS 终态帧早于 `apply_ack` 到达时可能丢帧，依赖 60s REST 终态兜底；`UNKNOWN` 且无 `exchange_order_id` 的订单无法自动查单收敛；额外 L1 派生耗时与限频压力。
- **allowance/余额不足**：无前置检查，只能等待交易所拒绝（`not enough balance / allowance`），会造成一次无效尝试并可能退休规则单；标准 CTF / neg_risk / V2 三个合约需分别授权。
- **签名域错配**：neg_risk/V2 依赖 `/book` 字段与首次解析缓存；域选错会导致拒单/验签失败；`signature_type=1/2` 的 EIP-712/包裹语义未验证；11 字段 `Order` 结构与三合约地址尚未经真实 CLOB 实盘验签。
- **实盘凭证与密钥**：`api_secret` 即 EVM 私钥，经由 account.csv 加密列保存（`enc.v1.*`，见 `docs/内存和持久化管理.md:34`）；操作时不得打印/提交任何真实凭证；本调研未读取任何真实配置。
- **错误语义**：文案前缀匹配 + HTTP 200 非 JSON 归 `Rejected` 的边角（见 §2.7）；未触网失败归 `Indeterminate` 可能产生无 `oid` 的 `UNKNOWN` 僵尸单，W33 结构化前仍脆弱。
- **REST 无鉴权**：如果暴露到非回环网络，任何人都能下单/撤单/建规则。

**待主人拍板（需真实账户/真金白银验证，本单未尝试）**

1. 是否允许真实账户**小额实盘 smoke test**：建议先用 EOA（`signature_type=0`）、极小金额、远端限价 GTC（不扫盘口，挂后即撤），验证 `/auth/derive-api-key`、`POST /order` 受理、`DELETE /order`、`/ws/user` 回报、`/v2/positions` 对账全链路；通过后再试市价 FAK 及 neg_risk / V2 市场分别验签。
2. 先修 P0-1/P0-2 再试单，还是先以 HTTP 限价单完成最小额验签后再修；`P0-1` 共享 `IdMap`/L2、`P0-2` 规则市价 GTC Bug 建议纳入下一实现单。
3. 实盘是否只支持 EOA(0)，还是必须支持 Proxy(1)/Safe(2)（后者先补 ERC-7739/官方 SDK 核对）。
4. 是否要求下单前 allowance 强校验（fail-closed）以及不足时的处置（拒单/告警）；**不建议**由本服务自动发起链上 approve。
5. REST API 的暴露范围/是否需要加鉴权（当前代码无鉴权）。
6. 是否需要 Stop/Take/FOK/IOC 等订单类型与滑点上限（超出当前最小可用范围，需单独立项）。

---

## 4. 建议入口形态

### 4.1 HTTP API vs 南向策略客户端（WS）

| 维度 | HTTP API（`POST/GET/DELETE /api/v1/orders`） | 南向 WS（`strategy-client` / `SouthCommand`） |
| --- | --- | --- |
| 入口代码 | `crates/trading-service/src/api/handlers/orders.rs:105-158`；路由 `api/mod.rs:60-70` | `crates/trading-service/src/service.rs:736-806`；协议 `crates/trading-core/src/protocol.rs:34-110`；CLI `crates/trading-service/src/bin/strategy-client.rs:15-272` |
| 鉴权 | 未见 HTTP 鉴权中间件（靠回环/网络隔离） | WS 握手 HMAC（`south.key`，`strategy-client.rs:122-141`）或显式 `--insecure` 联调 |
| 同步/异步 | 同步返回内存 `PLACING` 订单 DTO；结果需轮询 `GET /api/v1/orders` | 命令提交后经 WS 回调 `ack`/`error`/`order_event`（`Callback::ToStrategy`） |
| 幂等键 | `client_order_id` 服务端生成、忽略请求值；无 `signal_id` | `signal_id` 必填且同策略在途去重；可沿用自带合法 `client_order_id`（`service.rs:750-773`） |
| 适用场景 | 人工操作、运维脚本、一次性/低频验证、调试与联调 | 自动化策略、持续运行客户端、需要回报推送与下单幂等 |
| 主要劣势 | 无推送、无幂等键、无鉴权（若暴露） | 需维护 WS 连接与握手密钥；协议多字段；默认 GTC 无 tif |

- **建议**：
  - 自动化策略开仓：**首选南向 WS（`strategy-client` / 自建常驻 WS 客户端）**——`signal_id` 幂等 + `client_order_id` + 事件回调完整，适合与现有策略链路一致地运行；调用时显式 `exchange="polymarket"`、`account=<account.csv 名>`、`instrument=<token id>`、`instrument_type="spot"`、`side`、`order_type`、`price/quantity`（或 `order_cash`）；`strategy-client` 是一次性 CLI，生产需自建常驻客户端。
  - 人工/运维/快速验证/mock 联调：**用 HTTP API `POST /api/v1/orders`** 更直接（缺省 `instrument_type=spot`，会落到正确适配器），轮询 `GET /api/v1/orders` 或用 `GET /api/v1/positions`/`GET /api/v1/exchange/positions` 校验；注意无 `signal_id` 去重、超时重试可能重复下单（`client_order_id` 由服务端生成，`handlers/orders.rs:123-124`），且无鉴权，仅限本机回环使用。
  - 条件触发（价格/ROI）与风控平仓：走规则引擎（WS `create_rule` 或 REST `POST /api/v1/rules`，**必须显式 `exchange="polymarket"`**，REST 缺省回退 `binance`，`rule_writes.rs:102-105,182`）；当前仅建议限价规则，市价规则需先修 P0-2；注意首轮预热窗口、启动时需已有 Polymarket 账户（`lib.rs:409-418`）与规则终态自动退休语义。
  - 实盘验证期**先修 P0-1/P0-2**，或至少先用 HTTP 限价单做最小额验签试单（见 §3.3）。三条入口最终共用 `submit_order_core`（规则引擎经 placer 直接调 adapter），入口本身不存在未接通问题。

### 4.2 配置项评估

- **凭证**：account.csv 的 `credentials` JSON 增加一条 `exchange=polymarket` 的账户即可：
  - EOA：`{"api_key":"","api_secret":"<64位hex私钥>","is_testnet":false}`（`api_key` 留空回退为推导地址，`signature_type` 缺省推导 0；也可显式 `"signature_type":0`）。
  - Proxy/Safe（若将来确认可用）：`api_key=<代理/Safe 地址>`，`signature_type` 显式 1/2。
  - 现有 `ApiSecretCreds` 已支持 `signature_type` 可选字段（`port.rs:132-155`），**无需新增凭证变体**。
- **`venue.toml`**：`[polymarket]` 现有 `rest_base_url`/`data_base_url`/`ws_base_url` 三个端点覆盖位已足够 mock/联调（`venue_config.rs:305-314,539-542`；`polymarket/provider.rs:19-44`）。**EOA 真实开仓无需新增配置项**。
- **建议补充（非阻塞）**：
  - `account-tool add-account` 增加 Polymarket 模板（展示 `signature_type` 与 `api_key`/`api_secret` 语义，`account-tool.rs:498-504`）。
  - 若采纳 allowance 预检，可考虑可配置开关/阈值（当前无配置），但默认应安全（或至少在文档中明确）。
  - `docs/接口文档.md` 可补一句 Polymarket 的 `instrument_type` 仅支持 `spot`、订单类型支持 Limit/Market、市价=FAK 对手价上限（现有文档已覆盖 `signature_type` 与 `GET /book` 降级，见 `README.md:182`、`docs/内存和持久化管理.md:34`）。

---

## 5. 证据索引（关键源码位置）

| 主题 | 文件:行 |
| --- | --- |
| 模块口径（spot、无市价、无 reduce_only） | `crates/trading-exchange/src/polymarket/mod.rs:1-32` |
| provider 凭证解构 / is_testnet 拒绝 / 仅 spot / prepare_placement | `crates/trading-exchange/src/polymarket/provider.rs:69-107,121-229` |
| PolymarketUser 构造与 signature_type 规则 | `crates/trading-exchange/src/polymarket/venue.rs:244-321` |
| L2 凭据派生与缓存 | `crates/trading-exchange/src/polymarket/venue.rs:354-393` |
| L2 签名请求与错误分桶 | `crates/trading-exchange/src/polymarket/venue.rs:401-454` |
| prepare_order 预检/定价/域选择 | `crates/trading-exchange/src/polymarket/venue.rs:533-627` |
| place_order 全流程（拉 `/book`→预检→签名→POST→解析） | `crates/trading-exchange/src/polymarket/venue.rs:639-782` |
| classify_place_error | `crates/trading-exchange/src/polymarket/venue.rs:784-792` |
| 撤单 / 查单 / 持仓 / 余额 / 参考价 / 账户流 | `crates/trading-exchange/src/polymarket/venue.rs:794-951` |
| 在途单回填 `/data/orders` | `crates/trading-exchange/src/polymarket/venue.rs:156-238` |
| EIP-712 订单/ClobAuth/HMAC | `crates/trading-exchange/src/polymarket/auth.rs:30,54-60,86-94,117-224` |
| EOA 之外 ERC-7739 未做声明 | `crates/trading-exchange/src/polymarket/auth.rs:18` |
| `/book` → 规则与三类签名域 | `crates/trading-exchange/src/polymarket/rules.rs:25-72` |
| tick 精度/对齐/数量步长/市价上界 | `crates/trading-exchange/src/polymarket/pricing.rs:18-101` |
| 盘口解析与行情 WS | `crates/trading-exchange/src/polymarket/market.rs:32-177,180-292` |
| 规则预热与 `/book` 请求 | `crates/trading-exchange/src/polymarket/services.rs:23-107` |
| 用户流帧映射与回填 | `crates/trading-exchange/src/polymarket/user_stream.rs:54-175` |
| 账户消费/持仓对账 | `crates/trading-exchange/src/account_stream.rs:90-217`；`crates/trading-exchange/src/polymarket/account_consumer.rs:54-103` |
| 订单/持仓/余额映射 | `crates/trading-exchange/src/polymarket/mapping.rs:23-184` |
| 凭证 schema 与校验 | `crates/trading-exchange/src/port.rs:28-45,130-162,210-229` |
| 错误分类枚举 | `crates/trading-exchange/src/api.rs:312-375` |
| HTTP 下单入口 | `crates/trading-service/src/api/handlers/orders.rs:22-158`；`crates/trading-service/src/api/mod.rs:48-90` |
| 下单内核与错误分流 | `crates/trading-service/src/service.rs:144-460` |
| 规则引擎预检/触发/dispatch | `crates/trading-service/src/rules/engine.rs:270-320,439-520` |
| 规则 placer | `crates/trading-service/src/rules/placer.rs:53-186` |
| 规则写入（WS/REST） | `crates/trading-service/src/service.rs:836-1000`；`crates/trading-service/src/api/handlers/rule_writes.rs:94-210` |
| 行情兴趣与规则/仓位纳入 | `crates/trading-service/src/interest.rs:34-80` |
| 位置引擎 settle_currency | `crates/trading-service/src/positions/engine.rs:290-380` |
| venue.toml Polymarket 段 | `crates/trading-service/src/venue_config.rs:305-314,539-542` |
| account-tool 凭证模板 | `crates/trading-service/src/bin/account-tool.rs:498-504` |
| 文档口径（signature_type/凭证） | `README.md:182`；`docs/内存和持久化管理.md:34` |
| **P0-1 每 connect 重建 PolymarketUser（IdMap/L2 不共享）** | `crates/trading-exchange/src/polymarket/provider.rs:69-107`；`crates/trading-exchange/src/registry.rs:167-175`；`crates/trading-exchange/src/polymarket/account_consumer.rs:73-76`；`crates/trading-exchange/src/polymarket/venue.rs:770,836-845`；`crates/trading-service/src/event.rs:55-66`；`crates/trading-service/src/rules/engine.rs:569-645` |
| **P0-2 规则引擎市价单被改写为 GTC** | `crates/trading-exchange/src/polymarket/provider.rs:161-168`；`crates/trading-service/src/rules/engine.rs:445,454-455,492-500`；`crates/trading-service/src/rules/placer.rs:102`；`crates/trading-exchange/src/polymarket/venue.rs:589-593` |
| 热加载公共服务/预检 err→DataNotReady | `crates/trading-service/src/lib.rs:409-418`；`crates/trading-exchange/src/polymarket/venue.rs:618-626`；`crates/trading-service/src/config.rs:55,57-59` |
