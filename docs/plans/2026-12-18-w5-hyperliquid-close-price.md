# W5 Hyperliquid 市价平仓成交价调查与实现 plan

**日期：** 2026-12-18  
**基线：** `origin/main` @ `cec9635`（从最新 main 新建 `fix/w5-hyperliquid-close-price`）  
**阶段：** 只读调查与实现 plan；未改业务代码、未下真实订单、未改实盘配置、未读取/打印 key 或私钥。

## 1. 结论摘要

### 已确证（代码事实）

本仓 Hyperliquid 写价链路存在三处确定缺陷，都会导致订单的 `Order.filled_price` 不等于交易所真实成交均价：

1. **WS 订单回报把 IOC 委托限价 `limitPx` 当成成交均价。**
   `crates/trading-exchange/src/hyperliquid/user_stream.rs:54` 的 `map_order_update` 直接写：
   `average_price: dec_field(order.get("limitPx"))`。
   Hyperliquid `orderUpdates` 的 `BasicOrder` 只有委托价 `limitPx`，没有成交均价；`limitPx` 对本仓市价单是 `mid × (1 ± slippage)` 的 IOC 限价（`venue.rs:294-301`、`pricing.rs:14-20,73-75`），不是实际成交价。该值经 `translate.rs:100` 变成 `OrderEvent.filled_price`，再被 `orders.rs:402-404` 写入 `Order.filled_price`，最终被平仓通知用于展示和平仓盈亏计算（`notify/mod.rs:328-357`、`message.rs:112-123`）。
2. **下单立即成交应答里的真实 `avgPx` 没有写进 `filled_price`。**
   `venue.rs:61-70` 已解析 `filled.avgPx` / `totalSz`，但 `venue.rs:348-361` 把 `avgPx` 放进了语义为“实际挂出的委托价”的 `placed_price`（字段注释见 `api.rs:108-113`），并把 `status` 设为 `Filled`。两条下单调用方都忽略 `ack.status`：
   - 策略下单路径 `trading-service/src/service.rs:410-423` 固定 `apply_ack(..., OrderStatus::New)`，随后 `apply_placed` 只写 `order_price`（`orders.rs:262-290`），不写 `filled_price`；
   - 规则单路径 `trading-service/src/rules/placer.rs:102-126` 仅 `apply_ack(..., New)`，连 `placed_price` 都不落。
3. **REST 兜底查单不返回成交均价，且无法修复已写错/为 0 的价格。**
   `venue.rs:405-423` 调 `orderStatus`，`map_query_order`（`venue.rs:524-564`，尤其是 `:553-560`）明确将 `average_price` 留空；官方 `orderStatus` 响应示例的订单对象也只有 `limitPx`/`sz`/`origSz`，没有 `avgPx`。`rules/engine.rs:619-629` 用 `state.average_price = None` 构造回报，`apply_event` 不会更新价格（`orders.rs:402-404`），所以 WS 漏推时订单可能以 `filled_price=0` 或旧值终态，`on_order_filled` 仍会触发并发送错误通知（`event.rs:84`、`rules/engine.rs:644-646`）。

### 未确证（重要）

- 用户原话中的“偏离实际成交价格的几倍”**未确证**。按本仓默认配置 `slippage = 0.05`（`config/venue.toml:20`、`venue_config.rs:290-324`、`provider.rs:28-36`），上述根因可解释的偏差是 IOC 限价相对 mid 约 **±5%**（卖出平仓为 `mid×0.95`，买入平仓为 `mid×1.05`），或 WS 漏推时 `filled_price=0`/旧值；代码本身不足以复现“数倍”。是否存在生产 `config/venue.local.toml` 的 `slippage` 覆盖值异常（例如把 `5` 当百分数而非 `5%`）、或具体订单另有原因，需查实盘非密钥配置和具体订单证据后才能确认。
- 本阶段未读取任何真实账户数据、未调用交易所私有接口、未接触实盘配置/日志；计划中的数值（如 82966.5、78818、82950）均为已有测试 fixture 或说明性示例，不是真实成交样本。

### 复用 / 扩展 / 新建

- **复用：** 现有 HL `HyperliquidUser::place_order` / `post_info` / `query_order` / `map_query_order`（`hyperliquid/venue.rs`）、`account_stream` 与 `user_stream` 事件流、`OrderRepo::apply_event` 状态机（`trading-store/src/orders.rs`）、`translate::order_event`、`NotifyHub::close_pnl` / `Position::realized_close_pnl` / `render_risk_close`；不新增依赖、不改其他交易所下单主流程。
- **扩展：** 在 `HyperliquidUser` / `hyperliquid` 适配层增加只读成交查询与 VWAP 聚合、在 `OrderAck` 增加成交价/成交量承载字段（或经评审采用等价最小方案）、在 `service.rs` 与 `rules/placer.rs` 接收 `Filled` ack 并写入成交快照、在 `OrderRepo` 增加/收紧正价写入守卫、在 `NotifyHub` 增加缺价防御。
- **新建：** 仅新增纯函数与单测（成交解析、按 `oid` VWAP 聚合、WS 回报不误用 `limitPx`、通知真实成交价回归）；必要时新增 `hyperliquid/fills.rs` 纯模块；不新建 crate、不引入依赖。

## 2. 四类价格区分

| 口径 | 本仓位置/来源 | 含义与当前问题 |
| --- | --- | --- |
| 交易所真实成交价 | Hyperliquid `POST /info` 的 `userFills` / `userFillsByTime` 的 `px`、`sz`（按 `oid` 聚合）；下单 `filled.avgPx` | 唯一应写入 `Order.filled_price` 并用于平仓通知/PnL 的价格。当前没有用于订单保存与 WS 回报。 |
| 请求预估/IOC 限价 | `venue.rs:294-301` 调 `pricing.rs:14-20,73-75`：`mid × (1±slippage)` 后按 5 位有效数字取整 | 只是发给交易所的 IOC 委托限价 `limit_px`，不是成交价。当前被误当成 `average_price` / `filled_price`。 |
| 本地保存价 | `Order.order_price`（委托价）、`Order.filled_price`（成交均价），`trading-models/src/order.rs:146-147,164-165` | 写价链路见第 3 节；`order_price` 在策略路径立即成交时还被 `apply_placed` 写成 `avgPx`（语义错位）。 |
| 通知展示价 | `notify/mod.rs:288-321`、`notify/message.rs:94-133`；平仓盈亏 `notify/mod.rs:328-357` 用 `order.filled_price` | 展示“平仓价格 / 下单价格”和“盈利值/盈利百分比”全部取自本地 `filled_price`，因此上游写错会整体失真。 |

## 3. CRG 定位结果与调用链

按任务要求先调用 CRG MCP：`get_minimal_context_tool` 返回 `missing_graph` 后，执行 `build_or_update_graph_tool`（full rebuild）：解析 314 个文件，建立 7797 个节点、78124 条边，无构建错误。随后用 `semantic_search_nodes_tool`、`query_graph_tool(file_summary/callers_of/tests_for)`、`get_impact_radius_tool` 定位。

### 3.1 平仓下单与市价 IOC 限价

```text
规则引擎/策略下单
  ├─ 规则单：rules/engine.rs -> ExchangeRulePlacer::place (rules/placer.rs:54-147)
  │            -> rules/placer.rs:102-126 只做 apply_ack(New)，忽略 ack.status/avgPx/placed_*
  └─ 策略单：service.rs::place_order 任务 (service.rs:333-464)
               -> service.rs:410-423 apply_ack(New) + apply_placed(order_type/order_price/order_quantity)

两条路径最终都调用
  HyperliquidUser::place_order (hyperliquid/venue.rs:280-363)
    ├─ 市价单：venue.rs:296-302 -> pricing::market_limit_price(mid, is_buy, self.slippage)
    │           pricing.rs:14-20 apply_slippage / pricing.rs:73-75 round_sig_figs
    ├─ 委托 action：venue.rs:312-327（IOC Limit，limit_px = mid×(1±slippage)）
    └─ 解析 /exchange statuses：venue.rs:329-362 -> parse_place_status (venue.rs:53-72)
         ├─ Resting：ack.status=New, placed_price=limit_px, placed_quantity=quantity
         └─ Filled：ack.status=Filled, placed_type=Limit,
                    placed_price=avg_px（语义错位）, placed_quantity=total_sz
```

- 滑点来源：`config/venue.toml:20` 与 `config/venue.toml.example:20` 均为 `slippage = "0.05"`；默认值在 `venue_config.rs:290-324`、`provider.rs:25-39`；注入用户主体见 `provider.rs:78-109`、`venue.rs:164-187`。
- `meta` 规则口径：`hyperliquid/meta.rs:77-98` 乘数 1、报价/结算 USDC；持仓 `entryPx` 映射见 `venue.rs:93`，仓位引擎 `positions/engine.rs:333-339` 将 `pos_price = info.entry_price`、乘数 1。**本地仓位成本价来自交易所 `entryPx`，不是由订单 `filled_price` 反推；失真直接发生在平仓单价格/PnL 计算输入。**

### 3.2 WS 回报路径（当前错误价格的主路径）

```text
HyperliquidUser::subscribe_account_events (venue.rs:501-507)
  -> user_stream::connect / run_conn (user_stream.rs:87-145)
       订阅 orderUpdates + clearinghouseState (user_stream.rs:116-122)
  -> parse_message (user_stream.rs:64-84)
  -> map_order_update (user_stream.rs:36-58)
       :54 average_price = order.limitPx  ← 根因 1
       :43-53 filled_quantity = origSz - sz
  -> account_stream::run (account_stream.rs:145-151)
       -> translate::order_event (translate.rs:94-123)
            :100 filled_price = state.average_price（正数才保留）
  -> AppState::on_order_event (event.rs:109-124)
       -> event::apply_and_route (event.rs:43-99)
            -> OrderRepo::apply_event (orders.rs:375-442)
                 :402-404 若 filled_price Some 直接覆盖 o.filled_price
                 :414-436 状态归一化，终态软删
            -> NotifyHub::on_order_filled (event.rs:84 -> notify/mod.rs:166-175)
                 -> deliver (notify/mod.rs:288-321)
                      -> close_pnl (notify/mod.rs:328-357)
                           :345 close_pnl_ratio(pos, order.filled_price, order.filled_quantity, basis)
                           -> Position::realized_close_pnl (trading-models/src/position.rs:244-269)
                      -> render_risk_close (message.rs:94-133)
                           :112-114 平仓价格 = order.filled_price
                           :119-123 盈利值/盈利百分比 = profit/ratio
```

补充：`HyperliquidUser::query_order` 也用于规则单 REST 兜底，但 `map_query_order` 的 `average_price` 恒 `None`；`reconcile_terminal_orders` 只在 WS 漏推/超时后运行（`rules/engine.rs:566-661`），即使查单成功也只能把状态推终态，不能修正价格。

### 3.3 REST 兜底路径

```text
RuleEngine::reconcile_terminal_orders (rules/engine.rs:569-661)
  -> ExchangeRuleOrderQuerier::query (rules/placer.rs:162-185)
       -> HyperliquidUser::query_order (venue.rs:405-423)  // /info orderStatus，oid=cloid
            -> map_query_order (venue.rs:524-564)
                 :553-560 average_price = None
       -> OrderLookup::Found(state)
  -> rules/engine.rs:619-629 OrderEventInput { filled_price: state.average_price (None), ... }
  -> OrderRepo::apply_event (orders.rs:375-442)  // 价格不变（可能仍是 0 或旧值）
  -> converge_terminal / force_terminal (engine.rs:528-564, orders.rs:226-257)
  -> notify.on_order_filled (engine.rs:644-646)
```

### 3.4 外部 API 字段核对依据（只读公开文档）

2026-12-18 通过 `curl` 只读获取官方文档 Markdown（保存于会话 scratch，不入库），核对如下：

- `https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint`：
  - `userFills` / `userFillsByTime` 的成交明细示例包含 `coin`、`px`、`sz`、`side`、`dir`、`oid`、`time`、`tid`、`closedPnl` 等字段；`userFillsByTime` 文档注明最多返回 2000 条（`Number of fills is limited to 2000`）。`userFills` 还有 `aggregateByTime` 可选，但聚合口径受“同一 crossing order 被多个 resting order 成交时合并”等条件限制，订单保存价应以按 `oid` 自行聚合的 VWAP 为准。
  - `orderStatus` 响应示例的订单对象只有 `coin`、`side`、`limitPx`、`sz`、`oid`、`timestamp`、`origSz`、`cloid` 等，**没有 `avgPx`**；状态字符串还包括 `reduceOnlyCanceled`、`iocCancelRejected` 等，当前 `map_order_status` 未覆盖（见第 8 节）。
- `https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint`：
  - 下单成功且立即成交的响应为 `{"filled":{"totalSz":"...","avgPx":"...","oid":...}}`，支持 `avgPx` 是真实成交均价。
- `https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions`：
  - `orderUpdates` 订阅参数为 `{"type":"orderUpdates","user":"<address>"}`，文档列表同时提供 `userFills` 订阅 `{"type":"userFills","user":"<address>"}`（可选 `aggregateByTime`）。

### 3.5 影响面（CRG impact radius + 人工核对）

- 直接受影响：
  - HL 订单 `orders.csv` / 内存 `Order.filled_price`（市价开仓、市价平仓；限价单 WS 回报同样会把 `limitPx` 写成均价，虽然限价单偏差通常较小）；
  - 企微通知：开仓 `render_open`（`message.rs:62-86` 使用 `order.filled_price`）、风控平仓 `render_risk_close`（使用 `filled_price` 与 `close_pnl`）；
  - 平仓盈亏计算 `Position::realized_close_pnl`（`position.rs:244-269`）；
  - 南向策略事件快照 `ClientEvent::order_snapshot`（`trading-core/src/protocol.rs:468-485` 带 `filled_price`）；
  - API 订单 DTO `filled_price`（`api/dto/order.rs:37-41,71-74`）。
- CRG `get_impact_radius_tool` 对 `hyperliquid/user_stream.rs`、`hyperliquid/venue.rs`、`service.rs`、`event.rs` 的影响文件包括：`hyperliquid/provider.rs`、`api/handlers/orders.rs`、`south.rs`、`hyperliquid/account_consumer.rs`、`provider.rs`、`api/mod.rs`、`lib.rs`、`venue_config.rs`（14 个节点，8 个 impacted files）。
- CRG `tests_for(HyperliquidUser.place_order)` 仅找到既有单测 `parses_resting_status` / `parses_filled_status`（间接），没有覆盖 WS 写价、ack 立即成交落库或通知 PnL 的回归用例。

## 4. 根因假设与支持/反证证据

| 编号 | 假设 | 支持证据 | 反证/限制 | 判定 |
| --- | --- | --- | --- | --- |
| H1 | WS `orderUpdates` 的 `limitPx` 被当作成交均价写入 `filled_price` | `user_stream.rs:54`；`translate.rs:100`；`orders.rs:402-404`；`notify/mod.rs:345`；官方 `orderStatus` 订单对象示例只有 `limitPx`，没有 `avgPx`（Hyperliquid docs info-endpoint `orderStatus` 响应）；现有 `user_stream.rs:206-224` 测试 fixture 仅含 `limitPx` | 默认 5% 滑点下偏差约 ±5%，不能单独解释“数倍”；若生产 `slippage` 异常放大，则可解释更大偏差（未验证） | **已确证为缺陷**（是否唯一原因未定） |
| H2 | 立即成交应答的 `avgPx` 被放进 `placed_price`，服务层/规则 placer 未写入 `filled_price` | `venue.rs:61-70,348-361`；`service.rs:416-423` 只 `apply_placed` 写 `order_price`；`rules/placer.rs:102-126` 仅 `apply_ack(New)`；`api.rs:108-113` 字段语义注释 | 若 WS 回报到达，最终价格会被 H1 覆盖成 `limitPx`；若 WS 漏推，`filled_price` 可能保持 0 | **已确证** |
| H3 | REST `orderStatus` 查单不返回成交均价，兜底收敛不能修复价格 | `venue.rs:553-560` 明写不回 `avgPx`；官方 `orderStatus` 响应字段示例无 `avgPx`；`engine.rs:619-629` 传 `None`；`orders.rs:402-404` 仅 Some 才写 | 若 WS 已先终态，REST 兜底不触发；不影响 WS 到达时的 H1 覆盖 | **已确证为缺陷** |
| H4 | 生产有效 `slippage` 配置异常（如大于 0.05 甚至把 5 当作比率）导致 IOC 限价偏离倍数扩大 | `pricing.rs:14-20` 无配置范围校验：`mid*(1±slippage)`；`config/venue.toml` 与 example 仅默认 0.05；任务禁止读取实盘配置/密钥，本阶段未读 `config/venue.local.toml` | 未读取生产配置，无法确认是否有覆盖；若为买入平仓且 slippage>2，可出现数倍价格；卖出 slippage>1 则价格为负，可能被拒单而非成交 | **未确证，待组长/主人确认有效配置** |
| H5 | 其他未覆盖路径（例如 `mid_of` 行情错币、`entryPx`/乘数异常、测试环境 fixture 数据）导致额外偏离 | 现有代码映射 `Instrument(Hyperliquid, Futures, coin)` 与 `allMids` coin 键一致（`venue.rs:212-219`、`market.rs:58-70`）；`entryPx` 来自 `clearinghouseState`（`venue.rs:93`） | 尚无真实订单/日志样本；无法确认 | **未确证** |

**需要补充的证据（如要确证 H4/H5 或“数倍”幅度）：**

- 具体订单的 `client_order_id` / `oid` / 时间 / 币种（由主人或组长提供，避免在聊天/日志中暴露密钥）。
- 细粒度只读核对（需组长向主人申请授权后另行执行，不在本任务内）：
  - 用现有账户只读调用 `/info` 的 `userFillsByTime`（按 `oid` 聚合 `px/sz`）与本地 `data/orders.csv` 中同单 `filled_price`、`order_price`、`filled_quantity` 对比；
  - 脱敏查看服务日志中的 `order memory updated from event`（`event.rs:70-77`：只有 filled_price/quantity，不含密钥）与该单 `venue.rs` 下单日志；
  - 只读确认该机器 `config/venue.local.toml` 的 `[hyperliquid].slippage` 数值（只报 slippage，不读取/输出任何其他配置或凭证）。

## 5. 修复方案与替代方案

### 5.1 推荐方案：以官方成交明细为唯一成交价来源

原则：**`Order.filled_price` 只允许来自交易所成交事实**（下单 `filled.avgPx` 或 `userFills`/`userFillsByTime` 的 `px×sz` 加权平均），绝不使用 `limitPx`、mid、mark 或本地估算替代。

#### Task 0：先做只读环境核对（不写代码）

- [ ] 由组长确认/协调主人查看生产 `config/venue.local.toml` 的 `[hyperliquid].slippage` 脱敏值（只取 slippage 数值，不读取 key/私钥/账号地址）；若值不是 `0.05`，在 plan 回写确认后再定是否加配置校验。
- [ ] 如主人能提供 1–2 个异常平仓单号，另开只读核对（本单不下单、不改配置）。

#### Task 1：HL 适配层不再把 `limitPx` 当成交均价，并引入真实成交 VWAP

文件：`crates/trading-exchange/src/hyperliquid/user_stream.rs`、`venue.rs`，可新增纯解析模块（例如 `hyperliquid/fills.rs` 或放在 `venue.rs` 的纯函数区）。

- [x] `user_stream.rs::map_order_update`：`average_price` 不再读取 `limitPx`；在无真实成交明细时置 `None`（保留 `filled_quantity = origSz - sz`，并保留/传递 `order.timestamp`、`statusTimestamp` 供查成交用）。
- [x] 新增纯函数：
  - `parse_user_fills(value: &Value) -> Vec<Fill>`：解析 `/info userFills` / `userFillsByTime` 数组（官方字段 `coin`、`px`、`sz`、`oid`、`tid`、`time`，其余忽略；非法行跳过）；
  - `aggregate_fill_price(fills: &[Fill], oid: u64) -> Option<FillAggregate>`：按 `oid` 过滤，按 `tid`（或 `hash+tid`）去重，累计 `notional = Σ(px×sz)`、`qty = Σsz`，返回 `avg_price = notional/qty`（全 Decimal，`qty<=0` 返回 None）。不要用 `f64`。
- [x] `HyperliquidUser` 新增内部异步解析（复用现有 `post_info`，不新增依赖）：
  - `fetch_order_fill_avg(oid: u64, order_ts_ms: i64) -> anyhow::Result<Option<Decimal>>`：调用 `/info` `userFillsByTime`，`user = self.user_address()`、`startTime = order_ts_ms.saturating_sub(1_000)`（若缺订单时间用 `statusTimestamp - 60_000` 兜底）、`endTime = now + 1_000`，用上面的纯函数聚合；只读，不签名。
- [x] `query_order` / `map_query_order`：
  - `map_query_order` 保留纯解析，但接收/附带 `fills` 聚合结果；`orderStatus` 终态（filled/canceled 且 `origSz-sz>0`）时，由 `HyperliquidUser::query_order` 调 `fetch_order_fill_avg` 得到 `average_price: Option<Decimal>`；
  - 若交易所已明确终态但成交明细查询失败/无匹配，不编造价格：返回 `OrderLookup::Unavailable`（交下轮重试）或在 `OrderState.average_price=None` 且上层决定不通知；**建议返回 `Unavailable`，避免 `reconcile_terminal_orders` 用 0/旧价误发通知**。非终态 `open` 无需查成交。
- [x] WS 实时路径：
  - 方案 A（推荐，改动小、可单测）：在 `HyperliquidUser::subscribe_account_events` / `user_stream::connect` 的连接层对终态 `AccountEvent::Order` 注入异步 `fill_avg_resolver`（回调封装 `fetch_order_fill_avg`），把真实 `average_price` 补进 `OrderState` 后再交给 `account_stream`；纯解析函数保持无网络、单测友好。
  - 若 resolver 查询失败或尚无成交：对终态事件先不发出/短队列重试并打 `warn!`（避免把无价终态送进状态机导致错误通知），由后续重连或 REST 对账收敛；非终态 `open` 事件仍可正常推进状态。
  - 备选（更实时但状态更复杂）：在同一连接额外订阅官方 `userFills` 频道，按 `oid` 维护成交累计（需处理与 `orderUpdates` 到达顺序竞态），仍以 REST `userFillsByTime` 兜底。

#### Task 2：立即成交 `OrderAck` 的 `avgPx/totalSz` 正确落库

文件：`crates/trading-exchange/src/api.rs`、`hyperliquid/venue.rs`、`trading-service/src/service.rs`、`trading-service/src/rules/placer.rs`、`trading-store/src/orders.rs` 及所有 `OrderAck` 构造点/测试桩。

- [x] 明确 `OrderAck` 的委托价与成交价分离：新增可选 `filled_price: Option<Decimal>`、`filled_quantity: Option<Decimal>`（或等价 `FillAck` 结构），`OrderAck` 的 `placed_price/placed_quantity` 只表示实际委托要素。
  - `venue.rs` `PlaceOutcome::Filled`：`status = Filled`、`placed_type = Some(Limit)`、`placed_price = Some(limit_px)`、`placed_quantity = Some(quantity)`（或实际委托量）、`filled_price = Some(avg_px)`、`filled_quantity = Some(total_sz)`；
  - `PlaceOutcome::Resting`：`status = New`、`placed_type = Some(Limit)`、`placed_price = Some(limit_px)`、`filled_* = None`。
  - 更新 `api.rs`/binance/ctp/deribit/polymarket/xili/各测试 fake 的 `OrderAck` 字面量（新增字段默认 `None`）；**不改其他交易所行为**。
- [x] `service.rs:410-423` 与 `rules/placer.rs:102-126` 统一处理 `ack.status == Filled`：
  - 先 `apply_ack(..., New)`（或保留非终态），再 `apply_placed` 写真实委托要素，再由 `OrderRepo` 新方法（如 `apply_fill_snapshot(cid, filled_price, filled_quantity)`，只允许非终态写、要求价格 >0、数量非负）写入 `filled_price/filled_quantity`；状态仍由后续 WS/REST 终态事件推进（保持单一状态机入口，避免重复通知/retire）。
  - 若希望立即以 `Filled` 终态收敛，则必须走统一 `apply_and_route` / 通知/retire 收口并保证 WS 晚到事件被幂等忽略；**推荐先采用“写快照、等待终态事件”**，风险最低。
- [x] 语义修正：策略路径 `apply_placed` 不再把 `avgPx` 写入 `order_price`。

#### Task 3：写价/通知防御性收口

文件：`crates/trading-store/src/orders.rs`、`trading-service/src/notify/mod.rs`、`trading-service/src/event.rs`。

- [x] `OrderRepo::apply_event`（`orders.rs:402-404`）：仅当 `ev.filled_price` 为 `Some(p)` 且 `p > 0` 时更新 `filled_price`；不得用 0/负值覆盖已有有效价；缺失价格时保留已有值。
- [x] `NotifyHub::on_order_filled` / `deliver`：`Filled` 但 `order.filled_price <= 0` 时打 `warn!` 并跳过发送（或不触发平仓通知），避免把 0 价导致的虚假盈亏发到企微；具体是“跳过并等修正后补发”还是“延迟”在 Task 0/评审时确认。
- [x] `event.rs` 日志继续保留 `filled_price`（已脱敏，无凭证），便于后续核对真实成交与保存价。

### 5.2 替代方案

| 方案 | 内容 | 取舍 |
| --- | --- | --- |
| A. 只改 `limitPx` 为 `None`，不补真实成交价 | 去掉错误写入，但 `filled_price` 变 0，通知 PnL 更离谱 | 不采用；没有解决真实成交价来源 |
| B. 沿用 `placed_price` 承载 `avgPx`，仅改服务层判断 `ack.status` | 不新增 `OrderAck` 字段、改动小 | 语义错位继续存在，容易再次回归；仅在组长明确要求最小 diff 时作为备选 |
| C. 用 `filled.closedPnl` 直接作为企微盈利值 | 下单立即成交 response 有 `closedPnl` | 只覆盖部分路径，不能修复订单保存价/开仓展示/后续读取；交易所 PnL 口径还可能含费用，不采用 |
| D. 用 mid/mark 作为估算成交价 | 已有行情数据 | 不是真实成交价，违背需求；不采用 |
| E. 订阅 `userFills` WS 并维护 oid 成交累计（REST 兜底） | 实时性最好 | 需处理帧顺序/快照/去重/重连，复杂度和测试面大；可作为 Task 1 后续优化，首版推荐 REST resolver |

## 6. TDD 回归用例

优先写失败用例再改生产代码；全部使用 fixture/mock，不触网真实订单。

### 6.1 `trading-exchange`

1. `crates/trading-exchange/src/hyperliquid/user_stream.rs`（`parse_tests`）：
   - `filled_order_update_does_not_use_limit_px_as_average_price`：构造卖出平仓 IOC 回报，`limitPx = "78818"`（示例）、`origSz="0.002"`、`sz="0"`、`status="filled"`，断言当前实现若仍返回 `average_price=78818` 则失败；修复后为 `None` 或由 resolver 注入的真实 VWAP（例如 fills `px=82950,sz=0.002` -> `82950`），绝不能等于 `limitPx`。
   - `order_update_carries_order_timestamp_and_filled_qty`：验证给 REST 成交查询提供 `order.timestamp` / `statusTimestamp` 与 `origSz - sz`（按实现确定字段承载方式）。
2. `crates/trading-exchange/src/hyperliquid/venue.rs`（或新 `fills.rs`）：
   - `aggregate_fill_price_weights_multiple_fills_by_oid`：同一 `oid` 两笔 `px=82950,sz=0.001` 与 `px=82960,sz=0.001` -> `(82950*0.001 + 82960*0.001) / 0.002 = 82955`；其他 `oid` 不参与；`tid` 重复只计一次。
   - `aggregate_fill_price_returns_none_for_unknown_oid_or_zero_qty`。
   - `parse_user_fills_skips_malformed_rows`（字段可为字符串/数字，非法跳过；覆盖官方 fixture 字段 `px/sz/oid/tid/time`）。
   - 原有 `parses_filled_status` 保留并补断言 `avg_px=2000`、`total_sz=0.1` 语义；新增/ack 构造测试确认 `Filled` 的 `placed_price=limit_px` 而非 `avgPx`、`filled_price=avgPx`、`filled_quantity=totalSz`。
   - `map_query_order` 测试补：有 `orderStatus` + fills 时 `average_price=Some(真实VWAP)`；无 fills 时按约定 `None`/`Unavailable`，不再把 `limitPx` 当均价。

### 6.2 `trading-store`

3. `crates/trading-store/src/orders.rs::tests`：
   - `apply_event_does_not_overwrite_valid_filled_price_with_zero_or_none`：先写入有效 `filled_price=82950`，后续事件 `filled_price=Some(0)` / `None` 不覆盖；`Some(82960)` 才更新。
   - `apply_fill_snapshot_writes_only_non_terminal_and_rejects_non_positive_price`（如采用该方法）：非终态写 `filled_price/quantity`；终态幂等不改。

### 6.3 `trading-service`

4. `crates/trading-service/src/event.rs` 或 `rules/placer.rs`（fake `ExchangeApi`/`RuleOrderPlacer`）：
   - `filled_ack_persists_real_avg_price_not_limit_price`：ack 返回 `status=Filled`、`placed_price=78818`、`filled_price=82950`、`filled_quantity=0.002`；断言订单保存 `filled_price=82950`、`order_price=78818`、`filled_quantity=0.002`（具体终态时机按 Task 2 方案）。
   - `rest_reconcile_terminal_uses_fill_vwap`：fake querier 返回终态 `average_price=Some(82955)`；断言 `apply_event` 后订单 `filled_price=82955` 且 `notify.on_order_filled` 使用该值（可用现有 notify 测试 hook/日志断言或直接单测 `apply_and_route`）。
5. `crates/trading-service/src/notify/mod.rs::tests`：
   - `risk_close_notification_uses_actual_fill_price_for_pnl`：多仓 `pos_price=80000`、`quantity=0.001`、`multiplier=1`、`filled_price=82000`、`filled_quantity=0.001` -> `profit=2`（82000−80000 乘 0.001）、消息包含 `平仓价格：82000.00`（按 `MONEY_SCALE` 实际格式化断言）与 `盈利值：2.00`；同时断言不会使用 IOC `limitPx` 或 0。
   - `missing_fill_price_skips_close_notify`（若 Task 3 采用跳过策略）：`Filled` 且 `filled_price=0` 不发送企微，记录 warn。
6. 既有跨所回归：
   - `cargo test -p trading-exchange --lib` 所有 hyperliquid 既有 53 个测试保持通过（基线已跑：`cargo test -p trading-exchange hyperliquid::` -> 53 passed, 0 failed）；
   - Binance/Deribit/CTP/Polymarket 的 `OrderAck`/order event 测试确保新增字段不改变其行为。

## 7. 验证命令

WSL 内（worktree 已可通过 `/mnt/d/...` 访问；如按项目档案走权威路径，先确认当前 worktree 路径）：

```bash
cd /mnt/d/orcaworkspaces/trading_service_rust/w5-hyperliquid-close-price

# 基线（本调查已执行）：cargo test -p trading-exchange hyperliquid:: -> 53 passed; 0 failed
cargo test -p trading-exchange hyperliquid::
cargo test -p trading-exchange --lib
cargo test -p trading-store --lib
cargo test -p trading-service --lib
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets
git diff --exit-code -- Cargo.lock   # 不新增依赖
```

验证边界：禁止真实下单、禁止改实盘配置；只运行上述本地测试/静态检查。若后续获授权做只读核对，仅可调用交易所只读 `/info`，输出必须脱敏且不写入仓库。

## 8. 风险、边界与待确认项

1. **根因范围确认：** H1–H3 是确定的代码缺陷；但“偏离数倍”需组长确认是否生产有效 `slippage` 非默认、或另有 H5；请组长决定是否向主人申请只读配置核对/订单样本核对。
2. **接口改动面：** `OrderAck` 增加字段会触及全部交易所适配器及大量测试 fake；实现前需确认是否接受该公共接口变更。若不接受，退化为方案 B（沿用 `placed_price` + 显式注释/守卫），但需评审批准。
3. **REST 成交查询限流与时效：** 每笔终态单调用一次 `/info userFillsByTime`，窗口应基于订单 `timestamp`（缺失时 `statusTimestamp` 兜底），并注意官方 `userFillsByTime` 最多返回 2000 条；高成交账户后续可改为 WS `userFills` 缓存。
4. **帧顺序/缺失价格：** ws `orderUpdates` 与 `userFills` 时序不保证；首版用 REST resolver 同步取价，取不到时需保证不把无价终态提前送入通知；具体“延迟/跳过企微”策略需评审确认。
5. **部分成交与多 fill 聚合：** 以 `oid` 过滤、`tid` 去重、按 `px×sz` 加权平均；`filled_quantity` 仍以交易所累计成交量（`origSz - sz` 或 `totalSz`）为准，不因 FILLED 回报补量（保持 `orders.rs:411-413` 既有语义）。
6. **通知重复/终态幂等：** 当前 WS 与 REST 路径都调用 `on_order_filled`，依赖 `apply_event` 终态拒绝保证只发一次；新增 ack 填价路径不可绕过该幂等，需测试覆盖。
7. **历史数据：** 本修复只影响新订单；历史 `orders.csv` 已写错价格是否修复、是否需脚本回填由组长另行决定（不在本单）。
8. **其他范围：** `crypto-cta` 仓位记录成交价（原话第 2 条）属另一仓库/需求，本单不触碰；HL 的非本单状态映射（如 `reduceOnlyCanceled`/`iocCancelRejected` 当前映射 Unknown）仅记录观察，不顺手改。

## 9. 交付与分支状态

- 分支：`fix/w5-hyperliquid-close-price`（基于 `origin/main` @ `cec9635`）。
- 本阶段仅提交 `docs: W5 调查与实现plan [W5]`；实现阶段另发指令后按 Task 1–3 实施。
- 计划镜像：`D:/workspace/work/qpw_zkware/zkprojects/zktrader1.0/pr3f/r2c/2026-12-18/W5-Hyperliquid平仓成交价-实现plan-2026-12-18.md`（只写文件，不 commit/push zkprojects）。

## 10. Dev 完成与交付点（2026-12-18）

- 实现提交：`054ac1d fix: Hyperliquid 成交价改用真实成交明细 [W5]`（分支 `fix/w5-hyperliquid-close-price`，基线 `ecf0744`）。
- Task 1–3 已按 TDD 落地：`hyperliquid/fills.rs` 纯解析/按 `oid`+`tid` 去重聚合 VWAP；`user_stream.rs::map_order_update` 不再读 `limitPx`，连接层终态事件经 `HlFillResolver`（`/info userFillsByTime`）补真实均价，查不到/失败则抑制交 REST 重试；`venue.rs` 立即成交 ack 分离 `placed_price=limit_px` 与 `filled_price/totalSz`，`query_order` 终态补成交 VWAP，缺失/非正返回 `Unavailable`；`OrderAck` 新增 `filled_price/filled_quantity`（其他 provider 仅补 `None`，行为不变）；`OrderRepo::apply_fill_snapshot` 与 `apply_event` 只接受正成交价；策略 `service.rs` 与规则 `rules/placer.rs` 两条路径均写成交快照；`NotifyHub::deliver` 缺价/非正价跳过并 warn。
- 新增测试：`fills.rs` 4 项、`user_stream.rs` 2 项终态 resolver 与 limitPx 断言、`venue.rs` ack 分离/query 合并/时间戳/终态判定 4 项、`orders.rs` 2 项、`notify` 缺价跳过 1 项、`service` 策略路径立即成交快照 1 项、`rules/placer.rs` 规则路径立即成交快照 1 项、`rules/engine.rs` REST 兜底成交均价断言。
- 验证结果：`cargo fmt --all -- --check` 通过；`cargo test --workspace` 全绿（trading-exchange 430 passed/1 ignored、trading-service 498 passed/2 ignored、trading-store 131 passed，其余 crate 与集成/e2e/api/blackbox 全通过）；`cargo clippy --workspace --all-targets` 仅剩存量三类警告（polymarket/xili-exchange 的 dead_code、question_mark、needless_borrows，以及 polymarket 的 never-used 函数/字段），本次改动文件零新增警告；`git diff --exit-code -- Cargo.lock` 无变化；`cargo audit` 无新增风险（依赖集未变，存量 15 vulnerabilities/7 allowed warnings 均为既有）；`cargo test --workspace --all-features` 因环境缺 `libclang.so`（ctp2rs build.rs 报错 `couldn't find any valid shared libraries matching: ['libclang.so', ...]`）无法执行，单列。
- 只读试探（主人许可）：`https://trading.zkware.cn` 只读接口确认 `hl_main`（Hyperliquid）2 条多仓（BTC 0.0023@42768、ETH 0.137@1454.1），本地与交易所仓位方向/数量/开仓价一致；`/api/v1/orders?exchange=hyperliquid&account=hl_main` 返回 `total=0`，服务无 fills 路由；详见 r2c `W5-真实仓位只读试探-2026-12-18.md`。未读取/打印任何凭证、未下单/撤单/改仓/改配置/重启。
- 未确证项：用户所述「偏离数倍」仍未被解释或确证；无 HL 订单/成交样本可对照，H4（生产有效 `slippage` 覆盖异常）仍需实盘配置脱敏值或具体订单证据确认。

## 11. 独立临时审查修复记录（2026-12-18）

- 审查结论：无 Blocking，2 Important + 4 Minor（报告：`C:/Users/qiupe/AppData/Local/Temp/w5-review-report.md`）。修复提交：`f6e01d8 fix: 按 W5 审查收口成交明细分页、WS 重试与 oid 规范化 [W5]`。
- **官方口径核对**：2026-12-18 读取官方 info-endpoint 文档（本机 `.work/w5-review/`，不入库）确认 `userFillsByTime`：单次最多 2000 条、仅保留最近 10000 条、`startTime`/`endTime` 闭区间毫秒、`endTime` 缺省为服务端当前时间；文档未声明返回排序，因此实现对实际 `time` 动态判定升序/降序并分别分页。
- **I-1（分页/截断）**：`hyperliquid/fills.rs` `Fill.time`/`parse_user_fills` 解析时间，新增 `fill_page_order`/`next_fill_window` 与 2000/10000 上限常量；`venue.rs` `fetch_order_fill_avg_with` 对满页（raw_len>=2000）校验整页可解析、带 tid/time、时间单调，以重叠边界 + tid 去重翻页；无进展、乱序/同时间、满页非法行、5 页仍满页（10000 上限）、聚合数量小于订单成交量均返回 Err 并 warn，禁止用截断子集算 VWAP；已知成交量已覆盖时可提前结束。新增 `fetch_fills_paginates_ascending/descending...`、`fetch_fills_rejects_*` 等测试。
- **I-2（WS 重试与时钟余量）**：`venue.rs` `fill_query_window` 省略 `endTime`（服务端取当前时间）、不再把 `startTime` 压到本机 `now`；`user_stream.rs` `resolve_fill_with_retry` 做 3 次尝试（150ms/400ms 退避 + 单次 2s 超时），耗尽/为空后通过 `FillPriceResolver::resolve_terminal_via_rest`（`HlFillResolver` 调 `query_order_by_ref`）立即按 cid 重查一次终态；REST 仍无正价则抑制事件，不写 0/错价、不误发通知；REST 缺 cloid/oid/量时保留 WS 事件身份与累计成交量。新增 resolver Err/超时/空/REST 恢复/最终抑制与时钟偏差测试。
- **M-1（读帧不阻塞）**：`user_stream.rs` 读帧循环改为 `route_frame_items`：普通事件立即产出，需补价的终态订单投入容量 256 的有界异步队列，由 `run_resolver_worker` 后台补齐（`buffer_unordered` 并发上限 4，输出通道容量 256），帧流与补价结果流 `select` 合并；队列满时 warn 丢弃交后续对账。新增 `resolver_worker_bounds_concurrency_and_emits_all`、`frame_routing_defers_terminal_and_keeps_open_immediate`。
- **M-2（oid 规范化与 fallback）**：`fills.rs::oid_string` 统一数字/字符串 oid 为无引号十进制串；`user_stream.rs::map_order_update` 与 `venue.rs::map_query_order` 改用该函数；`venue.rs::resolve_query_oid` 先解析校验 `state.exchange_order_id`，失败再回退 `order.exchange_order_id`（`parse_oid_u64` 兼容引号）。新增 `string_oid_is_normalized_without_quotes`、`query_oid_prefers_valid_exchange_oid_then_falls_back`、`map_query_order_normalizes_string_oid`。
- **M-3（测试与死条件）**：删除 `average_price.is_none()` 死条件；新增 `rules/engine.rs::rest_reconcile_unavailable_then_recovers_with_fill_vwap` 覆盖 REST `Unavailable` 首轮不推进、次轮取到真实 VWAP 收敛且落库。
- **M-4（存量范围外）**：`map_order_status` 未映射 `reduceOnlyCanceled/iocCancelRejected/marginCanceled/expired` 仅记录，不在本单扩面。
- **notify 非正价全局守卫**：保留全局（非仅 HL）；理由：任何 venue 的 FILLED 缺价/非正价按 0 计算并发送盈亏都是错误通知，warn 跳过符合「缺价不得发错误通知」，现有测试无依赖 0 价通知的用例。
- **验证**：`cargo fmt --all -- --check` 通过；`cargo test --workspace` 全绿（trading-exchange 451 passed/1 ignored、trading-service 499 passed/2 ignored、trading-store 131 passed 及全部集成/e2e/api/blackbox/doc 测试）；`cargo clippy --workspace --all-targets` 仅存量三类警告（polymarket/xili-exchange），本次改动文件零新增警告；`git diff --exit-code -- Cargo.lock` 无变化（依赖集未变，audit 无新增风险）；`cargo test --workspace --all-features` 仍因环境缺 `libclang.so`（ctp2rs build.rs）失败，单列。

