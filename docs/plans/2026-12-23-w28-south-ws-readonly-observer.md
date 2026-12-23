# W28 实现 plan：南向 WS 只读 observer/多连接（2026-12-23）

- 规格：`zkprojects/zktrader1.0/trading-service-rust/…-south-ws-readonly-observer-需求规格.md`；验收单同目录 v1（#1–#6）
- 基线 `origin/main@013177d`；分支 `feat/w28-south-ws-observer`；未合流未部署

## 复用 / 扩展 / 新建

- 复用 `SouthAuth::authenticate`（south_auth.rs:115）；`StrategyHub`/`ClientSink`（hub.rs:24,75-113）；K 线订阅/断连（kline.rs:855/873/902）与 `HubKlinePusher::push`（:333）：验签/nonce/TTL、注册表、推送口径不变，observer 不入表/不调用。
- 复用只读 handler `get_order`（service.rs:1017）/`get_orders`（:1084）/`get_positions`（:1178）/`get_klines`（:1221）与 `query_orders/query_positions`：作用域仍握手身份，只改应答出口。
- 扩展 `ws_handler`（south.rs:33）前置解析 `role`；`handle_socket`（:55）分流；`dispatch`（service.rs:619）加 observer 入口；`send_event`/`send_value`/`reject`（:1301/1313/1280）支持直连。
- 新建两 docs 章节+并发/退出/只读测试；不改 `protocol.rs`、下单/撤单/规则内核。

## 协议口径

- URL 可选 `role`：省略/`strategy`=在线策略（不变）；`observer`=只读；其他值升级前 401 `unauthorized`。
- 签名不变 `HMAC-SHA256(secret, strategy_name || nonce)`，`role` 不入签名（共享密钥下只收窄不提权、旧客户端零改动）；dev 旁路认身份+role。
- 同名可并存 1 在线+任意 observer（无上限，部署层限流）；在线重连新覆盖旧+令牌摘除。
- observer 不入 `StrategyHub`：不覆盖表项、不转移 `order_event`/`ack`/`kline_1m_batch`、自身不收推送。
- observer 可用：`get_order`/`get_orders`/`get_positions`/`get_klines`；应答（`order`/`orders`/`positions`/`kline_history`/`error`）直连发起连接、不经 hub、在线不可见。
- 禁止：`place_order`/`place`、`cancel_order`/`cancel`、`create_rule`/`create_watch_rule`、`subscribe_kline`/`subscribe_klines`、`unsubscribe_kline`/`unsubscribe_klines`→直连 error `只读观测连接不支持命令 \`<option>\``，无副作用；未知同法。
- 退出/读错只结束本循环：不 `hub.unregister_if`、不 `kline.disconnect`，在线注册/推送/K 线订阅不动；数据作用域按握手 `strategy_name`，不扩权。

## 实施步骤（TDD）

1. 测试先行：`tests/south_ws.rs` 真实端口（同名并存/推送仅在线/查询仅本人/observer 退出在线可收重连/禁命令 error 无副作用/严格签名 observer+非法 role 401+无 role 兼容/并发多 observer）；`south.rs #[cfg(test)]` 断言 observer 退出不动在线订阅、在线断开归零。
2. `south.rs`：`parse_role`+`SouthRole{Strategy,Observer}`；`ws_handler` 前置校验；`handle_socket` 分流（Strategy 原逻辑；Observer 不注册/零清理）；坏报文 `direct_reply`。
3. `service.rs`：`ReplyRoute{Hub,Direct(ClientSink)}`；只读 4 handler+`reject` 接路由；`dispatch` 不变；`dispatch_observer(state,strategy,sink,cmd)` 白名单 `Direct`/其余直连 error。
4. 两 docs：`策略端ws接口文档.md` §2.1/2.2/2.4-2.5/3.1/新 observer 小节示例；`服务端与客户端连接.md` role 语义/威胁模型。
5. CRG：worktree `status`/`build`，改后 `update`+`detect-changes`；`.code-review-graph/` 不提交。

## 约束核对表

| # | 验收项 | 落点 |
|---|---|---|
| 1 | 只读接入不覆盖 hub/不转移 order_event/ack/kline | `role=observer` 不入 hub；推送仍 `hub.send(strategy)`；并发测试 |
| 2 | 退出不 unregister/不断 kline；并发退出回归 | 零清理；推送/重连/订阅断言 |
| 3 | 只读端点可用；无下单/撤单出口 | 4 只读白名单直连；写/订阅/未知 error |
| 4 | 兼容；文档；fmt/build/clippy/test；CRG；ECC；证据≤4KB | 无 role 原路径；两 docs；WSL 门禁；`.work/` |
| 5 | 红线：不读写交易所/链上、凭证、不部署、不合流 main | 仅本地只读；无密钥；未部署未合流 |
| 6 | L2 独立复核 | 通过（0C/0M/2m） |

## 验证命令

- WSL：`cargo fmt --all -- --check && cargo build --workspace --all-targets && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`（flaky 复跑）。
- Windows：`cargo-audit.exe 0.23.0 --no-fetch --file Cargo.lock`（存量不算新增）。
- 证据落 `.work/`（不提交 `.code-review-graph/`）；回执含分支+sha、改动清单、验收、实跑。

## 风险 / 待确认

- 无新依赖，Cargo.lock 0 diff；`--all-features`（缺 CTP 库）不跑。
- `role` 不入签名有意取舍；独立 observer 密钥/上限另开 W；ctp 不在本仓。

## 修订（2026-12-23 dev）

- 交付（`feat/w28-south-ws-observer`）：`e91062b` 5 文件 +843/−80（service.rs +150/−42、south.rs +209/−21、south_ws.rs +400/−2、连接.md +15、ws接口文档.md +69/−15；4 新集成+2 单测）；plan 回写本提交。
- 改动：south.rs `role` 前置校验+observer 分流（不注册/零清理）；service.rs `ReplyRoute` 直连只读 4 handler/`dispatch_observer` 白名单；两 docs 补 role/observer/威胁模型。
- 验收：#1 并存+8 并发：不入 hub、ack 仅在线、查询仅本人；#2 observer 退出保留在线 hub+ctp 订阅、在线退出归零；#3 4 读直连可用，写/订阅/未知 error 且订单/规则/kline 无副作用；#4 无 role dev 回归、两 docs、WSL 门禁 exit0、CRG update/detect exit0、audit 存量 15+7、Cargo.lock 0 diff；#5 未读写交易所/凭证、未部署未合流；#6 L2 通过（0C/0M/2m）（报告 r2c W28-复核-2026-12-23.md）。
- 门禁（e91062b）：fmt/build/clippy/test 全 exit0；south_ws 6 passed、south::tests 2 passed、余套件 0 failed；audit exit1=存量 15 vuln+7 allowed；`--all-features` 不跑。
- 证据：`.work/`（w28-evidence.md、w28-verify.log、w28-audit.log、w28-tdd-red.log、w28-crg.log，不提交）。
- 注：`guard_count()` 是 attach 凭证不随客户端断开变化，改用 `source_for()`/registry+`hub.send()`；`cargo-audit` 需 `audit` 子命令（`0.23.0` 是版本）。
