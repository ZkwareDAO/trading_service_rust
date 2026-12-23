# W28 实现 plan：南向 WS 只读 observer/多连接（2026-12-23）

- 规格：`zkprojects/zktrader1.0/trading-service-rust/…-south-ws-readonly-observer-需求规格.md`
- 验收单：同目录 `验收单/…-south-ws-readonly-observer.md` v1（#1–#6）
- 基线 `origin/main@013177d`；分支 `feat/w28-south-ws-observer`；未合流未部署

## 复用 / 扩展 / 新建（CRG 已 build）

- **复用** `SouthAuth::authenticate`（south_auth.rs:115）：验签/nonce/TTL 不变，不新增凭据。
- **复用** `StrategyHub`/`ClientSink`（hub.rs:24,75-113）：仅在线策略注册，observer 不入表。
- **复用** K 线订阅/断连（kline.rs:855/873/902）与 `HubKlinePusher::push`（:333 按策略名 `hub.send`）：observer 不调用。
- **复用** 查询 handler `get_order`（service.rs:1017）、`get_orders`（:1084）、`get_positions`（:1178）、`get_klines`（:1221）及 `query_orders/query_positions`：作用域仍为握手身份，只改应答出口。
- **扩展** `ws_handler`（south.rs:33）升级前解析 `role`；`handle_socket`（:55）按角色分流；`dispatch`（service.rs:619）加 observer 入口；`send_event`/`send_value`/`reject`（service.rs:1301/1313/1280）支持直连本连接。
- **新建** 协议文档章节（`docs/策略端ws接口文档.md`、`docs/服务端与客户端连接.md`）与 observer 并发/退出/只读测试。
- 无新依赖/无 Cargo 变更；不改 `protocol.rs` 帧结构、下单/撤单/规则内核。

## 协议口径（提案并文档化）

- 握手 URL 新增可选 `role`：省略/`strategy`=既有在线策略（行为不变，向后兼容）；`observer`=只读观测连接；其他值升级前统一 401 `unauthorized`。
- 签名不变：`HMAC-SHA256(secret, strategy_name || nonce)`，`role` 不入签名（共享密钥下只收窄权限不提权，既有客户端零改动）；dev 旁路只认身份+role。
- 同一 `strategy_name` 可并存 1 条在线策略连接 + 任意条 observer（不设进程内上限，部署层限流）；在线重连仍新覆盖旧+令牌摘除。
- observer 不注册进 `StrategyHub`：不覆盖表项、不转移 `order_event`/`ack`/`kline_1m_batch` 推送路由，自身不收这些推送。
- observer 可用只读命令：`get_order`、`get_orders`、`get_positions`、`get_klines`；应答（`order`/`orders`/`positions`/`kline_history`/`error`）直连回发起命令的 observer 连接，不经 hub、在线策略不可见。
- 禁止命令：`place_order`/`place`、`cancel_order`/`cancel`、`create_rule`/`create_watch_rule`、`subscribe_kline`/`subscribe_klines`、`unsubscribe_kline`/`unsubscribe_klines` → 直连回 `error` 帧（`只读观测连接不支持命令 \`<option>\``），无状态变更/交易所调用；未知命令同法。
- observer 退出/读错：只结束本连接循环；不调 `hub.unregister_if`、`kline.disconnect`，在线策略注册、推送、K 线订阅不受影响。
- 数据作用域：仍按握手 `strategy_name`（get_order/get_orders 仅本策略单；positions/klines 沿用现口径），不扩大权限。

## 实施步骤（TDD）

1. 测试先行：`tests/south_ws.rs` 真实端口用例（在线+observer 同名并存：hub 推送仅在线收、observer 查询仅 observer 收；observer 关闭后在线仍收推送且可重连；禁用命令回 error 无副作用；严格模式带头签名 observer 可升级、非法 role 401、无 role 兼容；并发多 observer）；`south.rs` `#[cfg(test)]` 用 `guard_count()` 断言 observer 退出不动在线订阅、在线断开归零。
2. `south.rs`：`parse_role` + `SouthRole{Strategy,Observer}`；`ws_handler` 校验 role；`handle_socket` 分流（Strategy 原逻辑；Observer 不注册、退出零清理）；坏报文 `direct_reply`。
3. `service.rs`：`ReplyRoute{Hub,Direct(ClientSink)}`；只读 4 handler + `reject` 接受路由；`dispatch` 保持在线路径；新增 `dispatch_observer(state, strategy, sink, cmd)`：白名单→`Direct`，其余→直连 error 帧。
4. 文档：`docs/策略端ws接口文档.md`（§2.1 参数表加 `role`、§2.2 签名说明、§2.4/§2.5 生命周期、§3.1 option 标注、新增 observer 小节与示例）；`docs/服务端与客户端连接.md`（role 语义与威胁模型）。
5. CRG：worker 在 worktree 先 `status`/`build`，改后 `update` + `detect-changes`；`.code-review-graph/` 不提交。

## 约束核对表（沿用验收单 v1）

| # | 验收项 | 本轮落点 |
|---|---|---|
| 1 | 只读身份接入，不覆盖 StrategyHub、不转移 order_event/ack/kline 推送 | `role=observer` 不入 hub；推送仍 `hub.send(strategy)`；并发测试 |
| 2 | 观测退出不 unregister 在线策略、不断开 kline 订阅；并发/退出回归测试 | Observer 退出零清理；`guard_count` + 推送/重连集成测试 |
| 3 | 观测只读：get_orders/get_positions/get_order 等可用；无下单/撤单出口 | 白名单四命令直连应答；写/订阅命令 error 帧 |
| 4 | 策略端握手/行为向后兼容；协议文档更新；fmt/build/clippy/test；CRG 先 build；ECC；证据 ≤4KB | 无 role 原路径不变；docs 两处；WSL 门禁；CRG；`.work/` |
| 5 | 红线：不读写交易所/链上、不读/打印/落盘凭证、不部署不动线上进程、不合流 main | 仅本地只读查询；无密钥读写；不部署不合流 |
| 6 | L2 独立复核通过（开发-test） | dev 完成后交 开发-test |

## 验证命令

- WSL：`cargo fmt --all -- --check && cargo build --workspace --all-targets && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace`（flaky 复跑再判定）。
- Windows：`C:\Users\qiupe\.cargo\bin\cargo-audit.exe 0.23.0 --no-fetch --file Cargo.lock`（存量不算新增）。
- 证据落 `.work/`（不提交 `.code-review-graph/`）；回执含分支+sha、改动清单、验收逐条、实跑结果。

## 风险 / 待确认

- 无新依赖，Cargo.lock 0 diff；`--all-features`（缺 CTP 库）按档案不跑。
- `role` 不入签名为有意取舍；独立 observer 密钥/连接上限另开 W；ctp_cta 接入不在本仓范围。
