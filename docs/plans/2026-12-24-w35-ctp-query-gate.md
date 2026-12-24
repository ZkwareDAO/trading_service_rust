# W35 修复 plan：CTP 查询闸门卡死（2026-12-24）

- 根因 `…/W35-CTP-持仓超时-根因-2026-12-24.md`；基线 `origin/main@013177d`；分支 `fix/w35-ctp-query-gate`；仅写 plan，不写业务代码、不合流不部署。
- CRG 已 build：`finish_active_query` 唯一调用 venue.rs:1369、`inner_loop` venue.rs:295、`on_rsp_qry_*` spi.rs:170-251、`on_rsp_error` spi.rs:286；仅影响 ctp；trading-service `await_query_reply`（api.rs:63-73）10s→50001。

## 复用 / 扩展 / 新建
- 复用：`EventTraderSpi`/`CtpEvent` 单通道（spi.rs:19、core/event.rs:88）；`plan_mailbox_drain`（mailbox.rs:224）；`request_id`（session.rs:38）；1100ms 口径（spec_fetch.rs:45-46）。
- 扩展：`Error`（event.rs:129）加 `request_id:i32`；`QueryEnd`（event.rs:137）→`{request_id}`；`query_*`（trader.rs:143-195）返 `(ret,id)`；`ActiveQuery`（venue.rs:353）→`{kind,request_id,started_at,error}`；`dispatch_event`（venue.rs:1209）；`EventContext`（venue.rs:1137）加 `bridge_dropped`；spi.rs:170-251 统一解析 pRspInfo。
- 新建：`QueryPacer`、`QueryFailure`、`poll_active_timeout`、`send_positions_bridge`（venue.rs）；无新依赖/Cargo 改动。

## 约束核对表
| 约束（根因结论/验收） | 落点 |
|---|---|
| 闸门仅 QueryEnd 释放、错误不释放 | a/b 带 request_id，按 active 匹配 |
| 双 QueryEnd 不误释放下一查询 | 同 id 后续忽略 |
| FrontPositions 错误当 Ok 空仓 | error 非空→Err，不聚合不写 PositionDir |
| inner_loop 无看门狗 | 20s 看门狗 Err/告警/释放/清缓冲 |
| 重登连发流控 | 查询间隔 ≥1100ms，Run 不阻塞 |
| blocking_send | 仅 Positions try_send+计数；Order 保留 |
| 验收 | 仅 ctp+测试；存量单测全绿 |

## 方案（a–e）
- a spi.rs:286-294：`on_rsp_error` 发 `Error{code,msg,request_id}`+`QueryEnd{request_id}`；SPI 无状态；同 id 重复由 venue 忽略，非查询请求不释放。
- b spi.rs:170-251：抽 `handle_rsp_result(info,id,is_last)->bool`：`code!=0`→Error{id}+立即 QueryEnd{id}（不限 is_last）并 return true（不发脏行）；成功发数据行、`is_last` 发 QueryEnd{id}（错误+is_last 仅一次）。接入 instrument/position/trading_account/order；其余 Error 点补 id（无入参 0）。
- c venue.rs:295/353/1369/1905：`ActiveQuery{kind,request_id,started_at,error:Option<QueryFailure>}`；发起处存 id。Error 仅匹配 active.request_id（≠0）记 `Rsp`（首个）；`QueryEnd{id}` 仅匹配才 finish，否则忽略。finish 按 error：FrontPositions→Err（不 finalize）；FrontBalance→Err；FrontOrder→Unavailable；BackPositions→跳过聚合/桥；Contracts→仅 `error.is_none()` 才置 `contracts_loaded`。看门狗 `ACTIVE_QUERY_TIMEOUT=20s`（15–30s）：每轮顶部/空闲 tick 调 `poll_active_timeout(&mut active,ctx,now)`，到期 `tracing::error!`（query/id/elapsed_ms）→Timeout→finish（Err、释放、drop 缓冲）。
- d venue.rs:274/399/1036 + trader.rs:143：`QueryPacer{next_at}`：`can_issue(now)=now>=next_at`，`on_attempt(now)` 置 `now+1100ms`。合约/委托/持仓查询仅 `active.is_none()&&can_issue` 才发并 on_attempt，未就绪保留标志不 swap；信箱 `query_blocked=active.is_some()||!can_issue`→`plan_mailbox_drain`：Insert/Cancel 仍 Run，查询 Defer 回队首。重登（run_session_loop:273-275）：合约 t0→委托 ≥+1100ms→持仓 ≥+2200ms（2s 轮询推进）。
- e：本轮改 `BridgeEvent::Positions`（venue.rs:1974）为 `try_send`：Full→`bridge_dropped.fetch_add(1)`+warn（累计、下轮对账覆盖）；Closed→warn。快照幂等不阻塞会话线程；Order/Trade（1326/1523/1559/1708）保留 blocking_send（不丢保序）；残留：hub 阻塞时 Order 仍卡线程。

## TDD 用例（先红后绿）
- spi.rs：① `rsp_error_emits_error_and_queryend_with_id`；② `qry_position_error_releases_without_is_last`（code=50,is_last=false→Error+QueryEnd 无 Position）；③ `qry_instrument_error_releases`；④ `qry_position_error_is_last_single_queryend`；⑤ `qry_order_error_releases`；成功路径 QueryEnd 带 id。
- venue.rs：⑥ `front_positions_error_replies_err_not_empty_ok`（Error{31,1}+QueryEnd{1}→Err、active None）；⑦ `error_release_then_next_query_succeeds`（id=1 错误释放→id=2 发起→行+QueryEnd{2}→Ok）；⑧ `duplicate_queryend_does_not_release_next_query`（id=1 完成→active id=2→QueryEnd{1}→仍 id=2；异 id Error/QueryEnd 同忽略）；⑨ `watchdog_timeout_replies_err_clears_buffer`（started=now-20s→Poll=true、Err、清缓冲）；⑩ `watchdog_timeout_contracts_not_loaded`、`back_positions_error_skips_bridge`；⑪ `query_pacer_enforces_1100ms`（t0→+1099 不可、+1100 可→再发→+2199 不可）；⑫ `pacer_blocked_runs_insert_defers_query`；⑬ `positions_bridge_full_drops_counts_no_block`。
- 回归：存量单测全绿（QueryEnd/Error 签名迁移）。

## 验证命令（WSL）
`cargo test -p trading-exchange --features ctp ctp`；`cargo test -p trading-service --features ctp`；`cargo fmt --check && cargo clippy -p trading-exchange -p trading-service --all-targets -- -D warnings`。CRG update/detect_changes（不提交 `.code-review-graph/`）；无 `check-doc-size.sh`，`wc -c≤6144`。

## 风险 / 待确认
- 看门狗不消除单次 10s 50001（api.rs:52/71）；是否放宽待定。
- 迟到行无 id 隔离（低风险，同会话串行）。

## 交付点
分支 `fix/w35-ctp-query-gate`@`9122e16`（红测 68f7f39、fixture 0c1ef55）；证据见 §修订。

## 红线
不改生产、不合流不部署；只动声明文件（本轮仅本 plan）；不装/改插件；不碰 W34 分支/worktree；不打印 key/凭证；本轮不写业务代码。

## 修订
- 2026-12-24 dev 完成 @9122e16（红测 68f7f39、fixture 0c1ef55）；测试命令更正 `--features ctp`；证据见 r2c 修复证据。
- 15:2x 回填：卡闸帧=23:34:27Z（07:34 CST 重登就绪）qpw/cqf Error×2，旧码只 warn 不释放闸门；strace send=0、背压=0；17:06Z 非 CTP。a–c+e 覆盖。
