# W84 实现 plan：Poly 已结算市场预热 404 刷屏修复（2026-12-31）

- 编号 dev-polymarket-closed-market-warmup ｜ W84 ｜ 基线 main@4f666a8 ｜ 分支 `feat/w84-poly-closed-market-warmup`（worktree `D:/orcaworkspaces/trading_service_rust/w84-poly-warmup`）
- 规格：`D:\workspace\work\qpw_zkware\zkprojects\zktrader1.0\trading-service-rust\dev-polymarket-closed-market-warmup-需求规格.md`
- 验收单 v1：`...\验收单\dev-polymarket-closed-market-warmup.md`

## 调研（CRG 定位）

- 预热环：`polymarket/services.rs:22` `RULE_WARM_INTERVAL=5s`、`:44 spawn_rule_warm` 每轮 `missing_tokens`→逐 token `fetch_book`，失败一律 `warn!("polymarket 规则预热拉取失败")`（:64），无退避无终态过滤——刷屏根源。
- `missing_tokens`（:70）只按兴趣集缺规则过滤；`fetch_book`（:96）`error_for_status()` 后 404 丢 body，无法分辨 `No orderbook exists` 文案——需改取 status+body。
- Gamma 元数据现源：`trading-service/src/notify/poly_expiry.rs` `GammaMarket`/`resolve_batch`/`apply_markets`（:216-424 区）已批量拉 gamma market 但未解析 `closed/accepting_orders/resolution_status`（grep 无）；exchange crate 内无 gamma（market.rs 无该字段）。
- 兴趣集：`trading-service/src/interest.rs:51 interests()` 只产 key，不涉终态——本单不改其语义（验收 #4）。

## 设计（只动声明文件；零新依赖）

1. **终态登记表** `polymarket/warm_gate.rs`（新文件）：`ClosedTokens`（`Mutex<HashMap<token, TerminalMark{reason, marked_ms, last_warn_ms, fails, next_retry_ms}>>`），`spawn_shared` 内构造并注入 `spawn_rule_warm`；`missing_tokens` 过滤掉已登记 token（终态不入预热队列，验收 #1）。仅进程内存、不落盘：重启后每 token 最多 1 次首探再入表，满足「观察窗内 /book ≤1 次」口径；不做跨重启持久化（YAGNI，规格允许 plan 定）。
2. **判终两路**：
   - `fetch_book_terminal`：改造 fetch 返回 `Result<Value, BookErr{status:Option<u16>, body:String, net:bool}>`；HTTP 404 且 body 含 `No orderbook exists` → 立即判终（reason=`nobook404`）；其他 4xx/5xx/网络错 → 非终态退避（见 3）。
   - Gamma 元数据：`poly_expiry` 解析 market 时补读 `closed==true || accepting_orders==false || resolution_status=="resolved"`（字段名以实际响应为准，双写 snake/camel 兜底）；命中则把该 market 的 `clobTokenIds` 逐个注入 `ClosedTokens`（reason=`gamma-<field>`）。注入面：poly_expiry 增可选 `Arc<ClosedTokens>` 句柄（lib.rs/state 接线；无 gamma 调用路径时此路自然关闭）。
   - 误判保护：任一已登记 token 在 `parse_book` 成功路径（盘口回来了）→ 摘除标记（正常市场不误伤，验收 #3）。
3. **退避与日志分级**（非终态失败）：per-token `fails` 计数驱动 next_retry_ms：5s→30s→120s（上限），未到 next_retry 的本轮跳过；同一 token 同一 reason 24h 内 WARN 至多 1 次（last_warn_ms 判定），其余 DEBUG——失败仍可追溯不静默（验收 #2）。
4. **每轮观测**：DEBUG 汇总行（候选/终态跳过/退避跳过计数），供部署后线上核「同型 WARN 归零」。
5. 不改：interest.rs 过滤、规则表/对账/下单只读路径、其他 venue。

## 约束核对表（验收单 #1–#6）

| # | 验收项 | 实现/验证 |
| --- | --- | --- |
| 1 | 终态 token /book ≤1 次、不入预热队列 | ClosedTokens 过滤；e2e 式单测（mock 404→二轮零请求）；chat L15 三样本观察记录 |
| 2 | 同型 WARN 24h≤1、其后 DEBUG；前后计数 | last_warn_ms+分级；汇总 DEBUG 行；单测断言 |
| 3 | 正常/新市场预热不受影响 | parse_book 成功摘标；未标记 token 行为与原一致（回归单测） |
| 4 | 不删仓位/规则、不改对账下单语义 | 改动面仅 services/warm_gate/poly_expiry(+lib 接线)；git diff 自查 |
| 5 | W45 式 unit 三类分支全绿；WSL fmt/clippy/build+test、Windows audit 0 新增；证据 ≤1KB | 见测试；L2 走 开发-test（main 目标） |
| 6 | L2 后合 main+部署由运维执行，等组长窗口令 | 本单止于 L2；不碰 main |

## 测试（TDD 先红后绿）

- 404→判终（含文案/无文案两种）；终态不入 `missing_tokens` 输出；二轮零请求。
- gamma 元数据三字段判终 + clobTokenIds 注入；resolved 不误伤未结算。
- 退避序列 5s→30s→120s；WARN 限频 24h 首轮、复 WARN 窗口；网络错不判终。
- 成功 parse_book 摘标回归；既有 polymarket/notify 全量测试绿。
- 门禁：WSL fmt/clippy -D warnings/test/build（ctp 时 LIBCLANG_PATH）；Windows cargo-audit；CRG 改后 update。git 走 Windows Git Bash。

## 红线

零真实订单（测试 mock/本地 server）；凭证/webhook 不落盘不打印；分支可 push 禁 force；不合 main、不部署、不碰现网；不改 wb/版本需求；URL/密钥不进任何文件与回报。证据 `.work/w84/` 四件套 ≤1KB；ledger 不进 git。

## dev 完成（2026-12-31）

- 交付：`feat/w84-poly-closed-market-warmup` 代码 tip `d6470df`；新增 `warm_gate.rs`，`services.rs` 判终/退避/限频/DEBUG 汇总，`poly_expiry` Gamma 判终注入，`report.rs`/`lib.rs` 接进程单例 `ClosedTokens::shared()`。
- 门禁：WSL fmt/clippy --all-targets -D warnings/test --workspace --all-features（36 suites，2201 passed）/build --release 全 exit 0；Win audit `-n --stale` 15 既有/0 新增（在线拉库失败）；CRG update built_at_sha=d6470df。
- 单测：`book_404_with_marker_marks_terminal_and_second_round_makes_no_request`、`terminal_tokens_do_not_enter_missing_queue`、`non_terminal_failure_backoff_progresses_5s_30s_120s_in_rounds`、`warn_is_throttled_once_per_24h_per_token_and_reason`、`successful_parse_book_clears_stale_mark_and_warms_normal_token`、`gamma_terminal_fields_inject_closed_tokens_with_snake_camel_fallback`。
- 证据 `.work/w84/evidence.txt`；待办：开发-test L2 → 组长窗口令后运维合 main+部署观察同型 WARN 归零。
