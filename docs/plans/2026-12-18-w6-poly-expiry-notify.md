# W6 企微通知：Poly 持仓按到期日统计 PnL — 实现 plan

- 日期：2026-12-18
- 需求：`update-trading-service-rust-wechat-notify`（pr3f，高）
- 代码库：`trading_service_rust`（qpw，`D:\wsl_cache\workspace\trading_service_rust`）
- 基线：`main`/`feature/ctp-gateway` 均已 fetch；本地 main=`cec9635`，feature 已 ff 到 `cec9635`。开发分支从最新 `origin/main` 新建 `feat/w6-poly-expiry-notify`。
- 状态：**独立审查 0C/3I/2M 已修复、真实数据只读验证与批量查询修订完成（2026-12-18），待复审/验收；未合流、未部署**。
- CRG：已对主仓 build 后增量 update 至 `cec9635`（314 文件、7797 节点、约 76039 边）；参考仓 `poly-deribit-carry` 已 build（33 文件、394 节点）。

## 1. 需求与验收形态

主人原话示例：如 1218 有 10 个仓位合计 PnL，1219 有 20 个仓位合计 PnL。

本单要在现有企微仓位通知中增加 Polymarket 持仓按到期日聚合：每个到期日一行/一段，展示仓位数量与合计 PnL；具体计数、时区、PnL 与通知形态以 §6 待确认项为准，不自行拍板。

硬边界：不向真实企微群发送测试消息，只做消息快照/ dry-run；不下真实订单；不改变实盘配置/进程；不读取、打印或提交 key/私钥/凭证；不合流 main、不部署。

## 2. 复用 / 扩展 / 新建（头部结论）

### 复用

- `crates/trading-service/src/notify/report.rs`
  - `PositionReporter::report_all_accounts` 每小时遍历活动账户；`ReportSource::ExchangeSnapshot` 分支已覆盖 polymarket 的 `spot` 产品。
  - `report_exchange_snapshot` 调 `ExchangeApi::get_positions`，用 `report_item_from_info` 归一化后交给 `render_position_report`。
  - `send` 走 `NotifyHub::post_markdown_chunked`，沿用 Position 渠道、分段与失败 warn。
- `crates/trading-service/src/notify/message.rs`
  - `PositionReportItem`、`render_position_report`、`fixed`、盈亏颜色与百分比格式。
- `crates/trading-exchange/src/polymarket/mapping.rs`
  - `map_position`/`parse_positions_body` 已解析 `token_id`、`current_size`、`avg_price`、`current_price`、`current_value`、`entry_cost_usdc`、`unrealized_pnl`，并过滤 0 量行。
- `crates/trading-exchange/src/polymarket/venue.rs`
  - `positions_page` 已分页读取 Data API `/v2/positions`；`get_positions` 合并最多 `POSITIONS_MAX_PAGES` 页。
- 参考实现 `D:\wsl_cache\workspace\poly-deribit-carry`
  - `GammaMarketRaw.end_date`、`clob_token_ids` 与 `PolymarketClient::fetch_market_by_slug` 已验证 Gamma 市场元数据含结束时间，可复用其字段语义作为调研参考，不直接复制其 f64/请求层。

### 扩展

- Polymarket 持仓到市场到期日的元数据链路：当前 `map_position` 只保留 token id，**原始 `condition_id` 被丢弃，也没有 title/slug/endDate**；`PositionInfo` 无到期日字段。
- 通知渲染：在不破坏现有逐仓位明细的前提下，增加按到期日聚合的汇总段/消息（视 §6 答复）。
- 测试：mapping、纯聚合函数、渲染快照、report 级失败降级。

### 新建

- 建议一个无 IO 的纯聚合模块/函数（最终位置由 dev 按模块规模定，优先 `notify/` 内）：输入持仓行 + 到期日元数据 + 口径参数，输出有序的 `{到期日, 仓位数, 合计PnL}`；排序、未知日期、重复 token、缺失 PnL 均有明确测试。
- 若 Gamma 查询不可避免，新增小的只读元数据 client/缓存与脱敏测试 fixture；不新建数据库、不引入新依赖（优先现有 reqwest/serde_json/chrono/rust_decimal）。

## 3. 调用关系与影响面（CRG）

- 主链路：`PositionReporter::run_once` → `report_all_accounts` → `report_exchange_snapshot` → `PolymarketUser::get_positions` → `positions_page` → `mapping::parse_positions_body` → `report_item_from_info` → `render_position_report` → `send`。
- `get_impact_radius` 对 `api.rs`、`polymarket/mapping.rs`、`notify/report.rs`、`notify/message.rs` 的两轮分析显示 83 个以上相关文件；主要放大点是公共 `PositionInfo`/`ExchangeApi`，不是通知渲染本身。
- 字面量统计：`PositionInfo {` 在 13 个 Rust 文件中约 30 处（含 `positions/engine.rs` 与测试）。若直接给 `PositionInfo` 加必填字段，需同步这些构造点，回归面覆盖 binance/ctp/deribit/hyperliquid/xili/sim/translate。
- 因此**不建议**为一个通知功能给通用 `PositionInfo` 增加必填字段。

## 4. 备选设计与推荐

### 方案 A（推荐）：扩展只读快照 trait，默认实现不影响其他交易所

- 在 `trading-exchange` 增加轻量 `PositionMarketMeta`（至少 `token_id`、`condition_id`、`end_at`，标题可选）与 `PositionSnapshot { positions, market_meta }`。
- `ExchangeApi` 增加一个带默认实现的 `get_position_snapshot()`：默认调用现有 `get_positions()` 并返回空 meta；只有 Polymarket 覆写，一次分页同时产出 positions 与原始 condition_id/元数据，避免重复拉取。
- 其他交易所与约 30 处 `PositionInfo` 构造点不改；`report_exchange_snapshot` 仅在 polymarket 且拿到 meta 时生成汇总，原有明细播报保持不变。
- 代价：公共 trait 增加一个默认方法与类型，仍需跑 trading-exchange conformance 与全量测试。

### 方案 B：直接给 `PositionInfo` 加到期日/市场字段

- 优点：模型直观，mapping 一处填充。
- 代价：13 文件约 30 处构造点；影响所有 provider、持仓引擎、sim 与测试，超出本单必要范围。只有组长/主人明确要求统一持仓元数据模型时才采用。

### 方案 C：通知层另行请求 Gamma，不改 trait

- `report.rs` 从 `PositionInfo.instrument` 拿 token id，再查 Gamma/其他公共市场接口。
- 问题：当前没有 token→condition/slug 的可靠映射；若按 token 查询，必须先核实 Gamma 支持的查询参数，禁止凭记忆编造。还会重复请求、把交易所元数据细节泄漏到 notify 层。仅作为 A 不可行时的备选。

**推荐 A；需组长确认公共 trait 扩展是否接受。** 若不接受，则退回 C，但第一步必须验证映射与接口。

## 5. 实施步骤（口径与方案批准后）

1. **先核实真实字段（只读、脱敏）**：用现有测试 fixture/官方文档或既有账户只读链路确认 `/v2/positions` 是否直接含 `condition_id`、`slug`/`title`、`endDate` 等；不得打印账户地址、key 或完整持仓敏感信息。若响应已含可靠结束时间，优先直接复用，不再请求 Gamma。若需 Gamma，先在参考实现/官方文档核实按 condition_id 或 slug 查询的确切参数与响应字段，并把来源写入交付证据；查询失败按「到期日未知」降级，不阻塞现有仓位明细。
2. 从最新 `origin/main` 建 `feat/w6-poly-expiry-notify`；新 worktree 先 `code-review-graph build`，每次 pull/commit 后 `update`。
3. 先写失败测试（TDD 红）：同日多行合计、跨日排序、YES/NO 计数口径、未知到期日、缺失/None PnL、重复分页/重复 token、空持仓、Gamma 失败、消息长度与脱敏。
4. 实现元数据与纯聚合/渲染（绿）；保持非 polymarket 与原有逐仓播报行为不变。
5. 跑 `cargo fmt --check`、clippy、相关 crate 测试与全量测试（WSL）；Windows `C:\Users\qiupe\.cargo\bin\cargo-audit.exe audit`（按既有流程）。ECC：`/ecc:tdd` → `/ecc:rust-build`（如有构建错）→ `/ecc:rust-test` → `/ecc:rust-review` 或 `/ecc:code-review` → `/ecc:verify`，证据落 `.work/` 与 r2c 当日。
6. 独立审查：优先 HarnessCoach；不在线时本机临时审查 worker，结论标「审查通过·临时」。L1 代码问题同分支修复并全量复跑；L2 方案问题回写本 plan §修订；L3 口径标「待主人拍板」。
7. 回写「dev完成」、分支/commit、`git show --stat`、测试与审查证据；同步 r2c 进展。功能分支 push origin（先 fetch，落后 rebase，禁 force），回执带分支名与 remote 链接。**不改 wb/版本需求日期，不合流 main。**

## 6. 已确认口径（主人 2026-12-18 拍板，按此实现）

1. **到期日**：Polymarket 市场结束/结算时间（Gamma `endDate` 或等价元数据），展示 `MMDD` 按**北京时间（Asia/Shanghai）**；跨零点事件按北京时间落组，不使用 UTC 日期。
2. **仓位计数**：按**市场/condition 合并算 1 个**（同一市场 YES/NO 都有余额仍算 1 个）。业务上取「同一 condition 下各 token 未实现盈亏相加作为该市场 PnL」，仓位数 = 去重后的 condition 数；未合并的 token 数作为附注展示（如「3 个市场 / 5 个 token」）。
3. **合计 PnL**：只用当前持仓快照的 `unrealized_pnl`（USDC），不含已平仓实现盈亏、手续费、资金/冲销项。某 token 缺失 PnL 时按 0 计入并在附注标「N 个缺失」，不编造。
4. **通知形态**：并入现有每小时 Position 播报，在同一条消息内增加「按到期日汇总」段；原逐仓位明细保留。无到期日的仓位归入「到期日未知」单列，不丢弃、不阻断整条消息。
5. **范围**：**只对 Polymarket 生效**；binance/ctp/deribit/hyperliquid/xili 等交易所的通知内容与口径保持原样，不得顺手改动。

### 实现要点（配套确认口径）

- **元数据获取与缓存**：present 快照丢弃 `condition_id` 且无到期日元数据。实现时在 Polymarket 侧保留 `condition_id`（随 token 行一起返回，不改变现有 0 量过滤与游标分页逻辑），再用 condition_id → Gamma 市场 `endDate` 的内存缓存（key=`condition_id`，TTL **N=7 天**，可配置）补充到期日；同一 condition 命中缓存不重复请求。Gamma 失败/缺字段/查不到 → 记「到期日未知」，不阻塞持仓明细，也不清空已有缓存；到期日已过但仍开仓的市场照常按其结束时间分组。
- **不破坏去重/翻页**：`get_positions` 的分页、`next_cursor` 与 0 量过滤保持不变；新增字段/元数据只读附加，不改动 token 级 `PositionInfo` 的语义与键。
- **测试**：北京时间跨零点分组、YES/NO 合并成 1 个市场、PnL 相加与缺失标注、未知到期日单列、缓存命中与过期、Gamma 失败降级、非 Polymarket 输出逐字节不变（快照对照）。

## 6.1 设计取舍结论

采用 §4 方案 A 的窄化版本：Polymarket 侧新增只读元数据快照（不改通用 `PositionInfo` 必填字段），`notify/report.rs` 只在 polymarket 分支追加汇总段。若实现中发现必须改公共 trait 签名才能达成，先停下按 §4 备选 C 评估并回报，不擅自扩面。

## 7. 范围外

- 不改 Polymarket 下单、签名、撤单、对账与规则引擎。
- 不做已实现盈亏日报/历史统计，不新增数据库或定时任务。
- 不处理 W5 Hyperliquid 成交价问题；W6 收口后另写 W5 plan。
- 不提交 `.code-review-graph/`、`.work/` 中可能含敏感信息的原始输出、`.env` 或 key 文件。

## 8. dev 完成与交付点（2026-12-18）

- 结论：已实现 Polymarket 每小时 Position 播报追加「按到期日汇总（北京时间）」，原逐仓明细保留；其他交易所仍走原渲染，不追加段。未发真实企微消息、未下真实订单、未改实盘配置、未合流或部署。
- 分支：`feat/w6-poly-expiry-notify`，从 `origin/main@cec96358397e622828cbf279467cc9ce0cae9caf` 新建；已 push `origin/feat/w6-poly-expiry-notify`。
- 提交：
  - `44b93a0` `docs: W6 实现plan [W6]`
  - `eae463f` `feat: W6 Poly 持仓按到期日汇总 [W6]`
  - 本次回写单独提交 `docs: W6 回写dev完成与交付点 [W6]`。
- 实现边界：未给 `PositionInfo` 加必填字段，未修改既有 `get_positions` 签名或任何 provider；仅给 `ExchangeApi` 增加带默认实现的 `get_position_snapshot()`，默认仍调用原 `get_positions()`。Polymarket 覆写 snapshot，只读附加 `token_id → condition_id`；原 `get_positions` 分页/0 量过滤代码保留。Gamma 查询与缓存位于通知侧，TTL 配置为 `[notify] polymarket_expiry_cache_ttl_secs`，默认 604800 秒，拒绝 0。
- 口径实现：按北京日期分组；condition 去重计市场数，token id 去重计 token 数；同 condition 的 `unrealized_pnl` 求和，缺失按 0 并逐行标注缺失 token 数；无到期日进入「到期日未知」且排最后。重复 token 在汇总层去重，原明细不去重、不改写。
- `git show --stat eae463f`：

```text
 crates/trading-exchange/src/api.rs                |  24 ++
 crates/trading-exchange/src/polymarket/mapping.rs |  42 +-
 crates/trading-exchange/src/polymarket/venue.rs   |  52 ++-
 crates/trading-service/src/lib.rs                 |   5 +-
 crates/trading-service/src/notify/message.rs      |   6 +-
 crates/trading-service/src/notify/mod.rs          |   1 +
 crates/trading-service/src/notify/poly_expiry.rs  | 464 ++++++++++++++++++++++
 crates/trading-service/src/notify/report.rs       |  75 +++-
 crates/trading-service/src/venue_config.rs        |  29 +-
 9 files changed, 678 insertions(+), 20 deletions(-)
```

- 测试：TDD 红→绿证据与原始日志在 `.work/w6-tdd-red.log`、`.work/w6-green-targeted.log`、`.work/w6-verification.md`（`.work/` 不提交）。最终 `cargo fmt --all -- --check && cargo test --workspace` exit 0，36 个 test target 均 ok，包含 e2e、api、blackbox、conformance；定向覆盖北京跨零点、YES/NO 合并、PnL/缺失、未知日期、重复 token、缓存命中/过期、Gamma 失败、0 量与两页游标、非 polymarket 逐字节对照。
- 全特性限制：`cargo test --workspace --all-features` 在 `ctp2rs` build script 阶段失败，未进入本单代码；原文为找不到 `libclang.so` 且需设置 `LIBCLANG_PATH`，当前 WSL 未找到该库。未谎报全特性全绿。
- clippy：`trading-service --lib --no-deps -D warnings` 通过；`trading-exchange --lib --tests --no-deps` 在命令行豁免 `dead_code`、`needless_question_mark`、`needless_borrows_for_generic_args` 三类存量告警后通过。原始 `cargo clippy --workspace --all-targets -- -D warnings` 仍因未修改的 `pricing.rs`、`auth.rs`、`codec.rs`、`xili-exchange.rs` 等存量问题失败，按范围纪律未改；本单新增的 `parse_positions_body` dead_code 已修复并复跑全量。
- audit：Windows cargo-audit exit 1，`15 vulnerabilities found`、`7 allowed warnings found`，与项目档案存量一致；未改 `Cargo.lock`、未新增依赖。
- Gamma 来源与限制：2026-12-18 经 WSL 只读请求 `GET https://gamma-api.polymarket.com/markets?condition_ids=<public-condition-id>`，核实返回匹配的 `conditionId` 与 `endDate`（示例 `2027-01-01T04:59:00Z`）。未请求真实账户持仓；`condition_id` 来自仓库既有 Data API fixture/映射，真实账户响应未直接核验，缺失时按未知降级。
- ECC/审查限制：本会话 `/ecc:tdd` 返回插件未加载（marketplace unavailable），后续 ECC 技能未能调用；已手工执行对应步骤，并用 CRG `detect_changes` 做影响分析与 dev 自审。独立审查尚未进行，不能标记「审查通过」。
- 远端链接：`https://github.com/ZkwareDAO/trading_service_rust/tree/feat/w6-poly-expiry-notify`；未开 PR、未合流。

## 9. 独立审查问题收口（2026-12-18）

- 修复 commit：`58050fee2aba5e0f2a3908d3e8648f2c26ec4a19` `fix: W6 收口到期日查询与计数审查问题 [W6]`；本回写另提交 `docs: W6 回写审查修复与复审待办 [W6]`，随后 push 同一功能分支。
- Important 1：`notify/poly_expiry.rs::resolve_many` 以 `buffer_unordered(4)` 限制并发，整批由总 deadline 包裹；默认 10000ms、可配置且上限 10000ms，配置键 `[notify] polymarket_expiry_total_budget_ms`。超时取消剩余请求，保留已完成结果，其余 condition 归未知；`report.rs::poly_expiry_rows` 一次性批量 await 后继续原消息发送与后续账户流程。新增并发上限和慢请求 deadline 测试。
- Important 2：`ExpiryRow` 新增 `unidentified_condition_tokens`；市场数只统计可识别 condition，缺/空 condition 的 YES/NO 不再伪计为多个市场，其 token/PnL 仍保留在未知到期日组。全部缺 condition 显示「市场数未知」，部分缺失显示「可识别 N 个市场（总市场数未知）」并标注未识别 token 数；已补 YES/NO 均缺 condition 测试。
- Important 3：Gamma 响应先规范化并匹配 `conditionId`，多条不再取第一条；匹配项的 `endDate` 可解析才按 7 天长缓存。空数组只负缓存 300 秒；缺 `endDate`、日期非法、无匹配、HTTP/网络异常均不长缓存，也不清旧缓存。已补空数组 TTL、非法/无匹配不缓存、多条选择与混写 condition 测试。
- Minor：mapping、report、resolver 入口统一 trim，`0x/0X` EVM hex 转小写并测混写；不同年份但同 MMDD 的冲突行改用 `YYYY-MM-DD` 消歧并补测试。
- `git show --stat 58050fe`：

```text
 crates/trading-exchange/src/polymarket/mapping.rs |  28 +-
 crates/trading-service/src/lib.rs                 |   7 +-
 crates/trading-service/src/notify/poly_expiry.rs  | 390 ++++++++++++++++++++--
 crates/trading-service/src/notify/report.rs       |  18 +-
 crates/trading-service/src/venue_config.rs        |  34 +-
 5 files changed, 421 insertions(+), 56 deletions(-)
```

- 验证：TDD 红/原日志与 `.work/w6-verification.md` 已更新；14 个 poly_expiry 测试及 mapping/report/config 回归通过；最终 `cargo fmt --all -- --check && cargo test --workspace` exit 0。`trading-service` 严格 clippy 通过，`trading-exchange` 在既有三类告警豁免下 clippy 通过；未改 `Cargo.lock`、未新增依赖，其他交易所分支未改。
- 待办：独立复审；all-features 仍受本机缺 libclang 限制，audit 仍为前述存量 15 项。

## 10. 真实数据只读验证后的设计修订（2026-12-18）

- 接口边界已复核：`trading.zkware.cn POST /api/v1/exchange/positions` 经 `query_exchange_positions` → `PolymarketUser::get_positions` → `positions_page`（Data API `GET /v2/positions?user=...`）→ `map_position` → `PositionEngine::map_exchange_positions` → `PositionDTO` 返回，行内只有 `account_id/instrument/quantity/pos_price/current_price/pnl_value/realized_pnl/...`，没有 condition/slug/title/endDate。它是服务端经公共 `PositionInfo` 投影后的 DTO，不是 Data API 原始行；`pnl_value` 在 50/50 行上均等于 `(current_price - pos_price) × quantity`，证明确为按标记价重估，不能当作原始 `unrealized_pnl`。
- 原始行字段复核：只读请求公开 Data API `GET /v2/positions?condition=<公开 condition>&limit=5` 得到的原始行（仅存本机 `.work/`）确实包含蛇形 `condition_id`、`end_date`、`slug`、`title`、`unrealized_pnl`、`proxy_wallet`、`token_id`、`current_size` 等字段。缺字段来自 `mapping::map_position` 只投影交易/盈亏字段与 DTO 的二级投影，不是 Data API 天然无字段。未读取账户地址/凭证，因此无法取得 pm_main 原始行及原始 `unrealized_pnl` 逐行值；公开样本仅用于证明 schema。
- 适配层结论：W6 的 `parse_position_rows`/`get_position_snapshot` 已在通知快照链路读取并保留 `condition_id/conditionId`（EVMC hex 小写规范化）；公共 `map_position`、`PositionInfo`、`get_positions`、持仓引擎与 `/api/v1/exchange/positions` DTO 保持原状，避免扩面到其他交易所与 30 处构造点。因此真实数据验证经 trading.zkware.cn DTO 拿不到 condition，属于降级验证路径；生产通知走 snapshot 链路不会丢 condition。
- 原始 `end_date` 未复用为到期日的原因：原始行 `end_date` 是仅日期串（`YYYY-MM-DD`，等于 Gamma `endDateIso`/UTC 日期），而 Gamma `endDate` 是带时间戳的 `endDate`（真实 25 个活跃市场全为 `T17:00:00Z`，北京时间已跨零点到次日；已关闭样本还有 `T08:00:00Z`）。直接用原始 `end_date` 会把 17:00Z 市场错分到前一天，违反「按北京时间落组、不使用 UTC 日期」口径；`slug/title` 不参与汇总。故保留 Gamma `endDate` 作为权威到期时间，仅从原始行保留 `condition_id`。
- Gamma 参数与形态核实：重复参数 `condition_ids=A&condition_ids=B` 返回 2/2 匹配市场及 `conditionId/endDate`；逗号分隔返回 0，不能用。Gamma 默认只返回活跃市场，`closed=true` 才返回已关闭市场（真实 pm_main 50 个 token 对应 50 个唯一 condition，其中 31 个活跃、19 个已关闭，故已关闭市场回退必不可少）。
- Gamma 查询实现修订：`resolve_many` 按 condition 读取缓存，未命中项按每批最多 10 个 condition 合并为重复 `condition_ids` 请求，`buffer_unordered(4)` 限制并发批次，整轮 10 秒总 deadline，单请求 5 秒超时；每批先查活跃（`closed=false`），缺失 condition 再以 `closed=true` 回退。响应按规范化 `conditionId` 精确匹配；匹配且 `endDate` 可解析写 7 天正缓存；活跃与已关闭均空才写 300 秒负缓存；缺 `endDate`/非法日期/非空响应无匹配/HTTP 或网络失败均不写长缓存且保留旧值；deadline 取消剩余批次并保留已完成结果。新增 closed 回退与批量请求数测试，更新既有缓存调用次数断言。
- 真实快照 dry-run（只读、mock webhook、无企微真实发送）：样本 2026-12-18 16:01:32 北京时间，50 行/50 token/50 市场（无同 condition YES/NO 对）；用真实 Gamma 到期日映射经本地 mock Gamma 重放、真实 DTO `pnl_value` 作为重估 PnL 代理，经 `PositionReporter::run_once` → 本地 mock webhook 收到 5 个分片；汇总段按北京时间分为 1212–1225 共 14 组，50 个市场全部命中到期日、未知行 0，合计 PnL 代理 `-5.768935 USDC` 与 DTO `pnl_value` 合计一致；全缺失 PnL 路径逐日标注「缺 PnL，按 0 计」且合计为 0。样本无同 condition 多 token，所以 YES/NO 合并仍由单测覆盖；非 Polymarket 逐字节不变由既有测试覆盖。以上都不能冒充原始 `unrealized_pnl` 已验证。
