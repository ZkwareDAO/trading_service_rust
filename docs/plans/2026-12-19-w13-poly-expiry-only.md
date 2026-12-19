# W13 Polymarket 仓位定时播报只保留按到期日汇总 — 实现 plan

- 日期：2026-12-19
- 需求：pr3f **W13**（item 96，主人 2026-12-19）
- 代码库：`trading_service_rust`（`D:\wsl_cache\workspace\trading_service_rust`）
- 基线：`origin/main` @ `b8a693b`（含 W6 `c4a45e0`/`7944e1b`）；功能分支 `feat/w13-poly-expiry-only`（从最新 origin/main 新建）
- CRG：主仓图谱已增量更新至 `b8a693b`（4370 nodes / 57012 edges，0 errors）；定位用 `semantic_search_nodes_tool`。
- 约束：只用 mock/单测，不真实发企微；不下单、不改实盘/配置、不读 key；不合并 main；不改 wb/版本需求。

## 1. 需求

主人 2026-12-19：Polymarket 的「仓位定时播报」只保留按到期日汇总（Image2），**不再逐 token 输出明细**（Image3）。其他交易所定时播报保持原样。

## 2. 复用 / 扩展 / 新建

### 复用

- `crates/trading-service/src/notify/report.rs::run_once → report_all_accounts → report_exchange_snapshot`：每小时整点播报 C 已有入口。
- `crates/trading-service/src/notify/report.rs::poly_expiry_rows(snapshot)`：W6 已有的 condition→Gamma endDate 解析与 `aggregate_expiry_positions`（北京时间按到期日分组、按 condition 合并市场数、仅 `unrealized_pnl`、未知单列、缺失标注）。
- `crates/trading-service/src/notify/poly_expiry.rs::render_expiry_summary(rows)`：汇总段渲染（含 `**按到期日汇总（北京时间，PnL 单位 USDC）**` 及每行 `MMDD: N 个市场 / M 个 token，合计 PnL: ...`，未知归「到期日未知」）。
- `crates/trading-service/src/notify/message.rs::render_position_report`：标题格式 `## 仓位播报 ({user_name} - {exchange})`（其余交易所继续使用，渲染逻辑不改）。
- `report.rs` 现有 `send` / `post_markdown_chunked` 分段与失败降级、`with_polymarket_expiry_config` 测试注入（TTL/总预算）。

### 扩展

- `report_exchange_snapshot` 的 polymarket 分支：改为**只发标题 + 汇总段**，不调用 `render_position_report` / `render_item`（即不出现逐 token 的「方向/市场价/成本价/代币数量/盈亏金额/盈亏百分比」）。
- 新增/调整纯渲染 helper（例如 `render_polymarket_expiry_report(user_name, rows) -> String`，放在 `poly_expiry.rs` 或 `message.rs`；由 dev 按最小改动决定），输出：
  `## 仓位播报 ({name} - polymarket)\n\n**按到期日汇总（北京时间，PnL 单位 USDC）**\n...`
- 若 `rows.is_empty()`（异常/无有效 token，例如 snapshot.positions 非空但全被去重后无内容）——不发送空汇总（skip + debug/warn 日志），避免发出只有标题的消息；至少保持与现有「无持仓跳过」的语义一致。
- 仅未知到期日：仍正常渲染「到期日未知: ...」行并发送，不丢弃。

### 新建

- 无新模块/新依赖；仅测试与渲染 helper。

## 3. 调用链与影响面（CRG）

- `PositionReporter::run_once` → `report_all_accounts` → `report_exchange_snapshot`（当前 `report.rs:233-279`）
  - 取 `api.get_position_snapshot()`（`report.rs:252`）→ 对 polymarket 调 `poly_expiry_rows(&snapshot)`（`report.rs:264,282-310`）→ 现为 `render_position_report`（`report.rs:262`）+ `append_expiry_summary`（`report.rs:265`，`poly_expiry.rs:190-196`）。
- `render_expiry_summary` / `aggregate_expiry_positions` 保持不动（W6 测试 `poly_expiry::tests::*` 应全绿）。
- 不改：`report_local_positions`（ctp）、deribit/binance 的 ExchangeSnapshot 分支、`render_position_report` 实现、`alert_roi_below_threshold`（alert 1，不是定时播报）、`alert_positions_without_rule`（alert 2，W14 另做）。

## 4. 实施步骤（TDD）

1. 起新 worktree：`git fetch origin` 后从 `origin/main` 建 `feat/w13-poly-expiry-only`；本 worktree 无 CRG 图先 `code-review-graph build`，pull/commit 后 `update`。把本 plan 全文复制到 repo `docs/plans/2026-12-19-w13-poly-expiry-only.md`，提交 `docs: W13 实现plan [W13]`。
2. 先改/加测试（红）：
   - 更新 `report.rs` 的 `pm_broadcast_report_delivers_markdown`：断言含 `仓位播报`、`pm1`、`polymarket`、`按到期日汇总`、`到期日未知`；**断言不含**逐仓明细字段与 token id（`1075`、`盈亏金额`、`盈亏百分比`、`市场价`、`成本价`、`代币数量`、`方向`）。
   - 新增纯渲染/行空防御测试：已知到期日行 + 未知行；rows 为空时行为明确（跳过发送）。
   - 非 Polymarket 对照测试保持（逐字节不变，既有测试或新增）。
3. 实现：polymarket 分支跳过逐仓渲染，仅产出 header + `render_expiry_summary`；其他交易所原路径不动。按需调整/删除不再使用的 `append_expiry_summary`（注意 clippy 死代码，与相关测试一致）。
4. 全量验证（WSL）：`cargo fmt --all -- --check`；`cargo test --workspace --no-fail-fast`；`cargo clippy -p trading-service --lib --no-deps -- -D warnings`；`cargo clippy -p trading-exchange --lib --tests --no-deps -- -D warnings -A dead_code -A clippy::needless_question_mark -A clippy::needless_borrows_for_generic_args`；Windows `cargo-audit`（lock 未变则说明）。all-features 缺 libclang 单列。
5. ECC 链：`/ecc:plan`→`/ecc:tdd`→`/ecc:rust-build`（必要时）→`/ecc:rust-test`→`/ecc:rust-review`/`/ecc:code-review`→`/ecc:verify`；插件不可用则手工等价并在证据记原文。
6. 回写 repo plan「dev完成」+交付点（分支/commit/`git show --stat`/测试证据），同步 r2c 镜像；push 自有功能分支（先 fetch、落后 rebase、禁 force）。**不合流 main**。完成后交独立临时复审（HarnessCoach 离线），问题同分支修复；产出一份 r2c 报告回执组长（含脱敏输出样例）。

## 5. 验收口径

- Polymarket 突时播报：1 条消息，标题 `## 仓位播报 ({name} - polymarket)` + 按到期日汇总段；不出现任何逐 token 明细数字/方向/市场价/成本价/代币数量/盈亏金额/盈亏百分比/token id。
- 到期日未知仍单列；聚合口径与 W6 完全一致（不加新口径、不改缓存/Gamma 批量/降级）。
- 非 Polymarket（deribit/ctp）定时播报逐字节不变；告警仓位（ROI 告警 alert 1）不动。

## 6. 待确认/风险

- 无阻塞口径。实现细节（helper 命名/放置、rows 为空 skip 日志级别）由 dev 定，不影响验收。
- 旧 `append_expiry_summary` 若被移除，要同步更新 W6 既有单测引用或保留兼容测试；不得让 `poly_expiry` W6 回归测试变红。
- 不涉及真实企微；不把真实账户/fixture 数据写入分支。

## 7. dev完成与交付点（2026-12-19）

### 交付清单

- 分支：`feat/w13-poly-expiry-only`，从 `origin/main` @ `b8a693bd124e054cdb80543751e151552ad39681`（`b8a693b`）新建；`git fetch origin` 后确认基线最新。未合流 main、未开 PR、未改 wb/版本需求/zkprojects plan 镜像。
- 提交：
  - `447f779` `docs: W13 实现plan [W13]`
  - `672902d` `feat: W13 Polymarket 定时播报仅保留按到期日汇总 [W13]`
  - 本回写提交：`docs: W13 回写dev完成与交付点 [W13]`
- 实现范围：
  - `crates/trading-service/src/notify/report.rs::report_exchange_snapshot`：`polymarket` 分支在快照持仓非空时直接 `poly_expiry_rows` → `render_polymarket_expiry_report`；正文为空（`rows` 为空）时 `debug!` 记录并 `continue` 跳过发送；非 Polymarket 分支保持 `report_item_from_info` → `render_position_report` 原路径与发送标签不变。
  - `crates/trading-service/src/notify/poly_expiry.rs`：移除已不再使用的 `append_expiry_summary`（避免死代码）；新增 `render_polymarket_expiry_report(user_name, rows)`：`rows` 为空返回空串（供调用方跳过），否则输出 `## 仓位播报 ({user_name} - polymarket)` + 空行 + `render_expiry_summary(rows)`；`render_expiry_summary`、`aggregate_expiry_positions`、Gamma 缓存/批量/closed 回退/降级逻辑均未改动。
  - 未改告警 1（ROI 告警）、告警 2（未设置盯盘规则仓位，W14 另做）、本地持仓路径、`profile.rs`、其他交易所/其他分支；未新增依赖，`Cargo.lock` 无改动，未提交 `.code-review-graph/`、`.work/`，未改 `.gitignore`。
- 测试（TDD 红→绿）：
  - 红：更新 `pm_broadcast_report_delivers_markdown` 后运行 `cargo test -p trading-service --lib notify::report::tests::pm_broadcast_report_delivers_markdown -- --exact` 失败，原日志显示旧消息仍含 `**1075**`、`方向`、`市场价`、`成本价`、`代币数量`、`盈亏金额`、`盈亏百分比`（`panicked at crates/trading-service/src/notify/report.rs:1026:13: 不得出现逐仓明细字段 1075`）。
  - 绿：`pm_broadcast_report_delivers_markdown` 改为解析 mock sink 的 `markdown.content` 做整段精确相等断言（标题 + 汇总段 + 到期日未知，且不含 `1075`/方向/市场价/成本价/代币数量/盈亏金额/盈亏百分比）；新增 `poly_expiry` 纯渲染测试（已知+未知到期日精确整段、仅未知仍渲染、空 rows 返回空串）与 `report.rs` 非 Polymarket 逐字节对照测试（binance ExchangeSnapshot、CTP 本地仓位，均与旧逐仓明细整段精确相等且无汇总段）；W6 既有 `poly_expiry` 测试全部保留通过。
  - 定向：`cargo test -p trading-service --lib notify::` → `107 passed; 0 failed; 2 ignored`。
  - 全量（WSL）：`cargo fmt --all -- --check` exit 0；`cargo test --workspace --no-fail-fast` exit 0，36 个 test target 合计 `passed=1514 failed=0 ignored=4`。
- clippy（WSL）：
  - `cargo clippy -p trading-service --lib --no-deps -- -D warnings` exit 0（本单改动无新增告警；命令顺带编译依赖时仅见 `trading-exchange` 存量 dead_code 告警：`shares_from_cash`、`maker_address`、`ids`，非本单引入）。
  - `cargo clippy -p trading-exchange --lib --tests --no-deps -- -D warnings -A dead_code -A clippy::needless_question_mark -A clippy::needless_borrows_for_generic_args` exit 0。
- all-features 环境缺口：`cargo check --workspace --all-features` 在 `third_party/ctp2rs/ctp-dyn` build script 失败，原文：`thread 'main' panicked at third_party/ctp2rs/ctp-dyn/build.rs:205:23: couldn't find any valid shared libraries matching: ['libclang.so', 'libclang-*.so', 'libclang.so.*', 'libclang-*.so.*'], set the LIBCLANG_PATH environment variable`；为 WSL 缺 libclang，未进入本单代码。
- cargo-audit：Windows audit 按约束未因本单重跑；`Cargo.lock` 与基线逐字节无变化、未新增依赖，依赖面与基线一致。
- ECC：本 worker 会话无 `/ecc:*` 插件命令（可用 skills 列表不含 ECC），已手工执行等价步骤：plan 解读 → TDD 红/绿 → 全量 fmt/test/clippy → CRG 影响面自查。CRG 在 worktree 无图，先 `code-review-graph build`（316 files / 7978 nodes / 80624 edges），提交后 `code-review-graph update`（6 files updated）；用 `semantic_search_nodes_tool` 定位、`query_graph_tool callers_of` 确认 `append_expiry_summary` 仅被 report/test 引用，`get_impact_radius_tool`（changed 2 files）仅见 `crates/trading-service/src/lib.rs` 受影响。

### `git show --stat 672902d`

```text
 crates/trading-service/src/notify/poly_expiry.rs |  91 +++++---
 crates/trading-service/src/notify/report.rs      | 270 +++++++++++++++++++++--
 2 files changed, 317 insertions(+), 44 deletions(-)
```

### 脱敏输出样例

以下均来自本地 mock webhook 单测 fixture（非真实账户/非真实企微发送）：

`pm_broadcast_report_delivers_markdown` 实际消息正文（stub 无 condition，归到期日未知）：

```text
## 仓位播报 (pm1 - polymarket)

**按到期日汇总（北京时间，PnL 单位 USDC）**
到期日未知: 市场数未知 / 1 个 token，合计 PnL: <font color="info">7.000000</font>（1 个 token 缺 condition，未计入市场数）
```

纯渲染 fixture（已知到期日 + 未知/缺 condition）示意：

```text
## 仓位播报 (pm1 - polymarket)

**按到期日汇总（北京时间，PnL 单位 USDC）**
1218: 1 个市场 / 2 个 token，合计 PnL: <font color="info">1.000000</font>
到期日未知: 可识别 1 个市场（总市场数未知） / 2 个 token，合计 PnL: <font color="info">5.000000</font>（1 个 token 缺 condition，未计入市场数）
```

单条消息不含 token id/方向/市场价/成本价/代币数量/盈亏金额/盈亏百分比；非 Polymarket 样例以 `non_pm_exchange_snapshot_broadcast_is_byte_for_byte_unchanged`、`non_pm_local_positions_broadcast_is_byte_for_byte_unchanged` 的整段精确相等断言为准。

### 剩余事项

- 本回写提交后执行 fetch + push 自有分支 `feat/w13-poly-expiry-only`（禁 force）。
- 独立临时复审待安排；如复审提出问题，在同一分支修复并复跑全量验证。
