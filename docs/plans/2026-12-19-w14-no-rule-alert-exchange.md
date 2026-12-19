# W14「未设置盯盘规则仓位」告警仅 deribit、ctp — 实现 plan

- 日期：2026-12-19
- 需求：pr3f **W14**（item 97，主人 2026-12-19）
- 代码库：`trading_service_rust`（`D:\wsl_cache\workspace\trading_service_rust`）
- 基线：`origin/main` @ `b8a693b`；功能分支 `feat/w14-no-rule-alert-exchange`（从最新 origin/main 新建；W13 串行在前，W14 独立分支不依赖 W13 改动）
- CRG：主仓图谱已增量更新至 `b8a693b`；定位结果如下。
- 约束：mock/单测；不真实发企微；不下单、不改实盘/配置、不读 key；不合并 main；不改 wb/版本需求。

## 1. 需求

主人 2026-12-19：「未设置盯盘规则仓位(账户 - 交易所)」告警（Image4）**只播报 deribit、ctp**；polymarket 等其他交易所一律不再播报。告警仓位（ROI 告警，alert 1）和定时播报 C 不改。

## 2. 复用 / 扩展 / 新建

### 复用

- `crates/trading-service/src/notify/report.rs::run_once → alert_positions_without_rule`（`report.rs:361-388`）。
- `report.rs::no_rule_alert_groups`（`report.rs:116-138`）：当前按 `profiles.get(&p.exchange).alert_threshold.is_some()` 决定参与；仍按 active risk 规则覆盖（`RuleCoverage`）跳过、同账户同交易所同 instrument 去重、`AlertGroups` 分组（`(account_id, exchange)`）。
- `message.rs::render_no_rule_positions` 与 `NoRuleItem` 渲染不变（标题/行格式不改）。
- `profile.rs`：`NotifyProfiles::from_config` 登记 `deribit`/`ctp`/`polymarket` 档（polymarket 复用 `deribit_roi` 阈值）；**不改 profile 配置**。

### 扩展

- `no_rule_alert_groups` 增加交易所白名单：仅 `p.exchange == "deribit" || p.exchange == "ctp"` 参与；其余（`polymarket`、`binance`、`ctp-leg`、未登记等）直接跳过。
- 保留原 `alert_threshold.is_none()` 跳过条件（deribit/ctp 档案若未登记阈值仍不参与）与覆盖/去重逻辑不变。
- 文档注释同步写清「仅 deribit/ctp」。

### 新建

- 无新模块/依赖；只加常量/helper 与测试。

## 3. 调用链与影响面（CRG）

- 告警 2：`PositionReporter::run_once` → `alert_positions_without_rule`（`report.rs:361`）→ `no_rule_alert_groups(&active, &coverage, &self.hub.profiles)`（`report.rs:371`）→ `render_no_rule_positions` → `send`。
- 不改：`roi_alert_groups` / `alert_roi_below_threshold`（告警 1）；`report_all_accounts` / `report_exchange_snapshot` / `report_local_positions`（定时播报 C，W13 独立分支另做）；`rule_coverage` / `RuleCoverage` 覆盖语义；通知其他渠道。
- `profile.rs` 的 polymarket 档案阈值不改（alert 1 ROI 告警仍用它）。

## 4. 实施步骤（TDD）

1. 起新 worktree：`git fetch origin` 后从 `origin/main` 建 `feat/w14-no-rule-alert-exchange`；本 worktree 无 CRG 图先 build，pull/commit 后 update。复制本 plan 到 repo `docs/plans/2026-12-19-w14-no-rule-alert-exchange.md`，提交 `docs: W14 实现plan [W14]`。
2. 先改/加测试（红）：
   - 现有 `no_rule_alert_groups_filters_by_alert_profile_and_dedups_instrument`：新增 polymarket 未覆盖仓位（polymarket 档案有阈值，老逻辑会参与）→ 修复后不得出现在 groups。
   - 新增/补充：deribit、ctp 未设 risk 规则仍播报（覆盖有无、阈值有无回归）；`ctp-leg`、未登记 `binance`、`polymarket` 不播报；同账户同交易所同标的去重仍为 1 条；已覆盖（position_id/instrument）仍跳过。
   - `pm_roi_alert_uses_registered_exchange_label`：polymarket 的 ROI 告警（告警 1）仍播报；原「未设置盯盘规则仓位也应登记生效」断言改为**不得出现** polymarket 的 alert 2；相应调整 `wait_frames` 计数。
   - 告警 1 回归：现有 `roi_alert_groups_*` 测试保持绿（不改实现）。
3. 实现：`no_rule_alert_groups` 仅允许 `deribit`/`ctp`；注释更新。`alert_positions_without_rule` 如需常量/判定可抽小函数。
4. 全量验证（WSL）：同 W13 口径（fmt、`cargo test --workspace --no-fail-fast`、service/exchange clippy 两口径、lock/audit、all-features 缺 libclang 单列）。
5. ECC 链同 W13（手工等价则记原文）；回写 repo plan dev完成+交付点并同步 r2c 镜像；push 自有分支（fetch 后、禁 force），独立临时复审（标「审查通过·临时」），r2c 报告回执组长。

## 5. 验收口径

- alert 2 只对 `deribit`、`ctp` 输出；polymarket/ctp-leg/其他不输出（即便未设 risk 规则、档案有阈值）。
- deribit/ctp 原有语义/标题/行格式不变；告警 1（ROI 告警）与定时播报 C 不受本单影响（W13 另做）。

## 6. 待确认/风险

- 「ctp-leg 不在内」按精准字符串 `ctp` 判定；若仓位 exchange 存在大小写/别名（如 `CTP`），按现有仓位模型原样比较，不自行扩展别名。
- 不涉及真实企微；测试只用构造仓位/profile。

## 7. dev完成与交付点（2026-12-19）

- 状态：dev完成（TDD 红→绿，测试/fmt/clippy 均通过）。
- 分支：`feat/w14-no-rule-alert-exchange`（从 `origin/main` @ `b8a693b` 新建，不依赖 W13）。
- 实现要点：`crates/trading-service/src/notify/report.rs` 新增 `in_no_rule_alert_scope`，`no_rule_alert_groups` 仅允许精准字符串 `deribit`/`ctp`，其余交易所（`polymarket`、`binance`、`ctp-leg`、未登记等）跳过；保留 `alert_threshold.is_some()` 门槛、active risk 规则覆盖跳过（`position_id` 优先/instrument 兜底）、同账户同交易所同 instrument 去重、分组键与渲染不变；注释同步更新。未改 `roi_alert_groups`/`alert_roi_below_threshold`、定时播报 C、`render_no_rule_positions` 文案、`profile.rs` 阈值、其他分支与依赖。
- 测试 TDD：新增 `no_rule_alert_groups_only_deribit_and_ctp_participate`，扩展 `no_rule_alert_groups_filters_by_alert_profile_and_dedups_instrument`（加入 polymarket、ctp-leg），调整 `pm_roi_alert_uses_registered_exchange_label`（polymarket ROI 告警仍出现，不再出现「未设置盯盘规则仓位」，帧数断言为 2）。红阶段定向 `notify::report::tests`：17 passed / 3 failed（3 个新/改断言失败）；绿阶段：20 passed / 0 failed。
- 提交：
  - `e5d5149aa9b06bd50e39b96463b7952c1c9fbdf6` `docs: W14 实现plan [W14]`
  - `36c333231c03ad1d60cae0f7a9344ec3e83a7343` `fix: 未设置盯盘规则仓位告警仅限 deribit/ctp [W14]`
  - 回写本节的提交：`docs: W14 回写dev完成与交付点 [W14]`
- `git show --stat 36c3332`：

```text
commit 36c333231c03ad1d60cae0f7a9344ec3e83a7343
Author: qiupengwu <qpwemail@163.com>
Date:   Sat Dec 19 13:13:14 2026 +0800

    fix: 未设置盯盘规则仓位告警仅限 deribit/ctp [W14]

 crates/trading-service/src/notify/report.rs | 57 ++++++++++++++++++++++-------
 1 file changed, 44 insertions(+), 13 deletions(-)
```

- 验证（WSL）：
  - `cargo fmt --all -- --check`：exit 0。
  - `cargo test --workspace --no-fail-fast`：exit 0，汇总 `passed=1511 failed=0 ignored=4`。
  - `cargo clippy -p trading-service --lib --no-deps -- -D warnings`：exit 0。
  - `cargo clippy -p trading-exchange --lib --tests --no-deps -- -D warnings -A dead_code -A clippy::needless_question_mark -A clippy::needless_borrows_for_generic_args`：exit 0。
  - 全特性环境缺口（单列）：`cargo check -p trading-service --all-features` exit 101，在 `ctp2rs` build script 阶段失败，未进入本单代码；原文：`couldn't find any valid shared libraries matching: ['libclang.so', 'libclang-*.so', 'libclang.so.*', 'libclang-*.so.*'], set the LIBCLANG_PATH environment variable to a path where one of these files can be found (invalid: [])`（`third_party/ctp2rs/ctp-dyn/build.rs:205`）。
  - 依赖/audit：未改 `Cargo.lock`、未新增依赖，Windows cargo-audit 无需复跑（无 lock 变化说明）。
  - CRG：本 worktree build 成功（316 files / 7978 nodes / 80624 edges），提交后增量 update 成功（`built_at_sha=36c3332`，`head_matches_build=true`）。
  - ECC：本会话可用技能列表无 ECC 插件（未加载），已按手工等价执行 TDD 红绿与 CRG 影响检查，未伪称 ECC 执行通过。
- 脱敏说明：未读取/打印/提交 key、凭证、`.env`；未真实发送企微（仅本地 mock webhook 与纯函数单测）；未下单、未改实盘配置；`.code-review-graph/`、`.work/` 未提交。
- 其余：未动 wb/版本需求/zkprojects 的 plan 镜像；未开 PR、未合流 main；push 自有分支（fetch 后普通 push，禁 force）。
