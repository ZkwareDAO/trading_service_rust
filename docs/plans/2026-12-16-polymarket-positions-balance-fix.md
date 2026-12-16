# Polymarket 仓位与余额读取修复 [W34] 实现计划

**Goal:** 修复 `POST /api/v1/exchange/positions` 与 `POST /api/v1/exchange/balance` 无法读取 Polymarket 仓位/余额的问题：查询入口在缺省产品下按交易所取默认产品（Polymarket=spot），并为 `PolymarketUser` 实现基于 CLOB L2 `GET /balance-allowance` 的 `get_balance()`。

**Scope:** 只改查询产品路由与余额实现；不碰下单/撤单/错误分桶/持仓翻页守卫；不新增依赖、不改 `Cargo.lock`；不 push。

## 头部判定（Research & Reuse）

- **复用/扩展/新建**：**复用 + 小扩展**。复用既有 `VenueProvider` 路由抽象、`ExchangeRegistry` 连接入口、`PolymarketUser::signed()` L2 签名链、`mapping.rs` 纯解析层、`BalanceInfo`/`exchange_balance.rs` DTO 出口与现有 mock server 测试模式；仅扩展一个 provider 缺省产品方法，并新建 `PolymarketUser::get_balance()`（同 Hyperliquid `map_clearinghouse_balance` / `get_balance` 先例）。不新建交易所分支机制，不在 service 层硬编码 `"polymarket"` 特判。
- **根因（两条）**：
  1. **查询入口缺省产品与 Polymarket 产品形状冲突**：`exchange_positions.rs:39` 与 `exchange_balance.rs:39` 都把请求缺省的 `instrument_type` 强制为 `futures`；`PolymarketProvider::build_api`（`provider.rs`）只接受 `spot`，因此两接口在请求未显式传 `instrument_type=spot` 时在 `connect()` 阶段即以「polymarket 仅支持 outcome token 份额（instrument_type=spot），收到 `futures`」失败（HTTP 50001）。这就是「读不到仓位 / 读不到余额」共同的入口级根因。
  2. **`PolymarketUser` 缺失 `get_balance()` 覆盖**：`ExchangeApi::get_balance` 默认实现（`api.rs:380`）显式 `bail!("{} 不支持账户余额查询")`；即使入口改用 `spot` 连上，余额仍必然失败。
- **数据层核对结论（不改）**：对照 `poly-deribit-carry/live-sdk/node_modules/@polymarket/client`（v0.23.0）源码与公开 data-api 只读实测：
  - 端点：`data-api.polymarket.com/v2/positions`（与 `venue.rs:456` 一致；v1 `/positions` 已 410 退役）；
  - 参数：`user` / `limit` / `cursor`（SDK `actions/portfolio.ts::listPositions` 经 `toDataSearchParams` 发同三键；缺省 `pageSize` 上限 1000，`limit=500` 实测 200）；
  - 翻页：信封 `{data, pagination:{limit,offset,has_more,next_cursor}}`，`next_cursor` 为 null 表示末页（`mapping.rs::next_cursor` 与 `parse_positions_body` 与 SDK `dataPageSchema` 一致；实测游标翻页无重叠）；
  - 字段：`token_id`/`current_size`/`avg_price`/`entry_cost_usdc`/`current_price`/`current_value`/`unrealized_pnl` 蛇形字段与 `mapping.rs::map_position` 一致（对 SDK 示例钱包实测 62 条持仓字段全命中）。
  - 余额口径：SDK `actions/account.ts::fetchBalanceAllowance` 发 `GET /balance-allowance`，query 经 `snakeCase()` 变换为 `asset_type=COLLATERAL`、`signature_type=<walletType 数字>`（可选 `token_id`）；响应 `BalanceAllowanceResponseSchema = { allowances: Record<address,string>, balance: string }`，`balance` 是 6 位小数基础单位整数字符串；SDK `E6BigIntStringToDecimalStringSchema` 以 `BigInt/1_000_000` 转 Decimal。`signed()` 的 L2 HMAC 只签 path（不含 query），与本仓既有 `/data/orders` 口径一致，复用即可。
- **与 W30/W31（审计 B1/H1）的关系：三件互不重叠，均为独立根因**：
  - **W30（B1 + D4）**：`signed()` 对 429/5xx/网络错的 Rejected/Indeterminate 分桶与撤单/查询错误文案。本单只复用 `signed()`，不修改其状态分桶与文案；余额失败报错文案仍沿用 `signed()` 既有前缀（属 W30/D4 范围，不在此顺手改）。
  - **W31（H1）**：`get_positions` 翻页 `next==cursor` 自环断环 + 出口按 token_id 去重。本单不修改 `get_positions` 翻页/去重逻辑；修好缺省产品后 H1 风险仍在，**不覆盖、不顺带吸收**，保持独立单（如需修复另开单；当前分支基线 `2910977` 未合入 W30/W31/W33）。
  - **W33（结构化错误分类）**：不涉及。

## Patterns to Mirror

| 类别 | 来源 | 模式 |
| --- | --- | --- |
| 交易所缺省产品 | `crates/trading-service/src/notify/report.rs:225-230` | 播报侧已有按所枚举 `["spot"]` 先例；本单把该知识上收到 provider/registry，避免在 API handler 再写 `if exchange == "polymarket"` 特判 |
| 余额解析/出口 | `crates/trading-exchange/src/hyperliquid/venue.rs:135-148,455` | 映射为 `BalanceInfo` 纯函数 + `get_balance` 返回 `vec![info]` |
| L2 签名调用 | `crates/trading-exchange/src/polymarket/venue.rs:400-441` | 复用 `signed(method, path, query, body)`，401 清缓存、非 2xx 上抛 |
| 路由扩展 | `crates/trading-exchange/src/provider.rs:164,209` / `registry.rs:160` | `VenueProvider` 默认实现 + 具体 provider 覆盖；`ExchangeRegistry` 转发 |
| 测试 | `crates/trading-exchange/src/polymarket/venue.rs` `rest_tests` / `crates/trading-service/src/service.rs:2720` | 127.0.0.1 mock server + 测试私钥 fixture（复用官方公开测试私钥，无真实凭证） |

## 改动文件

| 文件 | 动作 | 原因 |
| --- | --- | --- |
| `crates/trading-exchange/src/provider.rs` | UPDATE | `VenueProvider` 增 `default_instrument_type(&self) -> &'static str`，默认 `"futures"`（保持既有契约） |
| `crates/trading-exchange/src/polymarket/provider.rs` | UPDATE | `PolymarketProvider` 覆盖返回 `"spot"` + 单测 |
| `crates/trading-exchange/src/registry.rs` | UPDATE | 暴露 `ExchangeRegistry::default_instrument_type(&str) -> &'static str`（命中 provider 取其值，未注册回退 futures） |
| `crates/trading-service/src/api/handlers/exchange_positions.rs` | UPDATE | 缺省 `instrument_type` 改取 `state.exchanges.default_instrument_type(&req.exchange)` |
| `crates/trading-service/src/api/handlers/exchange_balance.rs` | UPDATE | 同上（与 positions 同口径） |
| `crates/trading-exchange/src/polymarket/mapping.rs` | UPDATE | 新增 `map_balance_allowance(&Value) -> Result<BalanceInfo>`：校验 `balance` 为数字基础单位串，÷1_000_000 转 USDC Decimal；缺失/非法显式报错 |
| `crates/trading-exchange/src/polymarket/venue.rs` | UPDATE | `PolymarketUser::get_balance()`：L2 签名 `GET /balance-allowance?asset_type=COLLATERAL&signature_type=..` → `map_balance_allowance`；mock server 测试（路径/query 键/五头/数值解析） |
| `docs/接口文档.md` | 可选 UPDATE | 注明缺省 futures 仅对默认所；spot-only 所（Polymarket）自动取 spot（视审查需要） |

## Tasks

### Task 1: 缺省产品按 VenueProvider 解析（先红后绿）

- [ ] **Step 1 红**：在 `provider.rs` / handler 测试模块先写失败用例：
  - `PolymarketProvider::default_instrument_type() == "spot"`，`ExchangeRegistry::default_instrument_type("polymarket") == "spot"`、`binance == "futures"`、未注册 == `"futures"`；
  - handler 端到端（mock venue 指向 127.0.0.1）：`POST /api/v1/exchange/positions` 与 `POST /api/v1/exchange/balance` 对 polymarket 账户不传 `instrument_type` 时分别返回 200 与正确数据（当前应因 connect futures 失败返回 50001）。
- [ ] **Step 2**：运行新用例确认红（保留原始失败输出）。
- [ ] **Step 3 实现**：加 trait 方法/registry 转发/两个 handler 取值；保持 Deribit/Binance/Hyperliquid+xili 缺省 futures 行为不变（既有 `omitted_instrument_type_defaults_to_futures_before_connect` 仍须绿）。
- [ ] **Step 4**：重跑确认绿；新增/既有 handler 测试全绿。

### Task 2: `PolymarketUser::get_balance` + 余额解析（先红后绿）

- [ ] **Step 1 红**：先写失败用例：
  - `mapping::map_balance_allowance`：`{"balance":"1234567","allowances":{}}` → `currency=USDC`、equity=available=1.234567、可选项 None；缺字段/非数字/负数报错；
  - `PolymarketUser::get_balance` mock：请求为 `GET /balance-allowance` 且 query 含 `asset_type=COLLATERAL`、`signature_type=0`，带 L2 五头（POLY_ADDRESS/SIGNATURE/TIMESTAMP/API_KEY/PASSPHRASE），返回 USDC BalanceInfo；401/缺字段需报错。
- [ ] **Step 2**：运行确认红（`get_balance` 走默认实现报「不支持账户余额查询」，`map_balance_allowance` 未定义/失败）。
- [ ] **Step 3 实现**：`mapping::map_balance_allowance` + `venue.rs::get_balance`；错误显式（不返回 0 余额冒充空账户，对齐接口文档失败语义）。
- [ ] **Step 4**：重跑确认绿。

### Task 3: 构建/测试/审查/收尾

- [ ] `cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`（如存量告警不影响本单需如实记录）、`cargo test -p trading-exchange --lib`、`cargo test -p trading-service --lib`、`cargo test --workspace`。
- [ ] `git diff --exit-code -- Cargo.lock` 验证零依赖变更；`cargo-audit` 未安装，在完工报告说明并以 `Cargo.lock` 零 diff 作为替代说明。
- [ ] `/ecc:rust-review`（通用 code-review 视角）+ 零密钥泄漏扫描（`git diff`/新增文本无 key/secret/private key）；`/ecc:verify` 逐条核对验收项。
- [ ] 本地 commit（格式 `fix: ... [W34]`），不 push；回写本 plan「dev完成」与交付点，两个本地库各 commit（主本 + r2c 镜像）。

## Validation

```bash
# WSL 内执行
cd /home/zkware/workspace/trading_service_rust
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p trading-exchange --lib polymarket
cargo test -p trading-exchange --lib
cargo test -p trading-service --lib exchange
cargo test --workspace
git diff --exit-code -- Cargo.lock
```

## Risks

| 风险 | 可能性 | 缓解 |
| --- | --- | --- |
| 影响其他所缺省产品行为（尤其 Deribit 缺省 futures 既有测试） | 中 | provider 默认仍 `"futures"`，仅 Polymarket 覆盖为 `"spot"`；保留并跑既有 handler 测试 |
| `balance-allowance` 基础单位口径误判 | 低 | 以 SDK `E6BigIntStringToDecimalStringSchema`（1_000_000）与 `auth::amount_to_micro` 同源；单测钉死 1_234_567 → 1.234567 |
| 错误文案沿用 `signed()` 的「拒绝下单」前缀（D4/W30 范围） | 低 | 不在本单顺手改，避免与 W30/W33 冲突；在完成报告注明 |
| H1 翻页自环/去重未修，修好入口后仍存在 | 中 | 明示与 W31 独立、未覆盖；当前分支基线未合 W31，若需修复另开单 |
| 泄露真实凭证 | 低 | 全部测试走 127.0.0.1 mock + 官方公开测试私钥 fixture；不读取/复制任何 config/key 文件 |

## 状态段

- 2026-12-16 创建（开发-hk W34），待实施。
