# W35 Polymarket 审查 Minor 小修（M1/M2/M4/M5/M6）实现计划

**Goal:** 收口 W34 审查报告中的 5 项 Minor（M1 请求字段注释、M2 mapping 模块注释、M4 `available` 与 allowances 口径核对、M5 registry 缺省产品直测 + Deribit futures 守卫加强、M6 `signature_type=1` 与余额 401 清缓存用例）；**不做 M3**（余额失败沿用 `signed()`「拒绝下单」文案归 W33/D4 面）。

**Scope:** 仅改动注释与测试（M4 按组长裁定方案 a 收口：保持 `equity=available=balance` 不变，在 `map_balance_allowance` 注释写清 available 不含各 spender allowance、为账户级抵押余额，allowance 校验留给下单前置/交易端）；不做 M3；不改下单/撤单/错误分桶/翻页逻辑；不新增依赖、不改 `Cargo.lock`；不 push。

**基线：** 分支 `fix/w35-polymarket-review-minors`，基线 `origin/feature/ctp-gateway@72a7f2a`（已合入 W34）。

## 头部判定（Research & Reuse）

- **复用/扩展/新建**：**仅复用 + 补测试/注释**，不新增生产逻辑。复用既有 `VenueProvider::default_instrument_type` / `ExchangeRegistry::default_instrument_type`（W34 已落地）、`exchange_balance.rs` 现有 Deribit/Polymarket 端到端测试与 `app_with_accounts` / `app_with_accounts_and_venue`、`polymarket/venue.rs` 的 `rest_tests::mock_server` / `user_at` / `derive_ok`。
- **M1 现状：** `crates/trading-service/src/api/handlers/exchange_balance.rs:17` 请求字段注释仍写「缺省 futures，与 positions 同口径」，与 W34 后行为（`default_instrument_type` 按 provider 取，Polymarket=`spot`）不一致。只改注释，不改逻辑。
- **M2 现状：** `crates/trading-exchange/src/polymarket/mapping.rs:3` 模块头写「覆盖三处」（REST 查单、WS 订单帧、公开持仓），W34 已新增第四处 `map_balance_allowance`（`/balance-allowance`）。更新为四处。
- **M4 SDK 语义核对结论（只读核对 `poly-deribit-carry/live-sdk/node_modules/@polymarket`）：**
  - `@polymarket/bindings/dist/clob/index.d.ts:904-908`：`BalanceAllowanceResponseSchema = { allowances: Record<EvmAddress, string→bigint>, balance: string→BaseUnits }`；`allowances` 键为 spender 合约地址（EVM 地址），值为基础单位整数字符串；`balance` 同为 6 位小数基础单位串（`E6BigIntStringToDecimalStringSchema` 除以 `1_000_000`）。
  - `@polymarket/client/src/actions/account.ts::fetchBalanceAllowance`：`GET /balance-allowance`，query 经 `snakeCase()` 发 `asset_type`、可选 `token_id`、`signature_type`（由 `walletType` 映射）。
  - `@polymarket/client/src/actions/orders/allowance.ts::resolveCurrentAllowance` / `resolveAllowanceAmount`：`Object.entries(allowances).find(([key]) => isSameEvmAddress(key, spenderAddress))?.[1] ?? 0n`——按键名匹配**单个** spender 地址，缺键按 `0n` 处理。
  - `@polymarket/client/src/actions/orders/trade.ts::ensureOrderApproval` + `orders/context.ts::resolveOrderExchangeAddress`：BUY 单按每笔订单所属市场解析 exchange 合约地址（标准 `standardExchange`、负风险 `negRiskExchange`、V2 `exchangeV3`）后查该 spender 的 USDC allowance，与 `order.makerAmount` 比较。
  - **判定：口径存在歧义，不在本单改动代码。** 本仓 `PolymarketUser::get_balance()` 是账户级接口，无标的/市场参数，但本仓存在三个可能的交易所合约地址（`rules.rs`：CTF 标准 `0xE111180000d2663C0091e4f400237545B87B996B`、CTF 负风险 `0xe2222d279d744050d28e00520010520000310F59`、V2 `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`），且响应 `allowances` 为空对象时语义（无授权 vs 未上报）未在 SDK 中定义。`min(balance, max_allowance)` 与「取特定合约 allowance」都不是 SDK 的账户级语义；初判需组长确认口径（已由组长裁定按方案 a 收口，见下条）。
  - **组长裁定（方案 a）**：现有 `map_balance_allowance` 保持 `equity = available = balance` 不变；在注释写清 `available` 不含各 spender allowance，为账户级抵押余额；allowance 校验留给下单前置/交易端。
- **M5 现状：** `registry.rs` 仅有 connect/路由类测试，未直测 `default_instrument_type`；`exchange_balance.rs::omitted_instrument_type_defaults_to_futures_before_connect` 只断言含「仅支持期权」，若 provider 默认误改为 spot，Deribit 仍报该文案，测试不会挂。补 registry 直测（polymarket=spot / 其他=futures / 未注册=futures，可加真实 `PolymarketProvider` 经 registry 断言）并加强 Deribit 断言含「收到 `futures`」。
- **M6 现状：** `venue.rs` 余额用例只覆盖 EOA（`signature_type=0`）与 200 成功路径；补 1 个 proxy（`signature_type=1`）查询断言 + 1 个余额 401 用例（报错含 401/缓存已清除，且 `l2` 缓存被清空、下一次 `creds(false)` 重新派生）。
- **M3 不做：** 共享 `signed()` 非 2xx 文案「polymarket 拒绝下单」属 W30/D4 面，本单不触碰。

## Patterns to Mirror

| 类别 | 来源 | 模式 |
| --- | --- | --- |
| registry 直测 | `crates/trading-exchange/src/registry.rs:294+` | `FakeProvider` 桩 + `registry_of(vec![...])` 断言路由/能力，纯内存不联网 |
| provider 真实注册断言 | `crates/trading-exchange/src/polymarket/provider.rs::registry_routes_polymarket` | 用真实 `PolymarketProvider::new(deps())` 组 `ExchangeRegistry` 断言 `is_supported/connect` |
| handler 端到端 | `crates/trading-service/src/api/handlers/exchange_balance.rs:129-160` | Deribit 合成凭证，不传 `instrument_type` 触发 connect 阶段错误 |
| 余额 mock 测试 | `crates/trading-exchange/src/polymarket/venue.rs::rest_tests::get_balance_reads_collateral_allowance_with_l2` | `mock_server` 路由表 + `user_at` + 记录请求 path/headers + HMAC 复算 |
| proxy 测试 | `venue.rs:985 proxy_maker_maps_to_signature_type1` | maker 填与 signer 不同钱包地址 → `signature_type=1` |

## 改动文件

| 文件 | 动作 | 原因 |
| --- | --- | --- |
| `crates/trading-service/src/api/handlers/exchange_balance.rs` | UPDATE | M1 请求字段注释改为「缺省按 provider 默认（Polymarket=spot）」；M5 Deribit 守卫断言补「收到 `futures`」 |
| `crates/trading-exchange/src/polymarket/mapping.rs` | UPDATE | M2 模块注释「覆盖三处」→ 四处（含 `/balance-allowance` 余额映射）；M4 补 `map_balance_allowance` 注释口径（计算逻辑不动） |
| `crates/trading-exchange/src/registry.rs` | UPDATE | M5 新增 `default_instrument_type` 直测（FakeProvider 支持覆盖默认值） |
| `crates/trading-exchange/src/polymarket/provider.rs` | UPDATE（测试） | M5 在既有 `registry_routes_polymarket` 补真实 provider 经 registry 的 `default_instrument_type("polymarket") == "spot"` 断言（如需要） |
| `crates/trading-exchange/src/polymarket/venue.rs` | UPDATE（测试） | M6 新增 proxy `signature_type=1` 余额查询用例 + 余额 401 清缓存/报错用例 |
| `docs/plans/2026-12-16-w35-polymarket-review-minors.md` | NEW | 本实现 plan 主本 |
| `zktrader1.0/pr3e/r2c/2026-12-16/Polymarket审查Minor小修-实现plan-2026-12-16.md` | NEW | 本实现 plan r2c 镜像（zkprojects 本地 commit，不 push） |

## Tasks

### Task 1: M1 / M2 注释修正

- [x] **Step 1**：`exchange_balance.rs:17` 注释改为「适配器产品选择；缺省按 provider 默认（Polymarket=spot），与 `POST /api/v1/exchange/positions` 同口径。」
- [x] **Step 2**：`mapping.rs:1-11` 模块头更新为「覆盖四处」并列入 `/balance-allowance` 余额映射。
- [x] **Step 3**：核对注释与实现一致（`grep` / 复审），不改逻辑。

### Task 2: M5 registry 直测 + Deribit futures 守卫加强（先写用例）

- [x] **Step 1**：`registry.rs` 测试用 `FakeProvider` 增加可选 `default_instrument_type` 覆盖字段（测试桩），新增用例：
  - 有 provider 覆盖 `"spot"` 的 `polymarket` → `"spot"`；
  - 普通 provider（traits 默认 `"futures"`）→ `"futures"`；
  - 未注册所（含大小写不一致）→ `"futures"`。
- [x] **Step 2**：`polymarket/provider.rs::registry_routes_polymarket` 补 `assert_eq!(reg.default_instrument_type("polymarket"), "spot")`（真实 provider 经 registry）。
- [x] **Step 3**：`exchange_balance.rs::omitted_instrument_type_defaults_to_futures_before_connect` 断言补充：错误消息包含 `收到 \`futures\``（同时保留「仅支持期权」断言）。
- [x] **Step 4**：在改动生产代码前运行新增/加强用例，记录输出（若红则定位修复；若既有行为已满足，如实记录为回归锁定用例）。

### Task 3: M6 proxy `signature_type=1` + 余额 401 用例（先写用例）

- [x] **Step 1**：`venue.rs` 测试模块（`rest_tests`）抽取/新增 `user_at_with_maker(base, maker)`；新增 `get_balance_uses_signature_type1_for_proxy_wallet`：
  - maker 使用非 signer 代理钱包地址（复用既有 proxy 用例地址），断言 `u.signature_type == 1`；
  - `get_balance()` 200 返回 USDC 余额，请求 path 含 `asset_type=COLLATERAL` 与 `signature_type=1`，不含 `signature_type=0`。
- [x] **Step 2**：新增 `get_balance_401_clears_l2_cache_and_errors`：
  - mock `/auth/derive-api-key` 200、`/balance-allowance` 401；
  - 先 `u.creds(false)` 预置缓存（`l2.is_some()`），`get_balance()` 返回 Err，错误含 `401` / 鉴权失败 / 缓存已清除；
  - 断言 `u.l2` 缓存已清空（`is_none()`），再次 `u.creds(false)` 会重新调用 `/auth/derive-api-key`（derive 请求计数 2）。
- [x] **Step 3**：先运行确认用例行为并记录（红则修复；既有 W34 实现已覆盖则记录为回归锁定）。
- [x] **Step 4**：全绿后 `cargo fmt` 格式化。

### Task 4: M4 只读核对与组长裁定收口（方案 a）

- [x] **Step 1**：只读核对 SDK `BalanceAllowanceResponse` / `allowances` / `resolveCurrentAllowance` / `ensureOrderApproval` 与字段结构（结论见「头部判定」）。
- [x] **Step 2**：判定口径存在歧义（账户级 `get_balance` 无标的上下文、三个可能 exchange 合约、空 `allowances` 语义未定义），**不改生产代码**，初判需组长确认口径（后由组长裁定按方案 a 收口）。
- [x] **Step 3（组长裁定方案 a）**：保持 `equity = available = balance` 不变；在 `map_balance_allowance` 注释写清「`available` 不含各 spender allowance，账户级抵押余额；allowance 校验留给下单前置/交易端」；不改余额计算逻辑。

### Task 5: 构建 / 测试 / 审查 / 收尾

- [x] `cargo test -p trading-exchange --lib`、`cargo test -p trading-service --lib`、`cargo test --workspace`（含 e2e/api）。
- [x] `cargo fmt --all --check`、`cargo clippy --workspace --all-targets`、`git diff --exit-code -- Cargo.lock`。
- [x] `/ecc:rust-review`（自审）+ `/ecc:verify` 逐条验收；零密钥泄漏扫描。
- [x] 流水 ledger 写 `.work/w35-ledger.md`。
- [x] 本地 commit（`fix: ... [W35]` / `docs: ... [W35]`），不 push；回写本 plan 与 r2c 镜像「dev完成」+ 交付点，两库各本地 commit。

## Validation

```bash
# WSL 内执行
cd /home/zkware/workspace/trading_service_rust-merge
cargo fmt --all --check
cargo clippy --workspace --all-targets
cargo test -p trading-exchange --lib default_instrument_type
cargo test -p trading-exchange --lib get_balance
cargo test -p trading-service --lib omitted_instrument_type_defaults_to_futures_before_connect
cargo test -p trading-exchange --lib
cargo test -p trading-service --lib
cargo test --workspace
git diff --exit-code -- Cargo.lock
```

## Risks

| 风险 | 可能性 | 缓解 |
| --- | --- | --- |
| M4 口径误判（把 allowance 当成可交易资金） | 低 | 按组长裁定方案 a：保持 `available=balance`，在 mapping 注释与 plan 写清账户级抵押余额口径、allowance 校验归下单前置/交易端 |
| 测试只做后置追认、未产生红阶段 | 高（本单多为补测） | 先写用例再跑；如实记录基线已绿（W34 已实现行为），不伪造红日志；对任何失败先定位 |
| `FakeProvider` 改字段影响既有 registry 测试 | 低 | 新字段默认 `"futures"`，既有构造不受影响 |
| proxy 用例地址与既有用例不一致 | 低 | 复用 `proxy_maker_maps_to_signature_type1` 既有代理地址与断言 |
| 401 用例依赖 `l2` 私有字段 | 低 | 测试与实现在同文件 `rest_tests` 子模块，可直接断言 `u.l2` |
| 泄露真实凭证 | 低 | 全部走 127.0.0.1 mock + 仓库既有公开测试私钥 fixture；不读取/复制任何 config/key 文件 |

## 状态段

- 2026-12-16 创建（W35 开发 worker），已实施完成（M1/M2/M5/M6）；M4 已按组长裁定方案 a 收口（注释口径说明，不改计算逻辑）。

## dev完成（2026-12-16，W35 开发 worker）

- **交付点**：分支 `fix/w35-polymarket-review-minors`（基线 `origin/feature/ctp-gateway@72a7f2a`），代码 commit `3ba16c2`「fix: 收口 W34 审查 Minor 小修（M1/M2/M4/M5/M6，不含 M3） [W35]」；plan 初始 commit `83440f2`，dev完成回写 `56ba97b`，组长裁定收口代码 commit `845ee79`（见文末「组长裁定 M4 方案 a 收口」）；未 push。
- **改动面**：5 文件 +106/−10（`mapping.rs` M2 注释；`exchange_balance.rs` M1 注释 + M5 Deribit 守卫；`registry.rs` M5 FakeProvider 覆盖与直测；`polymarket/provider.rs` M5 真实 provider 经 registry 断言；`polymarket/venue.rs` M6 proxy/401 用例）；`Cargo.lock` 零 diff；**M3 未动**；**M4 初轮未改代码，后按组长裁定方案 a 补注释口径（计算逻辑未变）**。
- **M4 SDK 语义核对结论与组长裁定**：
  - `@polymarket/bindings` `BalanceAllowanceResponseSchema`：`{ allowances: Record<EvmAddress, string→bigint>, balance: string→BaseUnits }`，均为 6 位小数基础单位串；`allowances` 键是 spender 合约地址，值是授权额度。
  - `@polymarket/client` `fetchBalanceAllowance`：`GET /balance-allowance`，query `asset_type`、可选 `token_id`、`signature_type`（由 walletType 映射）。
  - `resolveCurrentAllowance` / `resolveAllowanceAmount`：按 `isSameEvmAddress(key, spenderAddress)` 匹配单个 spender，缺键返回 `0n`。
  - `ensureOrderApproval`：按订单所属市场选定 exchange 地址（`standardExchange` / `negRiskExchange` / `exchangeV3`）后查该 spender 的 USDC allowance，与 `makerAmount` 比较。
  - 歧义点：本仓 `get_balance()` 为账户级、无标的上下文，而本仓存在 3 个 exchange 合约地址（CTF 标准/负风险/V2），且空 `allowances: {}` 语义未定义；`min(balance, max_allowance)` 或取特定合约 allowance 均非 SDK 的账户级语义。经组长裁定按方案 a 收口：保持 `equity=available=balance`，`available` 不含各 spender allowance（账户级抵押余额），allowance 校验留给下单前置/交易端（见 Task 4 Step 3）。
- **M1/M2/M5/M6 完成情况**：
  - M1：`exchange_balance.rs:17` 注释改为「缺省按 provider 默认（Polymarket=spot），与 `POST /api/v1/exchange/positions` 同口径」。
  - M2：`mapping.rs:3` 模块注释改为「覆盖四处」并列入 `/balance-allowance` 余额/授权映射。
  - M5：`registry.rs` 新增 `default_instrument_type_uses_provider_override_or_futures`（override=spot / 默认 futures / 未注册 futures / 大小写不一致 futures）；`polymarket/provider.rs::registry_routes_polymarket` 补真实 provider 经 registry 的 spot 断言；`exchange_balance.rs` Deribit 用例新增 `收到 `futures`` 断言。
  - M6：`venue.rs` 新增 `get_balance_uses_signature_type1_for_proxy_wallet`（query 含 `signature_type=1`、不含 0）与 `get_balance_401_clears_l2_cache_and_errors`（报错含 401/鉴权失败/缓存已清除、`l2` 缓存清空、重新派生计数 2）。
- **TDD 红绿说明**：先补/加强用例后运行（日志 `.work/w35-tdd-exchange.log`、`.work/w35-tdd-service.log`）；**新增用例在基线实现上即全部通过**（W34 已落地对应生产行为，本单 M5/M6 为补测与守卫加强、无生产逻辑改动；M1/M2 仅注释；M4 初轮按任务书「口径歧义不要乱动」未改代码，后续按组长裁定方案 a 仅补注释），故无真实红阶段失败，不伪造红日志；exchange lib 402 passed / 0 failed / 1 ignored，service 目标用例 1 passed。
- **验证证据**（日志 `.work/w35-*`）：
  - `cargo fmt --all --check` exit 0（`.work/w35-fmt.log`）；
  - `cargo clippy --workspace --all-targets` exit 0（`.work/w35-clippy.log`，仅仓库既有告警；改动行零新增告警）；
  - `cargo test --workspace` 最终全绿 exit 0（`.work/w35-test-workspace.log`；trading-exchange 402 passed/1 ignored、trading-service 495 passed/2 ignored、e2e 22 passed、api 33 passed，全部套件 0 failed）。首次运行时 `trading-store` 既有 `kline::tests::full_flush_under_small_soft_limit_stays_within_cap_and_writes_all` 在并行负载下触碰写盘预算失败（826/900），单跑 3/3 通过、全量复跑通过，判定为与本单无关的既有负载敏感用例，已如实记录；
  - `git diff --exit-code -- Cargo.lock` exit 0（依赖零变更）。
- **审查与验证（/ecc:rust-review 自审 + /ecc:verify）**：diff 仅 5 个目标文件（+106/−10），无生产逻辑改动；M3 未触碰；无新增密钥/凭证（沿用仓库公开测试 fixture）；测试全部走 127.0.0.1 mock；构建/格式/clippy/全量测试/Cargo.lock/密钥扫描六项通过。范围外观察：首次全量测试的 trading-store 负载敏感用例（非本单引入）。
- **交付点 `git show --stat`**：
```
3ba16c2 fix: 收口 W34 审查 Minor 小修（M1/M2/M4/M5/M6，不含 M3） [W35]
 crates/trading-exchange/src/polymarket/mapping.rs  |  5 +-
 crates/trading-exchange/src/polymarket/provider.rs |  2 +
 crates/trading-exchange/src/polymarket/venue.rs    | 72 +++++++++++++++++++++-
 crates/trading-exchange/src/registry.rs            | 23 +++++++
 .../src/api/handlers/exchange_balance.rs           | 14 ++---
 5 files changed, 106 insertions(+), 10 deletions(-)
```


## 组长裁定 M4 方案 a 收口（2026-12-16，后续单）

- **组长裁定**：M4 按方案 a 收口——`map_balance_allowance` 保持 `equity=available=balance` 不变，在注释写清「`available` 不含各 spender allowance，账户级抵押余额；allowance 校验留给下单前置/交易端」。
- **代码 commit**：`845ee79`「fix: 按组长裁定收口 M4 余额口径注释 [W35]」，1 file changed, 2 insertions(+)（仅 `crates/trading-exchange/src/polymarket/mapping.rs` 注释）。
- **最终分支 HEAD**：本次 plan 回写 commit（`docs: 回写 W35 M4 组长裁定结论 [W35]`）；r2c 镜像同步回写并本地 commit（不 push）。
- **全量复跑（2026-12-16）**：
  - `cargo fmt --all --check`：exit 0（`.work/w35-m4-fmt.log`）
  - `cargo clippy --workspace --all-targets`：exit 0（`.work/w35-m4-clippy.log`，仅既有告警）
  - `cargo test --workspace`：exit 0，全部套件 0 failed（`.work/w35-m4-test-workspace.log`；trading-exchange 402 passed/1 ignored、trading-service 495 passed/2 ignored、e2e 22 passed、api 33 passed、trading-store 129 passed 等）
  - `git diff --exit-code -- Cargo.lock`：exit 0（依赖零变更）
- **交付点 `git show --stat`（M4 收口）**：
```
845ee79 fix: 按组长裁定收口 M4 余额口径注释 [W35]
 crates/trading-exchange/src/polymarket/mapping.rs | 2 ++
 1 file changed, 2 insertions(+)
```
