# Polymarket 开平仓链路加固（signature_type / 市价盘口降级 / 错误分桶）实现计划

**Goal:** 修复 Polymarket 开平仓链路的三个独立缺陷：① 支持账户 credentials 可选配置 `signature_type`（0=EOA / 1=POLY_PROXY / 2=GNOSIS_SAFE）并统一贯穿余额查询与下单签名/请求体；② 市价单在本进程缺少本地 WS 盘口时按需降级调用公开 `GET /book` 取最优买卖价；③ `signed()` 按 HTTP 状态与请求动作分桶错误，429/5xx/网络错归应答不确定（Indeterminate），仅 POST `/order` 的明确 4xx 业务拒绝判 Rejected，撤单/查单/查余额不再复用「拒绝下单」文案。

**Scope:** 只改 Polymarket 凭证 schema/provider/venue、`polymarket/market.rs`（复用盘口解析）、`polymarket/services.rs`（复用 `/book` 拉取）、相关单测与配置文档；不新增依赖、不改 `Cargo.lock`；不触碰其他交易所逻辑；不 push。

## 头部判定（Research & Reuse）

- **复用/扩展/新建**：**复用 + 小扩展**。复用既有 `ApiSecretCreds`/`ExchangeCredential` 凭证链、`PolymarketUser` 构造与 `signed()` L2 签名链、`auth::sign_order`（`OrderFields.signature_type` 字段已存在）、`rules::parse_book`（同一 `/book` 响应已解析 tick/min/域）、`market.rs` 既有 `book` 帧 bids/asks 极值解析、`services.rs::fetch_book` 公共盘口请求与 `rest_tests` 127.0.0.1 mock server 模式。不新建凭证变体、不新增依赖、不引入真实网络/真实下单。
- **缺陷根因**：
  1. `PolymarketUser::new`（`venue.rs:263-308`）没有入口接收显式 `signature_type`，仅按 `maker==signer` 推导 0/1，GNOSIS_SAFE(2) 无法配置；`ApiSecretCreds`/`ExchangeCredential::ApiSecret` 也无字段承载，`PolymarketProvider::user` 无从透传。
  2. `PolymarketUser::place_order`（`venue.rs:609-712`）只读本地 `QuoteTable` 的 `book_of(token)`；`prepare_order` 对 `OrderType::Market` 缺盘口返回 `Defer(DataNotReady)`，`place_order` 直接报「行情未就绪」。未订阅 WS 盘口时无法市价开/平仓，尽管 `GET /book` 是公开无认证接口且已用于规则懒加载。
  3. `signed()`（`venue.rs:398-440`）所有非 2xx 一律 `bail!("polymarket 拒绝下单：{err}（HTTP {}）")`：429/5xx 被 `classify_place_error` 误判为 Rejected（应走 Indeterminate/mark_unknown 对账），撤单/查单/查余额失败也污染成「拒绝下单」文案（审计 B1/D4）。
- **上游口径核对（只读，不改外部文件）**：
  - 本仓 `auth.rs` 的 EIP-712 Order struct 已含 `uint8 signatureType`，`OrderFields.signature_type` 与 `Order` 请求体 `signatureType` 已由 `self.signature_type` 驱动；`get_balance()` 已传 `signature_type` query。缺口只在配置入口与构造默认值。
  - `rules::parse_book` 使用同一 `/book` 响应的 `tick_size`/`min_order_size`/`version`/`neg_risk`；`market.rs::parse_frame` 的 `book` 分支已按 bids 取 max、asks 取 min。把该 bids/asks 极值提取抽为共享纯函数即可复用于 REST `/book`（REST 响应无 `event_type`）。
  - W30 既有口径（镜像 plan `Polymarket下单错误分桶`）：POST 4xx 文案保持前缀 `polymarket 拒绝下单`；429/5xx 文案 `polymarket 下单应答不确定（HTTP {code}）`；GET→查单、DELETE→撤单；401 保持清缓存 + 鉴权失败文案，`classify_place_error` 前缀匹配逻辑不动。本单把 GET `/balance-allowance` 明确为「查余额」。

## Patterns to Mirror

| 类别 | 来源 | 模式 |
| --- | --- | --- |
| 可选凭证字段 | `crates/trading-exchange/src/port.rs:130-146` | `#[serde(default)]` + `From<ApiSecretCreds>` 透传；新字段同时加 `skip_serializing_if = "Option::is_none"` 保持旧 JSON 形态兼容 |
| provider 透传凭证 | `crates/trading-exchange/src/polymarket/provider.rs:69-105` | 解构 `ExchangeCredential::ApiSecret` 后逐项传入 `PolymarketUser::new`；非法配置在建连期显式报错 |
| 公共 `/book` 请求 | `crates/trading-exchange/src/polymarket/services.rs:94-103` | `GET {rest}/book?token_id={token}` + `error_for_status` + JSON；改为 `pub(crate)` 供 venue 复用，避免重复实现 |
| 盘口极值解析 | `crates/trading-exchange/src/polymarket/market.rs:63-81` | bids max / asks min；抽为 `pub(crate) fn parse_book_levels(&Value) -> (Option<Decimal>, Option<Decimal>)`，WS 帧与 REST `/book` 共用 |
| 错误分桶 | `crates/trading-exchange/src/polymarket/venue.rs:714-722` / W30 口径 | `classify_place_error` 仅识别 `polymarket 拒绝下单` / `polymarket 预检` 为 Rejected；其余（429/5xx/401/网络/查单/撤单/查余额）Indeterminate |
| 测试 | `crates/trading-exchange/src/polymarket/venue.rs` `rest_tests`（`mock_server`/`derive_ok`/`user_at`/`place_req`） | 127.0.0.1 一次性 mock server + 官方公开测试私钥 fixture，逐请求断言方法/路径/头/请求体；零外联 |

## 改动文件

| 文件 | 动作 | 原因 |
| --- | --- | --- |
| `crates/trading-exchange/src/port.rs` | UPDATE | `ApiSecretCreds` / `ExchangeCredential::ApiSecret` 增可选 `signature_type: Option<u8>`；`From` 透传；`credential_from_json` 对 `exchange=="polymarket"` 拒绝 `>2`（含单测，旧 JSON 缺省 `None` 兼容） |
| `crates/trading-exchange/src/polymarket/provider.rs` | UPDATE | `user()` 解构 `signature_type` 传给 `PolymarketUser::new`；补 provider 级单测（显式 2 生效、非法 3 拒绝） |
| `crates/trading-exchange/src/polymarket/venue.rs` | UPDATE | ① `PolymarketUser::new` 增 `signature_type: Option<u8>` 参数，校验 `<=2`，缺省沿用 maker==signer→0 / 否则→1；② `place_order` 市价缺本地盘口按需拉一次 `GET /book`（规则也缺时复用同一次响应解析规则与盘口），REST 失败/盘口为空返回明确「polymarket 预检」错误；③ `signed()` 按 method/path 生成动作名并拆 429/5xx/其他 4xx/401 分桶；④ 新增红→绿单测（sig type、REST 盘口降级、错误分桶） |
| `crates/trading-exchange/src/polymarket/market.rs` | UPDATE | 抽 `parse_book_levels(&Value)` 共享解析（WS `book` 帧与 REST `/book` 响应）；补纯函数单测 |
| `crates/trading-exchange/src/polymarket/services.rs` | UPDATE | `fetch_book` 提为 `pub(crate)` 供 venue 复用（行为不变） |
| 其他 `ApiSecretCreds`/`ExchangeCredential::ApiSecret` 构造点与模式匹配 | UPDATE | 编译跟随补 `signature_type: None`/`..` 字段（binance/ctp/deribit/hyperliquid/polymarket 测试 fixture、trading-store/account-tool 测试构造） |
| `docs/接口文档.md` | UPDATE | 在账户/凭证说明处补充 REST 所 credentials 可选 `signature_type`（仅 Polymarket 消费：0/1/2 语义、缺省规则、非法值拒绝），并说明市价单缺 WS 盘口时降级公开 `GET /book` |
| `README.md` / `docs/内存和持久化管理.md` | UPDATE（小改） | 同步 `ApiSecretCreds` 可选字段说明，保持配置文档一致 |
| `.work/polymarket-order-readiness-ledger.md` | NEW（未跟踪） | 流水 ledger（gitignored） |

## Tasks

### Task 1: `signature_type` 配置与统一贯穿（先红后绿）

- [x] **Step 1 红**：先写失败单测：
  - `port.rs`：`ApiSecretCreds` 带 `signature_type: 2` 可反序列化并透传到 `ExchangeCredential::ApiSecret`；省略时为 `None`（旧 JSON 兼容）；`credential_from_json("polymarket", ... signature_type=3)` 报错，`binance` 不因该字段报错。
  - `provider.rs`：凭证配置 `signature_type=Some(2)` 时 `p.user("a")` 成功且用户 `signature_type()==2`；`Some(3)` 时建连报错。
  - `venue.rs`：`PolymarketUser::new` 显式 `Some(2)` 生效（即使 maker!=signer）；`Some(3)` 报错；缺省仍 maker==signer→0、否则→1；`get_balance` mock 断言 query `signature_type=2`；`place_order` mock 断言请求体 `order.signatureType==2` 且 EIP-712 `signature` 可用同字段复算一致（与 type=0 复算结果不同）。
- [x] **Step 2**：运行 `cargo test -p trading-exchange --lib` 定向用例确认红（保留原始失败输出到 `.work/` 日志）。
- [x] **Step 3 实现**：`port.rs` 增字段与校验；`provider.rs` 透传；`venue.rs::new` 接收 `Option<u8>`、校验并决定默认；其它构造点同步编译。
- [x] **Step 4**：重跑定向用例确认绿，更新配置文档（`docs/接口文档.md`、`README.md`、`docs/内存和持久化管理.md`）。

### Task 2: 市价单缺 WS 盘口降级 REST `/book`（先红后绿）

- [x] **Step 1 红**：先写失败单测：
  - `market.rs`：`parse_book_levels` 对 REST `/book` 样本文档取 bids max / asks min；空数组返回 `(None, None)`；WS `book` 帧解析零回归。
  - `venue.rs::rest_tests`：
    - 预置规则、无本地行情、`OrderType::Market` 买入 → mock `GET /book` 返回含 bids/asks 的盘口、`POST /order` 成功；断言 `placed_price=ask`、`orderType=FAK`、`GET /book?token_id=1075` 恰好一次；卖单取 bid。
    - `/book` 返回 5xx/404 → 报错含「polymarket 预检」且 `classify_place_error==Rejected`，不产生 `POST /order`。
    - `/book` 返回空盘口（bids/asks 空）→ 明确预检错误（含「盘口为空」），`Rejected`，不产生 `POST /order`。
    - 本地 WS 盘口存在时行为不变且不请求 `/book`（既有 `place_market_maps_to_fak_with_book_bound` 断言补强）。
    - 规则与盘口同时缺失时一次 `/book` 响应同时完成规则解析与盘口定价（请求次数为 1）。
- [x] **Step 2**：运行定向用例确认红（当前 `prepare_order` 直接报「行情未就绪」/无处调用 REST `/book`；保留失败输出）。
- [x] **Step 3 实现**：`market.rs` 抽 `parse_book_levels`；`services.rs::fetch_book` 提为 `pub(crate)`；`venue.rs::place_order` 按需一次拉取并合并规则/盘口，REST 失败或空盘口返回明确预检错误。
- [x] **Step 4**：重跑确认绿；同步更新既有「无盘口 defer」的 place_order 用例为新的「REST 失败预检错误」语义（纯函数 `prepare_order` 的 Defer 单测保留）。

### Task 3: `signed()` 错误分桶与动作化文案（先红后绿）

- [x] **Step 1 红**：先写失败单测（`venue.rs::rest_tests`）：
  - POST `/order` 400 业务错误 → 含「拒绝下单」且 `classify_place_error==Rejected`（既有用例保留/加强）。
  - POST `/order` 429 → 含「应答不确定」、不含「拒绝下单」，`Indeterminate`。
  - POST `/order` 503 且响应体非 JSON → 含「应答不确定」、不含「拒绝下单」，`Indeterminate`。
  - 预缓存 L2 后 POST `/order` 连接失败（不可达端口）→ 含「应答不确定」、不含「拒绝下单」，`Indeterminate`。
  - 401 → L2 缓存被清空、报错含「鉴权失败」、`Indeterminate`。
  - GET `/data/order/{id}` 404 → 报错含「查单」、不含「拒绝下单」。
  - DELETE `/order` 500 → 含「撤单」与「应答不确定」、不含「拒绝下单」。
  - GET `/balance-allowance` 403 → 含「查余额」、不含「拒绝下单」。
- [x] **Step 2**：运行定向用例确认红（现实现全部 `拒绝下单` 文案、429/5xx 被判 Rejected）。
- [x] **Step 3 实现**：`signed()` 按 method/path 选动作词（POST `/order`=下单、DELETE=撤单、GET `/data/order*`=查单、GET `/balance-allowance`=查余额、兜底=查询）；429/5xx → `{动作}应答不确定（HTTP code）`；401 清缓存保持鉴权失败文案；其余非 2xx：POST `/order` → `polymarket 拒绝下单：{err}（HTTP code）`，其余 → `polymarket {动作}被拒：{err}（HTTP code）`；`send()` 网络错包装为 `polymarket {动作}网络错误（应答不确定）：{e}`。`classify_place_error` 前缀逻辑不动。
- [x] **Step 4**：重跑确认绿；既有 4xx/网络/成交/余额/撤单/查单回归全绿。

### Task 4: 构建/测试/审查/交付（`/ecc:rust-build` + `/ecc:rust-test` + `/ecc:rust-review` + `/ecc:verify`）

- [x] `cargo fmt --all --check`、`cargo check --workspace --all-targets`、`cargo clippy --workspace --all-targets`（基线既有告警如实记录，本改动行零新增）。
- [x] `cargo test -p trading-exchange --lib`、`cargo test -p trading-service --lib`、`cargo test --workspace` 全绿（保留日志）。
- [x] `git diff --exit-code -- Cargo.lock` 零依赖变更；密钥扫描（diff 无真实 key/secret/私钥、无配置文件读取/修改）。
- [x] `/ecc:rust-review` 自审（无子代理）：对照 ECC `rules/rust` + `rules/common` 检查所有权/错误处理/静默失败/硬编码；`/ecc:verify` 逐条验收三项修复 + 测试 + 安全红线。
- [x] 本地 commit（格式 `fix: ...`，不 push）；回写本 plan 的 dev 完成段与交付点，主本与 r2c 镜像分别本地 commit；写 `.work/polymarket-order-readiness-ledger.md`。

## Validation

```bash
# WSL 内执行；工具链 /home/zkware/.cargo/bin/cargo
cd /home/zkware/workspace/trading_service_rust
cargo fmt --all --check
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets
cargo test -p trading-exchange --lib
cargo test -p trading-service --lib
cargo test --workspace
git diff --exit-code -- Cargo.lock
```

## Risks

| 风险 | 可能性 | 缓解 |
| --- | --- | --- |
| 给 `ApiSecretCreds`/`ExchangeCredential` 增字段破坏其他所编译或 JSON 往返 | 中 | `#[serde(default, skip_serializing_if = "Option::is_none")]`；所有构造点补 `None` 并跑 workspace 全量测试；非 Polymarket 所忽略该字段 |
| `signature_type` 与 maker/signer 语义错配（如 type=0 但 maker!=signer） | 低 | 仅按任务要求校验 `<=2` 与 0/1/2 枚举值，不额外强绑地址关系；文档说明各类型语义与兼容缺省 |
| 市价 REST `/book` 降级导致请求次数增加或规则缺失时重复请求 | 中 | 仅在 `OrderType::Market && book_of(token).is_none()` 触发；规则同缺时复用同一次 `/book` 响应；已有 WS 盘口走本地零请求（单测钉死） |
| 预检错误与网络错误分桶混淆 | 中 | 预检错误统一带「polymarket 预检」前缀；`signed()` 对非预检的 429/5xx/网络错带「应答不确定」，`classify_place_error` 仅认「polymarket 拒绝下单」「polymarket 预检」 |
| 改动影响既有 W34 余额/持仓测试 | 中 | 仅扩展 `PolymarketUser::new` 调用参数与字段，不改 `get_balance` 路径/解析；全量回归 trading-exchange/trading-service/workspace |
| 泄露真实凭证 | 低 | 全部测试只用 127.0.0.1 mock + 仓库既有公开测试私钥 fixture；不读取/打开/提交任何 key/secret/config 文件 |

## 状态段

- 2026-12-16 创建（分支 `fix/polymarket-order-readiness`，基线 `fix/w34-polymarket-positions-balance@a7bfbb5`），待实施。

## dev完成（2026-12-16）

- **交付点**：分支 `fix/polymarket-order-readiness`（基线 `a7bfbb5`），代码 commit `d69f683`「fix: 加固 Polymarket 开平仓链路（signature_type/盘口降级/错误分桶）」，未 push。plan 主本初始 commit `43c8684`，r2c 镜像初始 commit `20f3627`；两份 plan 回写各一次本地 commit（不 push）。
- **改动面**：12 文件 +721/−53（polymarket/venue.rs、polymarket/market.rs、polymarket/services.rs、polymarket/provider.rs、port.rs、binance/client.rs、ctp/provider.rs、trading-store/accounts.rs、account-tool.rs、docs/接口文档.md、docs/内存和持久化管理.md、README.md）；`Cargo.lock` 零 diff；不触碰 W34 仓位/余额读取逻辑。
- **三项修复结论**：
  1. `ApiSecretCreds` / `ExchangeCredential::ApiSecret` 增可选 `signature_type: Option<u8>`（`skip_serializing_if` 保持旧 JSON 形态）；`credential_from_json("polymarket", ...)` 与 `PolymarketUser::new` 拒绝 `>2`；`PolymarketProvider::user` 透传；`PolymarketUser::new` 显式 0/1/2 优先、缺省沿用 maker==signer→0/否则→1；余额 query 与下单 EIP-712 签名/请求体 `signatureType` 统一使用 `self.signature_type`（测试用 EIP-712 复算钉死 type=2 与 type=0 签名不同且与请求体一致）。
  2. `market::parse_book_levels` 抽取 bids max/asks min 共享解析（WS `book` 帧与 REST `/book` 共用）；`services::fetch_book` 提为 `pub(crate)`；`place_order` 在 `OrderType::Market && book_of(token).is_none()` 时按需拉一次公开 `GET /book?token_id={token}`，规则同缺复用同一次响应；REST 失败/空盘口返回明确 `polymarket 预检：市价盘口获取失败/为空`（Rejected，未发 `/order`）。
  3. `signed()` 按 method/path 生成动作名（下单/撤单/查单/查余额）；429/5xx 与 `send()` 网络错文案含「应答不确定」且不含「拒绝下单」（Indeterminate）；仅 POST `/order` 的其余 4xx 保留 `polymarket 拒绝下单`（Rejected）；撤单/查单/查余额分别输出 `撤单/查单/查余额被拒` 或 `应答不确定`；401 清空 L2 缓存并保持鉴权失败文案（Indeterminate）。
- **红阶段证据**（`.work/polymarket-order-readiness-red-batch-a.log`、`...-red-batch-a-full.log`、`...-red-batch-b.log`）：
  - Batch A（可编译行为失败）：`cargo test -p trading-exchange --lib` → `400 passed; 11 failed; 1 ignored`。失败包括 port `signature_type` 保留/`>2` 拒绝 2 例；市价 REST 降级 6 例（均为 `polymarket 预检：行情未就绪（市价缺对手价）：1075`）；错误分桶 3 例（429 文案为 `polymarket 拒绝下单：HTTP 错误（HTTP 429）`、网络错为 `error sending request...`、GET 查单 404 为 `polymarket 拒绝下单：order not found（HTTP 404）`）。
  - Batch B（新接口/字段未实现编译失败）：`cargo test -p trading-exchange --lib --no-run` → 8 个错误（`ExchangeCredential::ApiSecret` 无 `signature_type` 字段、`PolymarketUser::new` 仍 6 参数、`parse_book_levels` 不存在、`signature_type()` 不存在）。
- **绿阶段证据**（`.work/polymarket-order-readiness-green-exchange.log`、`...-test-exchange.log`、`...-test-service.log`、`...-test-workspace.log`、`...-build-check.log`、`...-clippy.log`、`...-fmt.log`）：
  - `cargo test -p trading-exchange --lib`：`417 passed; 0 failed; 1 ignored`；
  - `cargo test -p trading-service --lib`：`495 passed; 0 failed; 2 ignored`；
  - `cargo test --workspace`：全部套件 `0 failed`（合计 `1452 passed; 4 ignored`）；
  - `cargo fmt --all --check` exit 0；`cargo check --workspace --all-targets` exit 0；`cargo clippy --workspace --all-targets` exit 0（仅仓库既有告警：unused workspace deps、pricing/auth/codec/services/xili 既有 lint；本改动零新增告警）；
  - `git diff --exit-code -- Cargo.lock` exit 0（依赖零变更）。
- **审查与验证**：`/ecc:rust-review`（自审，无子代理）：对照 ECC `rules/rust` + `rules/common` 检查，无 CRITICAL/HIGH；错误分桶枚举完整、网络/5xx 不落 Rejected、无静默吞错（`unwrap_or(Value::Null)` 仅用于错误体解析且状态码分支仍在）、无新增硬编码凭证。`/ecc:verify`：逐条核对三项修复 + 单测 + fmt/check/clippy/test/Cargo.lock + 密钥扫描（diff 仅公开测试 fixture 引用，无配置文件/真实 key/私钥改动，安全红线满足）；目标环境验收不适用（本地开发未部署）。
- **`git show --stat`**：
```
d69f683 fix: 加固 Polymarket 开平仓链路（signature_type/盘口降级/错误分桶）
 README.md                                          |   2 +-
 crates/trading-exchange/src/binance/client.rs      |   1 +
 crates/trading-exchange/src/ctp/provider.rs        |   1 +
 crates/trading-exchange/src/polymarket/market.rs   |  44 +-
 crates/trading-exchange/src/polymarket/provider.rs |  41 ++
 crates/trading-exchange/src/polymarket/services.rs |   8 +-
 crates/trading-exchange/src/polymarket/venue.rs    | 596 +++++++++++++++++++--
 crates/trading-exchange/src/port.rs                |  75 ++-
 crates/trading-service/src/bin/account-tool.rs     |   1 +
 crates/trading-store/src/accounts.rs               |   2 +
 ...271\205\345\214\226\347\256\241\347\220\206.md" |   2 +-
 ...216\245\345\217\243\346\226\207\346\241\243.md" |   1 +
 12 files changed, 721 insertions(+), 53 deletions(-)
```
