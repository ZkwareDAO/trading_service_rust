# W24 实现 plan：南向 get_orders 未成交委托列表端点（2026-12-23）

- 规格：`zkprojects/zktrader1.0/trading-service-rust/trading-service-get-orders-endpoint-需求规格.md`
- 验收单：`…/验收单/trading-service-get-orders-endpoint.md` v1（#1–#6）
- 基线 `origin/main@807d326`；分支 `feat/w24-get-orders-endpoint`；只读、未合流、未部署。

## 复用 / 扩展 / 新建

- **复用**查询内核 `crate::order_query::query_orders`（order_query.rs:26）：账户解析失败→`QueryError`；内存含 tombstone 全量谓词过滤。本端点不新增查询实现。
- **复用**分页工具 `page_params`/`paginate`（api/envelope.rs:207/223，缺省 50、上限 500、id 倒序）；差异：本端点缺省 page_size=100（规格假设），上限仍 500。
- **复用** REST 投影 `OrderDTO`（api/dto/order.rs:8，含 id/status/filled_quantity/created_at 等全字段），保证 WS 与 REST 同字段口径；`get_positions` 已用同法（service.rs:1138-1149）。
- **复用** `send_value`（service.rs:1246）发自定义帧；`ClientEvent::error` 回错误帧（service.rs:1132）。
- **扩展** `SouthCommand`（trading-core/src/protocol.rs:35）：新增 `page: Option<usize>`、`page_size: Option<usize>`（serde default，向后兼容；其余命令忽略）。
- **扩展** `dispatch` 分发（service.rs:619）：新增 `"get_orders"` 分支。
- **新建** `get_orders()` 处理函数（service.rs，置于 `get_order`（:1016）之后）：参数校验→组装 `OrderQuery`→`query_orders`→DTO→分页→帧。
- **新建** 帧 `{"type":"orders","status":"OK","orders":[…],"total","page","page_size"}`；空结果 `orders:[]`（非错误）。
- **扩展** 文档：`docs/策略端ws接口文档.md`、`docs/接口文档.md` option 表（:130/:134 附近）+ 新增 get_orders 一节（请求/应答/示例）。
- **无**新增依赖、无 Cargo 变更；`order_query.rs`/`filters.rs`/`OrderDTO` 不改。

## 协议口径（文档写明）

- 必填 `exchange`、`account`（缺一→error 帧）；可选 `instrument`、`side` 透传过滤，`page`/`page_size` 可选。
- 状态：默认仅未成交 = `NEW` + `PARTIAL`（不含 PLACING/UNKNOWN/终态）；不开放 status 入参。
- 作用域：`strategy_name` = 握手策略身份（与 get_order 同口径，越权查不到）；**不返回他人/手工单**（若 W22 需同账号全量，待主人拍板后扩）。
- 分页：page 缺省 1、`page_size` 缺省 100、上限 500 钳制；`0` 非法→error 帧；`page` 超出→空数组+total 原值。
- 未知账户/所→error 帧带原因；空结果→200 语义空列表；错误统一 error 帧（WS 不细分码）。
- 数据只读内存 store（含当日 tombstone），不调交易所 API，无下单/撤单出口。

## 实施步骤（TDD 先红后绿）

1. 单测（service.rs tests 模块，仿 `send_get_order` :1723）：分页默认/边界、仅 NEW+PARTIAL、未知账号 error、缺参 error、空列表、strategy 隔离、`get_order` 回归不变。
2. protocol.rs 加 `page`/`page_size` + 反序列化兼容用例。
3. service.rs 实现 `get_orders` + dispatch 分支，绿。
4. 文档两处同步（option 表 + 新节），示例与实现字段逐字核对。
5. CRG：worker worktree 先 build，改后 update/detect-changes 核对影响面。

## 约束核对表（沿用验收单 v1，只写本轮变更）

| # | 验收项 | 本轮落点 |
|---|---|---|
| 1 | 按 exchange+account 枚举未成交、分页、兜底、docs | get_orders 函数 + orders 帧 + 文档新节；空/未知账号/参数错有 error 或空列表 |
| 2 | get_order 行为不变，新旧端点+错误路径单测 | 不改 get_order 代码路径；回归用例覆盖 |
| 3 | 只读安全 | 仅 `query_orders` 读 store；无交易所调用、无凭证读写 |
| 4 | 门禁全绿 + CRG + ECC + 证据 ≤4KB | WSL `cargo test`/`clippy -D warnings`/`fmt --check`；CRG build/update；证据 `.work/` |
| 5 | L2 独立复核 | 完成后交 开发-test |
| 6 | 端到端（就绪时） | 不阻塞；由 W22 续接验证 |

## 验证命令（WSL）

`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`；Windows `cargo-audit`（存量 15 项不算新增）。

## 风险 / 待确认（不擅自扩大）

- 作用域仅本策略（同 get_order）；W22 若需同账号全策略/手工单需拍板。
- 缺省页 100 与 REST 缺省 50 不同（依规格假设）。
- 未成交是否含 `PLACING`/`UNKNOWN`：默认不含，若 W22 需要待确认。

## 修订（2026-12-23）

- dev：`feat/w24-get-orders-endpoint`：功能 `2e259c3`（5 文件 +544/−4；protocol 28 / strategy-client 3 / service 403 含 8 用例 / docs×2 114）；存量 lint 清理 `f661aca`（7 文件 +16/−11，行为不变，组长 A+ 裁定）；plan `756b738`→`f17dd86`→本文件。
- 8 处存量 lint（f661aca，均未改公共接口/语义）：
  - exchange/polymarket：pricing.rs:85 dead_code→allow+注释｜venue.rs:323/333 dead_code→allow×2｜auth.rs:166 needless_question_mark→去 Ok(?)｜services.rs:114 dead_code→allow（测试桩）｜codec.rs:169 needless_borrows→删借用
  - service：notify/poly_expiry.rs:859 type_complexity→type 别名｜bin/xili-exchange.rs:459/480 let-else→? 重写
- 门禁（f661aca 实跑）：fmt 0；test 0（36 个 test result ok、0 failed、get_orders 8 用例过）；clippy `--all-targets -D warnings` 0（改动文件零新增、存量 8 处已修）；audit(Windows) 存量 15 vulns + 7 allowed 无新增；`--all-features` 本机不可跑（ctp2rs build 缺 CTP 库）。
- CRG：build 316 文件/8012 节点、update 8023/79412、detect_changes 3 文件 14 符号 0 removed（对齐 2e259c3）。
- L2（开发-test 实跑 2e259c3）：0 Critical / 0 Major / 4 Minor；#4 唯一阻塞（存量 clippy）已由 f661aca 闭环，待增量复核；报告 `r2c/2026-12-23/W24-复核-2026-12-23.md@6986930`。Minor 待组长裁定：m1 paginate saturating_mul｜m2 docs type 行补 order｜m3 page 越界/未知所断言｜m4 tombstone 口径。
- 证据：worker `.work/w24-get-orders-evidence.md`、`.work/w24-audit*.log`（`D:/orcaworkspaces/trading_service_rust/W24-get_orders-worker/`）。
