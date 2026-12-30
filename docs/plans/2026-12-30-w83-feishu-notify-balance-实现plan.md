# W83 实现 plan：通知出口企微→飞书 4 档 + 余额通知每小时（2026-12-30）

- 编号 dev-feishu-notify-balance-alert ｜ W83 ｜ 基线 origin/main@b8004ed ｜ 分支 `feat/w83-feishu-notify-balance`（worktree `D:/orcaworkspaces/trading_service_rust/w83-feishu-notify`）
- 规格：`D:\workspace\work\qpw_zkware\zkprojects\zktrader1.0\trading-service-rust\dev-feishu-notify-balance-alert-需求规格.md`
- 验收单 v1：`...\trading-service-rust\验收单\dev-feishu-notify-balance-alert.md`
- 密钥来源：`D:\wsl_cache\workspace\trading_service_rust\飞书机器人信息.txt`（4 档 webhook，当前未跟踪）——**URL 不入库/不打印/不进日志与回执**

## 调研结论（CRG w83 worktree 已 build：321 files/8201 nodes）

- 通道表：`notify/channel.rs:12-61` 五通道枚举+`ChannelUrls`（manual_close 回退 close）；调用方 `lib.rs:172,398`。
- 发送收口：`notify/mod.rs:521` `post_text`（企微 payload :27，判定 `message.rs:143 wecom_ok`）、`:544` `post_markdown_chunked`（4096B 分段）；`deliver/deliver_order_event/deliver_spread`（:289/:403/:484）失败只 `warn!` 不阻断。
- 播报调度：`notify/report.rs:151` 整点对齐、`:200` `spawn` 1h interval+Delay、`:214` run_once、`:242` 逐产品 `registry.connect`；W13 poly 汇总 `:263-275`；W49 阈值 `profile.rs:222-252`。
- 配置入口：`config.rs:98-117` clap 五参（默认空串=关）；`ServiceConfig:157-166`。
- 余额源已存在：`trading-exchange/src/api.rs:226` `BalanceInfo`、`:408` `get_balance()`（binance/deribit/ctp/hl 实现；`:601` 默认 unsupported=polymarket）。
- 复用：调度骨架/分段/失败降级/注册表取数全复用；新建仅飞书 payload+路由+余额 Reporter。

## 设计（改动面）

1. **channel.rs 改 4 档**：`FeishuTier{Balance,Order,RiskAlert,PositionCast}`；`FeishuUrls::new(4 url)`（空=未配置静默跳过）；消息类别→档位路由表：Open/Close 成交+订单状态+订单事件(A)→Order；价差告警(含原 manual_close 回退)+ROI 告警+W14 无规则告警+W49 poly 告警→RiskAlert；播报 C+W13 poly 汇总→PositionCast；余额→Balance。旧 5 通道枚举删除（企微出口停用，不做双通道开关）。
2. **mod.rs 发送改飞书**：payload `{"msg_type":"text","content":{"text":<原 markdown 文本>}}`（内容口径不变）；`feishu_ok`＝HTTP 200 且响应 `code==0`，超时沿用 Client+重试 2 次（1s/2s 退避）后仅 `warn!`（label/status/code，**不打 URL**）；`post_markdown_chunked` 分段与 500ms 间隔保留。
3. **config.rs**：删旧 5 参，增 4 参 `--feishu-balance-url/--feishu-order-url/--feishu-risk-url/--feishu-position-url`，clap `env=FEISHU_WEBHOOK_BALANCE|ORDER|RISK|POSITION` 兜底，默认空；`lib.rs` 构造点同步。URL 实值部署期由非入仓文件 source 进 env（`飞书机器人信息.txt` 仅本机用）。
4. **新增 notify/balance.rs**：`BalanceReporter{hub,registry,accounts}`；`spawn` 复用整点对齐+1h interval+`Delay`（提纯 `millis_until_next_hour` 共用）；单轮进行中下 tick 跳过并 warn（不堆积）；run_once 逐 active 账户按产品（deribit=option/polymarket=spot/其余 futures）`registry.connect→get_balance()`，渲染 `账户@交易所`＋结算币种行（equity/available/margin_used/unrealized_pnl/update_ms，None=「—」不按 0），单账号发 Balance 档；unsupported/失败仅 warn 跳过。字段口径写入本 plan＋代码注释。
5. **lib.rs 接线**：PositionReporter spawn 处并列 spawn BalanceReporter（Balance URL 空则不启）；零交易路径改动。
6. **第一步（单独 commit）**：`.gitignore` 增 `飞书机器人信息.txt`，验证 `git status` 不再出现。

## 约束核对表（对应验收单 #1–#7）

| # | 验收项要点 | 实现/验证 |
| --- | --- | --- |
| 1 | 4 档各实收 ≥1 条、路由正确（回执记档位+时间不记 URL） | 本机按 飞书机器人信息.txt 各档真机发 1 条（含余额样例），记录 msg_id/时间 |
| 2 | W6/W13/W14/W49 口径不变形仅换出口 | 既有渲染函数不动；单测锁路由表；4 档抽发比对内容 |
| 3 | 余额每小时、失败重试不刷屏/不堆积/不漏发 | interval+Delay+在途跳过；unit 覆盖 |
| 4 | URL 不入仓库/commit/plan/日志/回执；txt 先 gitignore | 设计 6；grep 自查 commit 前 |
| 5 | 发送失败不阻塞主流程 | 沿用 fire-and-forget+warn；mock 500/超时 unit |
| 6 | CRG build✓；WSL 四门禁（含 W45 式 unit）+ Windows cargo-audit 无新增；证据 ≤1KB | 门禁见测试；audit 走 `C:\Users\qiupe\.cargo\bin\cargo-audit.exe` |
| 7 | 合 main+部署 AWS（主人已拍板，运维执行）；worker 不碰 main/不部署 | 本单止于 L2+组长核验；合流另令 |

## 测试（TDD 先红后绿）

- channel：4 档路由映射全表（含 manual_close→RiskAlert 回退语义）；空 URL=静默跳过。
- message/mod：`feishu_ok`（code 0/非 0/非 JSON/429）；分段保留；mock server 失败重试≤2 且 deliver 不 panic 不阻塞。
- balance：render 含 None 字段、多币种、unsupported 跳过；整点对齐纯函数；在途轮不叠加。
- 回归：既有 notify/* 测试全绿，只随路由改断言不改语义。
- 门禁：WSL `export PATH=$HOME/.cargo/bin:$PATH; cargo fmt --check; cargo clippy --all-targets -- -D warnings; cargo test; cargo build --release`（若触发 ctp 需 `export LIBCLANG_PATH=$HOME/.local/libclang/usr/lib/llvm-21/lib`）；Windows cargo-audit 无新增。git 用 Windows Git Bash（worktree .git 为 Windows 路径）。
- 证据 `.work/w83/`：命令+exit+日志路径+sha256 四件套 ≤1KB；ledger 不进 git。

## dev完成（2026-12-30，worker ctx_6071379e5a0f）

- 分支 tip `34d2cf2`（前置 `ef6c6ca` gitignore），9 files +975/−346（含新增 notify/balance.rs、clap env feature）。门禁 exit 0：fmt/clippy/test(36 suites 1560 passed)/build --release；Windows audit exit1=15 既有漏洞、Cargo.lock 未变=0 新增。真机 4 档实收 200/code0（order/risk/position/balance，时间 16:34:13–14Z；余额=render_balance 样例，未读凭证）。偏差：价差告警改只走 risk 档（旧跨档回退取消）；deploy.sh 旧 --notify-*-url 待部署期运维同步。证据 `.work/w83/evidence.txt`。

## 里程碑与红线

- commit 带 `[W83]`；仅本 worktree 分支 push（禁 force）；不合 main、不部署、零真实订单、不读交易凭证、不改 wb/版本需求。
- 完工回执（≤5 行）发组长：分支/tip sha、四门禁 exit+测试数、4 档实收证据、L2 提请（main 目标变更走 开发-test）。
