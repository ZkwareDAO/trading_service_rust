# W83 实现 plan：通知出口企微→飞书 4 档 + 余额通知每小时（2026-12-30）

- 编号 dev-feishu-notify-balance-alert ｜ W83 ｜ 基线 origin/main@b8004ed ｜ 分支 `feat/w83-feishu-notify-balance`（worktree `D:/orcaworkspaces/trading_service_rust/w83-feishu-notify`）
- 规格：`D:\workspace\work\qpw_zkware\zkprojects\zktrader1.0\trading-service-rust\dev-feishu-notify-balance-alert-需求规格.md`
- 验收单 v1：`...\trading-service-rust\验收单\dev-feishu-notify-balance-alert.md`
- 密钥来源：`D:\wsl_cache\workspace\trading_service_rust\飞书机器人信息.txt`（4 档 webhook，当前未跟踪）——**URL 不入库/不打印/不进日志与回执**

## 调研结论（CRG w83：321 files/8201 nodes）

- 原五通道 `notify/channel.rs`+`ChannelUrls`（manual_close 回退 close）；发送收口 `notify/mod.rs post_text`/`post_markdown_chunked`（企微 payload+`message.rs wecom_ok`）；调度 `report.rs` 整点对齐+1h interval+Delay、逐产品 `registry.connect`；配置 `config.rs` clap 五参；余额源 `trading-exchange/src/api.rs` `BalanceInfo`/`get_balance()`。
- 复用：调度骨架/分段/失败降级/注册表取数全复用；新建仅飞书 payload+路由+余额 Reporter。

## 设计（改动面）

1. **channel.rs 改 4 档**：`FeishuTier{Balance,Order,RiskAlert,PositionCast}`；`FeishuUrls::new(4 url)`（空=未配置静默跳过）；消息类别→档位路由表：Open/Close 成交+订单状态+订单事件(A)→Order；价差告警(含原 manual_close 回退)+ROI 告警+W14 无规则告警+W49 poly 告警→RiskAlert；播报 C+W13 poly 汇总→PositionCast；余额→Balance。旧 5 通道枚举删除（企微出口停用，不做双通道开关）。
2. **mod.rs 发送改飞书**：payload `{"msg_type":"text","content":{"text":<原文本>}}`（口径不变）；`feishu_ok`=200 且 `code==0`，重试 2 次（1s/2s）后仅 `warn!`（不打 URL）；分段与 500ms 间隔保留。
3. **config.rs**：删旧 5 参，增 `--feishu-{balance,order,risk,position}-url`（clap `env=FEISHU_WEBHOOK_*` 兜底，默认空）；`lib.rs` 同步。URL 实值部署期由非入仓文件注入 env。
4. **新增 notify/balance.rs**：`BalanceReporter`；spawn 复用整点对齐+1h interval+Delay，在途轮跳过不堆积；run_once 逐 active 账户按产品（deribit=option/poly=spot/余 futures）`get_balance()` 渲染 `账户@交易所`+币种行（equity/available/margin_used/unrealized_pnl/update_ms，None=「—」不按 0）发 Balance 档；unsupported/失败仅 warn。字段口径入代码注释。
5. **lib.rs 接线**：与 PositionReporter 并列 spawn BalanceReporter（URL 空不启）；零交易路径改动。
6. **第一步（单独 commit）**：`.gitignore` 增 `飞书机器人信息.txt`。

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
- 门禁：WSL fmt/clippy/test/build（涉 ctp 时 export LIBCLANG_PATH=$HOME/.local/libclang/usr/lib/llvm-21/lib）；Windows cargo-audit 无新增。git 走 Windows Git Bash。
- 证据 `.work/w83/`：命令+exit+日志路径+sha256 四件套 ≤1KB；ledger 不进 git。

## dev完成（2026-12-30，worker ctx_6071379e5a0f）

- 分支 tip `34d2cf2`（+balance.rs、clap env）。门禁 exit 0：fmt/clippy/test(36 suites 1560 passed)/build --release；audit 15 既有/0 新增。真机 4 档实收 200/code0（16:34:13–14Z；余额样例）。偏差：价差告警只走 risk 档。证据 `.work/w83/evidence.txt`。

## 修订（2026-12-30 组长裁定 msg_bea1697ad30e；R1 msg_9c341e70be34）

- 缺档不静默：缺档发送意图经 `NotifyHub::tier_url`→`FeishuUrls::lookup_or_record_missing` 收口，每档首次 WARN（含档位名、不打 URL），同档 30min 内降 debug；report/balance 同步；无跨档回退。
- deploy 同步：`deploy.sh` 注入 `FEISHU_WEBHOOK_{BALANCE,ORDER,RISK,POSITION}`（env 或不入库 `飞书机器人信息.txt`，不回显），删旧 `--notify-*-url`；`deploy/verify-feishu.sh` 4 档各发 1 条期望 code=0，只记档位/时间。
- R1 卡片化：`msg_type=interactive`（header 档位标题 + `div`/`lark_md` 正文）；旧标题记号归一粗体、`<font info|warning>`→`green|red`；收口 `build_feishu_card`（分段/重试/缺档不变）；evidence `.work/w83/evidence-r1.txt`。

## 里程碑与红线

- commit 带 `[W83]`；仅本 worktree 分支 push（禁 force）；不合 main、不部署、零真实订单、不读交易凭证、不改 wb/版本需求。
- 完工回执（≤5 行）发组长：分支/tip sha、四门禁 exit+测试数、4 档实收证据、L2 提请（main 目标变更走 开发-test）。
