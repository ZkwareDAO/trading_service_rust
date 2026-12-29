# W72 实现 plan：trading-service 期权行情只读导出（2026-12-29）

- 规格/验收单：`zkprojects/zktrader1.0/trading-service-rust/dev-trading-service-option-chain-quotes-需求规格.md`、`验收单/dev-trading-service-option-chain-quotes.md`（v1，交付 #1–#4/#7；#5/#6 阳台山/运维跟进）。
- 基线 `origin/main@279319b`；分支 `feat/w72-option-quote-chain`（可 push 禁 force）；CRG 已在 worktree build（不提交）。

## 复用 / 扩展 / 新建

- 复用：`SouthAuth::authenticate`(south_auth.rs:115)；`ws_handler/handle_socket/handle_text`(south.rs:33/55/101)；`dispatch`(service.rs:619)、`send_event`(:1301)；`ClientEvent`(protocol.rs:353)；CTP 单行情会话 `run_md_session`(ctp/market.rs:377)、`reconcile_subscriptions`(:743)、`MdHandle::subscribe/unsubscribe`(gateway/md.rs:303/308)、`TickSnapshot`(bids/asks/open_interest/update_time/update_millisec/trading_day)；`InstrumentDir`(instrument_dir.rs:21 PRODUCT_OPTIONS、:94 trading_instruments_for)；`ProviderDeps`(provider.rs:61)、`VenueProvider`(:144)、`ExchangeRegistry::ctp_provider`(registry.rs:42)；`MemoryTables`(trading-store/memory.rs:26)、`AppState`(state.rs:88)；W28 已归档 `@e91062b`（role=observer/多连接/只读白名单/tests/south_ws.rs，L2 通过）。
- 扩展：`SouthCommand` 增 `underlying`；`ClientEvent` 增 `underlying/options:Option<Vec<OptionChainEntry>>`；`InstrumentInfo`(core/event.rs:193)+`on_rsp_qry_instrument`(gateway/spi.rs:202) 补 StrikePrice/OptionsType/ExpireDate/UnderlyingInstrID（缺省容错，不靠合约名解析）；`InstrumentDir` 增 `trading_options_for(product)`（OPTIONS∧is_trading∧product_id）；`ctp/market.rs` 订阅并集加期权、tick 路由写 `OptionQuoteTable`、断线清表；`VenueProvider::option_chain_source()`(默认 None，CTP 覆盖)；`state.rs` 装配；`venue_config.rs` 增 `[option_chain]`；`config/venue.toml(.example)` 注释；trading-service 新 `option_chain.rs`（查询/订阅推送/快照落盘）。
- 新建：`OptionChainEntry`、`OptionQuoteTable`、`OptionInterest`、`OptionChainSource` trait、trading-store 期权快照 CSV 写/保留清理；无新依赖（Cargo.lock 0 diff）。

## 协议口径

- `get_option_chain`（只读）：`{"option":"get_option_chain","exchange":"ctp","underlying":"rb"}`；应答 `type="option_chain"`,`exchange`,`underlying`,`trading_day`,`options[]`；元素 `instrument,exchange,underlying,expiry,strike,option_type(call|put),bid_price,bid_volume,ask_price,ask_volume,last_price,open_interest,update_time`；无 tick 字段为 null（不编造）；目录未就绪/不支持返回 error 帧；exchange 仅 ctp（缺省 ctp）。
- `subscribe_option_chain`/`unsubscribe_option_chain`：按(连接,underlying)登记；立即回 ack+当前快照，之后按 `push_interval_ms`(默认 1000) 合并变更直连推 `option_chain`；observer 同样可读、推送直连不入 hub；断连/退订释放。
- 每日快照：`<data>/option-chain/YYYYMMDD/<underlying>.csv`（表头=上述元素+`trading_day,snapshot_time`，临时文件+原子替换）；`[option_chain]`：`enabled=true`,`products=["rb","cu"]`,`snapshot_interval="60m"`（当日多次覆盖仍每日≥1份）,`retain_days=30`（写时清旧日期目录）；无行情照写表头/null 不编造。

## 实施步骤（TDD，先红后绿）

1. W28 observer：cherry-pick `e91062b`（含其文档/tests）到本分支并解冲突，回归 `tests/south_ws.rs`；新只读命令纳入 observer 白名单，写/订阅K线仍拒。
2. 内核/CTP：OptionQuoteTable/OptionInterest/InstrumentDir 期权筛选/InstrumentInfo 元数据/market 订阅+tick 路由+断线清表（纯函数单测 + `--features ctp` 单测）。
3. 服务侧：协议结构、OptionChainSource 路由与 CTP 实现、get/subscribe/unsubscribe（observer 直连）、快照任务+CSV store、AppState/venue_config 装配；假 source 真实 WS 端口集成测试 + 快照/保留测试。
4. 文档：`docs/策略端ws接口文档.md`（命令/字段/示例/observer/快照）、`docs/服务端与客户端连接.md`（若 W28 未含）；`venue.toml` 注释。
5. CRG：改后 `code-review-graph update` + `detect-changes --brief`；证据落 `.work/`（不提交）。

## 约束核对表

| # | 验收项 | 落点 |
|---|---|---|
| 1 | 只读期权链查询：标的→合约+买一/卖一/量/持仓/更新时间；复用鉴权/只读约定；协议文档 | get/subscribe_option_chain + 协议/文档 + south_ws 测试 |
| 2 | 复用 CTP 前置/账号经 MdApi 订阅期权合约；登录/重连/超时/无行情如实空/错误 | 同一 run_md_session/MdHandle 订阅并集；断线清表；CTP 单测 |
| 3 | 每日快照按配置周期落盘≥1份；格式/路径/保留策略文档化 | 快照任务+CSV store+`[option_chain]`+文档+测试 |
| 4 | 只读零下单：无下单/撤单出口；不改交易路径/实盘配置；不增 CTP 账号；不动线上 | 仅读目录/行情表；observer 拒写；无账号/配置改动 |
| 7 | 门禁证据：CRG build/update；WSL fmt/clippy/test/build；audit；≤1KB；L2 | 验证命令 + `.work/` |

## 验证命令（WSL）

WSL：`cargo fmt --all -- --check`；`cargo clippy --workspace --all-targets [--features ctp] -- -D warnings`；`cargo test --workspace [--features ctp]`；`cargo build --workspace`；`cargo build --features ctp -p trading-service --bins`；Win `cargo-audit audit --no-fetch --file Cargo.lock`。

## 风险 / 待确认

- ctp-specs CSV 无期权元数据列：预热前仅返回已有字段不猜。
- `InstrumentInfo` 增字段牵动测试夹具；`--features ctp` 必跑（默认亦绿）。
- 不改下单/K线/仓位路径；observer 沿用 W28 `role` 不入签名口径。

## 修订

- dev 完成：cherry-pick W28 `e91062b`（`8af14dd`）；实现 CTP 期权订阅并集/目录筛选/OptionQuoteTable/OptionInterest/南向三命令（observer 可读直推）/[option_chain]/快照 CSV/文档。
- 证据：fmt/clippy/test/build(×2) exit 0；audit 15v+7w；Cargo.lock 0 diff；CRG 37 文件 0.91；WSL 缺 libclang，解压 `~/.local/libclang` 设 `LIBCLANG_PATH`。
