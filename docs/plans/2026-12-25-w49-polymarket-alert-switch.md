# W49 Polymarket 告警独立开关实现计划

## 目标与约束

主人 2026-12-25 拍板：只保留 deribit、ctp 告警，其他交易所（含 polymarket）一律静默。
基线 `68e689a`（origin/main）。分支 `feat/w49-polymarket-alert-switch`。
不碰生产/实盘配置、不读取或落盘 key、不 force push、不合 main、不部署。

## 现状与复用结论（CRG 图谱 68e689a）

- `NotifyConfig` / `NotifySection` / `from_section` / `to_profiles` 均在
  `crates/trading-service/src/venue_config.rs`；现有两键 `deribit_roi_alert_threshold_pct`、
  `ctp_roi_alert_threshold_pct` 为百分数 `f64`，`to_profiles` 转比率 `Decimal`，
  `from_section` 对 `inf/nan` 启动期 fail-fast。
- `NotifyProfiles::from_config(deribit_roi, ctp_roi)` 在
  `crates/trading-service/src/notify/profile.rs`，polymarket 档案硬编码
  `alert_threshold: Some(deribit_roi)`；`report.rs::roi_alert_groups` 已按档案阈值过滤，
  未登记交易所走默认档案（`None`）。
- 图谱 `callers_of(from_config)` + 文本核对共 6 处调用点：
  `lib.rs:178`（测试装配）、`venue_config.rs:143`、`notify/mod.rs:679`（测试默认档案）、
  `notify/report.rs:669`（测试 helper）、`profile.rs` 测试。
- M1/E2E（44ecf2a 体系 `tests/e2e`、`tests/blackbox`）无 notify/alert/polymarket
  告警路径；`report.rs` 的 `pm_roi_alert_uses_registered_exchange_label` 是 polymarket
  告警路径的直接回归用例。
- 复用既有配置解析、档案注册表和 `roi_alert_groups`，不新建抽象/模块。

## 改动文件

1. `crates/trading-service/src/venue_config.rs`
   - `NotifyConfig` 增 `pub polymarket_roi_alert_threshold_pct: Option<f64>`，`Default` 为 `None`。
   - `NotifySection` 增同名 `Option<f64>` 反序列化键。
   - `from_section` 读取该键；`Some(v)` 时 `v.is_finite()` 校验，非法 `anyhow::bail!`
     报错含键名与值；`None` 直通。
   - `to_profiles` 传 `self.polymarket_roi_alert_threshold_pct.map(ratio)`（None→None）。
   - 单测：缺省断言 None；解析 -20；fail-fast 表加 nan/inf；to_profiles 断言
     Some(-20)→Some(-0.20) 与 None→None；`NotifyConfig` 字面量测试补字段。
2. `crates/trading-service/src/notify/profile.rs`
   - `from_config` 签名扩为
     `(deribit_roi: Decimal, ctp_roi: Decimal, polymarket_roi: Option<Decimal>)`。
   - polymarket 档案 `alert_threshold: polymarket_roi`，注释改为独立配置、缺省不告警；
     deribit/ctp/ctp-leg 行为与口径完全不变。
   - 单测：默认不配置→polymarket 静默（None）；配置 -20→告警 -0.20 且保留快照播报等字段；
     其余用例传入 `None` 或独立值。
3. `crates/trading-service/src/lib.rs`
   - `:178` 测试装配 `from_config` 增 `None`（生产默认 polymarket 静默）。
4. `crates/trading-service/src/notify/mod.rs`
   - `:679` 测试 `default_profiles` 增 `None`。
5. `crates/trading-service/src/notify/report.rs`
   - 测试 helper `profiles` 增 `None`，新增带 polymarket 阈值的 helper。
   - `pm_roi_alert_uses_registered_exchange_label` 显式配置 `-0.20` 验证告警路径仍通；
     新增默认未配置时仅播报、不出 ROI 告警的回归用例。
6. `config/venue.toml`
   - `[notify]` 段补注释示例 `# polymarket_roi_alert_threshold_pct = -20  # 不填=不告警`
     并说明与 deribit/ctp 独立、默认不告警。
7. `docs/plans/2026-12-25-w49-polymarket-alert-switch.md`
   - 本计划（≤6KB）。

## 测试与验证（WSL 工具链）

在 `wsl -e bash -lc 'cd /mnt/d/orcaworkspaces/trading_service_rust/w49-polymarket-alert-switch && ...'` 下执行：

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace -- --test-threads=2
```

另跑聚焦用例：`cargo test -p trading-service notify::`、`cargo test -p trading-service venue_config`。
CRG commit 后执行 update / detect_changes（不提交 `.code-review-graph/`）。
证据写 zkprojects `pr3f/r2c/2026-12-25/W49-证据-2026-12-25.md`（≤4KB）并提交推送 origin main。

## 风险与回滚

- 行为变更：未配置新键时 polymarket 不再参与告警，符合主人要求；运维无需改现存 venue.toml。
- 签名变更遗漏调用点会编译失败，靠 clippy/test 全量门禁兜底。
- 回滚：revert 本分支提交即可；无数据迁移与外部依赖。

## 验收

- [ ] 缺省 None = polymarket 不告警；配置有限值生效；inf/nan 启动失败。
- [ ] deribit/ctp/ctp-leg 档案与阈值行为不变。
- [ ] fmt / clippy -D warnings / cargo test --workspace 全绿。
- [ ] 证据归档与回执完成。
