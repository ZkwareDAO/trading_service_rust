//! 余额每小时通知（**纯通知、无业务操作**）。
//!
//! 每小时整点遍历活动账户，按产品（deribit=option / polymarket=spot / 其余 futures）
//! 经注册表构造交易所主体并调用 `get_balance()`，按账户渲染一条文本发飞书余额档。
//!
//! 字段口径（直接取 [`BalanceInfo`] 原值，不做换算；`None` 渲染为「—」不按 0）：
//! - `currency`：结算币种；
//! - `equity`：账户权益（含未实现盈亏）；
//! - `available`：可用资金；
//! - `margin_used`：占用保证金；
//! - `unrealized_pnl`：未实现盈亏；
//! - `update_ms`：交易所侧数据时间（UTC 毫秒）。
//!
//! 调度与 [`super::report::PositionReporter`] 同风格：整点对齐 + 1h interval +
//! `MissedTickBehavior::Delay`；单轮在途时下个 tick 跳过并 `warn!`（不堆积）；
//! 单账户/产品 unsupported 或失败仅 `warn!` 跳过，不中断其余。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use trading_exchange::api::BalanceInfo;
use trading_exchange::registry::ExchangeRegistry;
use trading_store::AccountManager;

use super::channel::{FeishuTier, NotifyKind};
use super::message::{fixed, MONEY_SCALE};
use super::report::millis_until_next_hour;
use super::NotifyHub;

/// 余额通知定时器（廉价 clone 句柄）。
#[derive(Clone)]
pub struct BalanceReporter {
    hub: NotifyHub,
    registry: Arc<ExchangeRegistry>,
    accounts: AccountManager,
    /// 单轮在途标记：防止上一轮未结束时新 tick 叠加发送。
    in_flight: Arc<AtomicBool>,
}

impl BalanceReporter {
    pub fn new(hub: NotifyHub, registry: Arc<ExchangeRegistry>, accounts: AccountManager) -> Self {
        Self {
            hub,
            registry,
            accounts,
            in_flight: Arc::new(AtomicBool::new(false)),
        }
    }

    /// 启动 1h 定时任务；整点对齐（与仓位播报同一口径）：先睡到下一个整点再跑首轮。
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let wait = millis_until_next_hour(chrono::Utc::now().timestamp_millis());
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let mut ticker = tokio::time::interval(Duration::from_secs(3600));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                self.run_once().await;
            }
        })
    }

    /// 单轮：逐活动账户按产品查余额并渲染发送；在途时直接跳过本轮。
    async fn run_once(&self) {
        let tier = NotifyKind::BalanceReport.tier();
        let Some(url) = self.hub.tier_url(tier, "余额通知") else {
            return;
        };
        let Some(_guard) = InFlightGuard::acquire(&self.in_flight) else {
            tracing::warn!("余额通知上一轮仍在进行，跳过本轮");
            return;
        };
        let mut senders = self.accounts.list_active_briefs();
        // 账户顺序稳定，方便日志与测试断言。
        senders.sort_by(|a, b| a.name.cmp(&b.name));
        for brief in senders {
            let mut rows = Vec::new();
            for product in products_for(&brief.exchange) {
                let api = match self
                    .registry
                    .connect(&brief.exchange, Some(product), &brief.name)
                {
                    Ok(api) => api,
                    Err(e) => {
                        tracing::warn!(
                            account = %brief.name,
                            exchange = %brief.exchange,
                            product,
                            error = %e,
                            "余额通知：构建交易所主体失败，跳过该产品"
                        );
                        continue;
                    }
                };
                match api.get_balance().await {
                    Ok(mut got) => rows.append(&mut got),
                    Err(e) => tracing::warn!(
                        account = %brief.name,
                        exchange = %brief.exchange,
                        product,
                        error = %e,
                        "余额通知：查询余额失败（含不支持），跳过该产品"
                    ),
                }
            }
            if rows.is_empty() {
                continue;
            }
            let content = render_balance(&brief.name, &brief.exchange, &rows);
            self.send(
                tier,
                url,
                content,
                &format!("余额通知({}@{})", brief.name, brief.exchange),
            );
        }
    }

    /// fire-and-forget 分段发送；失败只 `warn!`（NotifyHub 内部消化）。
    fn send(&self, tier: FeishuTier, url: &str, content: String, label: &str) {
        let hub = self.hub.clone();
        let url = url.to_string();
        let label = label.to_string();
        tokio::spawn(async move {
            hub.post_markdown_chunked(tier, &url, &content, &label)
                .await;
        });
    }
}

/// 账户所属交易所按产品依次尝试（与仓位播报口径一致）。
fn products_for(exchange: &str) -> &'static [&'static str] {
    match exchange {
        "deribit" => &["option"],
        // polymarket 份额是现货式持仓。
        "polymarket" => &["spot"],
        // binance/HL 等其余永续/期货。
        _ => &["futures"],
    }
}

/// 在途标记 RAII 守卫：无论正常返回或提前退出都会复位标记。
struct InFlightGuard<'a> {
    flag: &'a AtomicBool,
}

impl<'a> InFlightGuard<'a> {
    fn acquire(flag: &'a AtomicBool) -> Option<Self> {
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self { flag })
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

/// 渲染单账户余额通知文本；`None` 字段渲染为「—」，不得按 0 误导。
pub(crate) fn render_balance(account: &str, exchange: &str, rows: &[BalanceInfo]) -> String {
    let mut lines = vec![format!("**> {account}@{exchange} 余额通知**")];
    for row in rows {
        lines.push(format!("- 结算币种：{}", row.currency));
        lines.push(format!("  - 权益：{}", fixed(row.equity, MONEY_SCALE)));
        lines.push(format!("  - 可用：{}", fixed(row.available, MONEY_SCALE)));
        lines.push(format!(
            "  - 占用保证金：{}",
            format_optional(row.margin_used)
        ));
        lines.push(format!(
            "  - 未实现盈亏：{}",
            format_optional(row.unrealized_pnl)
        ));
        lines.push(format!(
            "  - 数据时间(UTC ms)：{}",
            row.update_ms
                .map(|v| v.to_string())
                .unwrap_or_else(|| "—".to_string())
        ));
    }
    lines.join("\n")
}

fn format_optional(value: Option<rust_decimal::Decimal>) -> String {
    value
        .map(|v| fixed(v, MONEY_SCALE))
        .unwrap_or_else(|| "—".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::str::FromStr;
    use std::sync::Mutex as StdMutex;

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn row(
        currency: &str,
        equity: &str,
        available: &str,
        margin_used: Option<&str>,
        unrealized_pnl: Option<&str>,
        update_ms: Option<i64>,
    ) -> BalanceInfo {
        BalanceInfo {
            currency: currency.to_string(),
            equity: dec(equity),
            available: dec(available),
            margin_used: margin_used.map(dec),
            unrealized_pnl: unrealized_pnl.map(dec),
            update_ms,
        }
    }

    // ---- 渲染口径 ----

    #[test]
    fn render_balance_renders_all_fields_and_none_as_dash() {
        let rows = vec![row("USDT", "1000.5", "800.25", None, None, None)];
        let text = render_balance("acct1", "binance", &rows);
        assert_eq!(
            text,
            "**> acct1@binance 余额通知**\n\
             - 结算币种：USDT\n\
             \x20 - 权益：1000.500000\n\
             \x20 - 可用：800.250000\n\
             \x20 - 占用保证金：—\n\
             \x20 - 未实现盈亏：—\n\
             \x20 - 数据时间(UTC ms)：—"
        );
        // None 不得被渲染成 0。
        assert!(!text.contains("占用保证金：0"));
        assert!(!text.contains("未实现盈亏：0"));
    }

    #[test]
    fn render_balance_multiple_currencies_with_values() {
        let rows = vec![
            row(
                "BTC",
                "1.5",
                "1.2",
                Some("0.1"),
                Some("-0.02"),
                Some(1_700_000_000_000),
            ),
            row(
                "ETH",
                "2",
                "1.8",
                Some("0.0"),
                Some("0.0"),
                Some(1_700_000_000_123),
            ),
        ];
        let text = render_balance("deribit1", "deribit", &rows);
        assert!(text.starts_with("**> deribit1@deribit 余额通知**"));
        assert!(text.contains("- 结算币种：BTC"));
        assert!(text.contains("- 结算币种：ETH"));
        assert!(text.contains("占用保证金：0.100000"));
        assert!(text.contains("未实现盈亏：-0.020000"));
        assert!(text.contains("数据时间(UTC ms)：1700000000000"));
        assert!(text.contains("数据时间(UTC ms)：1700000000123"));
    }

    #[test]
    fn products_follow_venue_convention() {
        assert_eq!(products_for("deribit"), &["option"]);
        assert_eq!(products_for("polymarket"), &["spot"]);
        assert_eq!(products_for("binance"), &["futures"]);
    }

    #[test]
    fn in_flight_guard_skips_concurrent_acquire_and_releases() {
        let flag = AtomicBool::new(false);
        let guard = InFlightGuard::acquire(&flag).expect("首次应获得");
        assert!(
            InFlightGuard::acquire(&flag).is_none(),
            "在途时第二次应跳过"
        );
        drop(guard);
        assert!(InFlightGuard::acquire(&flag).is_some(), "释放后可再次获得");
    }

    // ---- 调度与集成（stub provider + mock 飞书 sink） ----

    use trading_exchange::api::{
        ExchangeApi, OrderAck, OrderLookup, OrderRef, PlaceOrderRequest, PositionInfo,
        ReferencePrice,
    };
    use trading_exchange::provider::VenueProvider;

    /// 余额 stub：按 `mode` 返回固定余额、报 unsupported 或阻塞（在途测试用）。
    struct StubProvider {
        exchange: &'static str,
        mode: StubMode,
    }

    #[derive(Clone)]
    enum StubMode {
        Ok,
        Unsupported,
        Slow,
    }

    struct StubApi {
        exchange: &'static str,
        mode: StubMode,
    }

    #[async_trait::async_trait]
    impl ExchangeApi for StubApi {
        fn exchange(&self) -> &str {
            self.exchange
        }
        async fn place_order(&self, _: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
            anyhow::bail!("stub")
        }
        async fn cancel_order(&self, _: &str, _: &OrderRef) -> anyhow::Result<OrderAck> {
            anyhow::bail!("stub")
        }
        async fn query_order(&self, _: &str, _: &OrderRef) -> OrderLookup {
            OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(Vec::new())
        }
        async fn get_balance(&self) -> anyhow::Result<Vec<BalanceInfo>> {
            match self.mode {
                StubMode::Ok => Ok(vec![row(
                    "USDT",
                    "10",
                    "8",
                    Some("1"),
                    Some("0.5"),
                    Some(1),
                )]),
                StubMode::Unsupported => anyhow::bail!("stub 不支持账户余额查询"),
                StubMode::Slow => {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Ok(vec![row(
                        "USDT",
                        "10",
                        "8",
                        Some("1"),
                        Some("0.5"),
                        Some(1),
                    )])
                }
            }
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(&self, _: &str) -> anyhow::Result<ReferencePrice> {
            anyhow::bail!("stub")
        }
    }

    impl VenueProvider for StubProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange.trim() == self.exchange
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
            Ok(Arc::new(StubApi {
                exchange: self.exchange,
                mode: self.mode.clone(),
            }))
        }
    }

    async fn spawn_sink() -> (String, Arc<StdMutex<Vec<String>>>) {
        let got = Arc::new(StdMutex::new(Vec::<String>::new()));
        let app = axum::Router::new()
            .route(
                "/",
                axum::routing::post(
                    |axum::extract::State(g): axum::extract::State<Arc<StdMutex<Vec<String>>>>,
                     body: String| async move {
                        g.lock().unwrap().push(body);
                        r#"{"code":0,"msg":"ok"}"#
                    },
                ),
            )
            .with_state(Arc::clone(&got));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), got)
    }

    async fn reporter_with(
        exchange: &'static str,
        mode: StubMode,
    ) -> (BalanceReporter, Arc<StdMutex<Vec<String>>>, TestAppKeep) {
        let app = crate::api::test_support::app_with_accounts(&format!(
            "0,acct1,{exchange},0xaaa,0,0,0\n"
        ))
        .await;
        let (url, got) = spawn_sink().await;
        let channels =
            super::super::FeishuUrls::new(url.clone(), String::new(), String::new(), String::new());
        let hub = NotifyHub::new(
            reqwest::Client::new(),
            app.state.store.position_repo().unwrap(),
            app.state.store.rule_repo().unwrap(),
            Arc::new(app.state.accounts.clone()),
            channels,
            Arc::new(super::super::profile::NotifyProfiles::from_config(
                dec("-0.20"),
                dec("-0.20"),
                None,
            )),
        );
        let registry = Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
            StubProvider { exchange, mode },
        )]));
        let accounts = app.state.accounts.inner().clone();
        (
            BalanceReporter::new(hub, registry, accounts),
            got,
            TestAppKeep(app),
        )
    }

    /// 包装 TestApp 防临时目录提前清理（字段仅持有、不读取）。
    struct TestAppKeep(#[allow(dead_code)] crate::api::test_support::TestApp);

    #[tokio::test]
    async fn run_once_sends_one_message_per_account_to_balance_tier() {
        let (reporter, got, _keep) = reporter_with("binance", StubMode::Ok).await;
        reporter.run_once().await;
        for _ in 0..200 {
            if !got.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let frames = got.lock().unwrap();
        assert_eq!(frames.len(), 1, "单账户应只发一条");
        let v: serde_json::Value = serde_json::from_str(&frames[0]).unwrap();
        assert_eq!(v["msg_type"], "interactive");
        let text = v["card"]["elements"][0]["text"]["content"]
            .as_str()
            .unwrap();
        assert!(text.contains("acct1@binance 余额通知"));
        assert!(text.contains("- 结算币种：USDT"));
    }

    #[tokio::test]
    async fn run_once_skips_unsupported_venue_without_sending() {
        let (reporter, got, _keep) = reporter_with("binance", StubMode::Unsupported).await;
        reporter.run_once().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(got.lock().unwrap().is_empty(), "unsupported 应仅 warn 跳过");
    }

    #[tokio::test]
    async fn in_flight_round_does_not_stack() {
        let (reporter, got, _keep) = reporter_with("binance", StubMode::Slow).await;
        // 两个 run_once 并发：后到者看到在途标记应直接跳过。
        tokio::join!(reporter.run_once(), reporter.run_once());
        for _ in 0..200 {
            if !got.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(got.lock().unwrap().len(), 1, "在途轮不得叠加发送");
    }

    #[test]
    fn balance_hour_alignment_reuses_position_reporter_helper() {
        assert_eq!(
            millis_until_next_hour(3_600_000 * 10 + 1_800_000),
            1_800_000
        );
        assert_eq!(millis_until_next_hour(3_600_000 * 10), 3_600_000);
    }

    #[tokio::test]
    async fn run_once_missing_balance_tier_records_warn_instead_of_silent_return() {
        let (mut reporter, got, _keep) = reporter_with("binance", StubMode::Ok).await;
        reporter.hub.channels = super::super::FeishuUrls::new(
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        );
        reporter.run_once().await;
        reporter.run_once().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(got.lock().unwrap().is_empty(), "缺档不得外发");
        let now = chrono::Utc::now().timestamp_millis();
        assert_eq!(
            reporter
                .hub
                .channels
                .lookup_or_record_missing(NotifyKind::BalanceReport.tier(), now),
            Err(super::super::channel::MissingTierAction::Throttled),
            "首轮应已记录余额档缺档 WARN，重复轮次限频"
        );
    }
}
