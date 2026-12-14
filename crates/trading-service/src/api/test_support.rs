//! crate 内单测支撑：委托 `crate::testkit` 的轻量装配，并额外持有临时目录句柄
//! 与重启/跨日用例需要的目录、账户文件路径与测试时钟句柄。
//!
//! 仅编译进测试。装配逻辑统一收口在 [`crate::testkit::assemble_app_with_venue`]，
//! 集成测试（`tests/`）与 crate 内单测走同一路径，避免两套装配漂移。

use std::sync::Arc;

use axum::Router;
use store_core::MockClock;
use tempfile::TempDir;

use crate::state::AppState;

/// account.csv 表头（与生产一致：新 7 列，6 公共列 + credentials）。
pub const ACCOUNT_HEADER: &str = crate::testkit::ACCOUNT_HEADER;

/// 已装配的测试应用 + 其临时目录（保留句柄防止目录提前清理）。
pub struct TestApp {
    pub router: Router,
    pub state: AppState,
    pub _dir: TempDir,
    /// 数据目录（重启恢复/热加载用例需按同路径二次 bootstrap）。
    pub dir: std::path::PathBuf,
    /// 账户 CSV 路径（热加载用例改写后调 accounts.reload()）。
    pub account_csv: std::path::PathBuf,
    /// 账户主密钥路径。
    pub account_key: std::path::PathBuf,
    /// 测试时钟（跨日用例需 set/advance 后驱动 store tick）。
    pub clock: Arc<MockClock>,
}

/// 用给定 account.csv 内容（不含表头）起应用；传 `""` 表示空账户表。
pub async fn app_with_accounts(csv_body: &str) -> TestApp {
    app_with_accounts_and_venue(csv_body, crate::venue_config::default_configs()).await
}

/// 同上，另注入 venue 配置（Polymarket 等端点覆盖到本地 mock server 用）。
pub async fn app_with_accounts_and_venue(
    csv_body: &str,
    venue: crate::venue_config::LoadedVenueConfigs,
) -> TestApp {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    let lite = crate::testkit::app_with_accounts_and_venue(&path, csv_body, venue).await;
    TestApp {
        router: lite.router,
        state: lite.state,
        _dir: dir,
        dir: path.clone(),
        account_csv: path.join("account.csv"),
        account_key: path.join("account.key"),
        clock: lite.clock,
    }
}

/// 在随机本地端口起南向 WS 服务，返回可连接的 `/ws` 地址。
/// 服务跑在后台 task，随测试结束自然终止。
pub async fn serve_south_ws(state: &AppState) -> String {
    crate::testkit::serve_south_ws(state).await
}
