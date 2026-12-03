//! 停机触发与收尾预算。
//!
//! `tokio::signal::ctrl_c()` 只覆盖 SIGINT；生产用 `systemctl restart/stop`
//! 发的是 **SIGTERM**，此前会直接按默认动作杀进程，跳过「市场侧收口 →
//! K线最后一刷 → store 落盘」的优雅序列（最多丢一个 `flush_interval` 的
//! 订单/仓位/规则变更与未闭 1m 桶）。
//!
//! 本模块把「等待任一终止信号」与「收尾限时」抽成可注入、可测的形状：
//! 信号源以参数传入（生产是真实信号，测试用可控 future），两条信号流入
//! 同一点；收尾整体带预算，防 `join_flush` 在柜台无响应时卡死到 systemd
//! 的 `TimeoutStopSec` 被 SIGKILL（那样就白做了）。

use std::time::Duration;

/// 停机触发原因（仅用于日志与测试断言）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// SIGINT（终端 Ctrl-C）。
    CtrlC,
    /// SIGTERM（systemctl restart/stop、容器编排停容器）。
    SigTerm,
}

/// 收尾预算：超过即放弃等待并退出（systemd 默认 `TimeoutStopSec=90s`，
/// 留足余量；正常收口在秒级）。
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(20);

/// 收尾结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownOutcome {
    /// 预算内完成。
    Done,
    /// 预算耗尽（已尽力，可能仍有未落盘变更）。
    TimedOut,
}

/// 生产用 SIGTERM 流：unix 上订阅真实信号；其它平台或注册失败退化为永不触发
/// （`wait_for_stop` 仍监听 ctrl_c，行为与旧版一致）。
pub async fn sigterm_stream() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sig) = signal(SignalKind::terminate()) {
            let _ = sig.recv().await;
            return;
        }
        // 注册失败（极罕见：句柄耗尽）→ 落到下方 pending，不阻断停机监听。
        tracing::warn!("SIGTERM handler registration failed; falling back to SIGINT only");
    }
    std::future::pending::<()>().await;
}

/// 等待任一终止信号，返回触发原因。
///
/// 两个信号源以参数注入：生产传 `tokio::signal::ctrl_c()` 与真实 SIGTERM 流，
/// 测试传可控 future。先到者胜；两条路径此后共用同一个收尾序列。
pub async fn wait_for_stop<C, T>(ctrl_c: C, sigterm: T) -> StopReason
where
    C: std::future::Future<Output = std::io::Result<()>>,
    T: std::future::Future<Output = ()>,
{
    tokio::select! {
        _ = ctrl_c => StopReason::CtrlC,
        _ = sigterm => StopReason::SigTerm,
    }
}

/// 在预算内跑完收尾；超时返回 [`ShutdownOutcome::TimedOut`]（不 panic）。
///
/// 收尾里的 `join_flush` 可能因柜台无响应而长等，超时保护让进程在 systemd
/// SIGKILL 之前主动退出，已完成的落盘不受影响。
pub async fn run_graceful<F>(budget: Duration, finish: F) -> ShutdownOutcome
where
    F: std::future::Future<Output = ()>,
{
    match tokio::time::timeout(budget, finish).await {
        Ok(()) => ShutdownOutcome::Done,
        Err(_) => ShutdownOutcome::TimedOut,
    }
}

/// 两段式收尾：`bounded`（停连接/CTP 收口/K线最后一刷）受预算限制，
/// `persist`（store 全量落盘）**不受预算限制、必定执行**。
///
/// 原因：`bounded` 被超时 drop 时副作用已生效（线程已置停机标志），此时
/// 若再跳过 store 落盘，就出现"通知了所有线程停下、却没兜底落盘"的最坏
/// 状态——比旧行为更糟。落盘本身很短（≤一次快照写），值得始终执行。
pub async fn run_shutdown<B, P>(budget: Duration, bounded: B, persist: P) -> ShutdownOutcome
where
    B: std::future::Future<Output = ()>,
    P: std::future::Future<Output = ()>,
{
    let bounded_outcome = run_graceful(budget, bounded).await;
    // 无论 bounded 是否超时，persist 都要跑完。
    persist.await;
    bounded_outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    /// 永不就绪的 SIGINT 源（模拟"该信号未到达"）。
    fn never_ctrl_c() -> impl std::future::Future<Output = io::Result<()>> {
        std::future::pending()
    }
    /// 永不就绪的 SIGTERM 源。
    fn never_term() -> impl std::future::Future<Output = ()> {
        std::future::pending()
    }

    #[tokio::test]
    async fn ctrl_c_reaches_stop_point() {
        // SIGINT 到达 → 同一停机点返回 CtrlC。
        let ctrl = async { Ok::<(), io::Error>(()) };
        assert_eq!(wait_for_stop(ctrl, never_term()).await, StopReason::CtrlC);
    }

    #[tokio::test]
    async fn sigterm_reaches_same_stop_point() {
        // SIGTERM 到达 → 同一停机点返回 SigTerm（此前该路径直接杀进程）。
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let term = async {
            let _ = rx.await;
        };
        tx.send(()).unwrap();
        assert_eq!(
            wait_for_stop(never_ctrl_c(), term).await,
            StopReason::SigTerm
        );
    }

    #[tokio::test]
    async fn graceful_finishes_within_budget() {
        let outcome = run_graceful(Duration::from_millis(500), async {}).await;
        assert_eq!(outcome, ShutdownOutcome::Done);
    }

    #[tokio::test]
    async fn graceful_gives_up_when_budget_exhausted() {
        // 收尾卡住（如 CTP 前置无响应）→ 到点返回 TimedOut，绝不无限等待。
        let stuck = async { std::future::pending::<()>().await };
        let outcome = run_graceful(Duration::from_millis(50), stuck).await;
        assert_eq!(outcome, ShutdownOutcome::TimedOut);
    }

    #[tokio::test]
    async fn shutdown_persists_after_bounded_part_finishes() {
        let persisted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&persisted);
        let outcome = run_shutdown(Duration::from_millis(200), async {}, async move {
            flag.store(true, std::sync::atomic::Ordering::SeqCst)
        })
        .await;
        assert_eq!(outcome, ShutdownOutcome::Done);
        assert!(persisted.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn store_persist_runs_even_when_bounded_part_times_out() {
        // 关键回归：K线/CTP join 卡死耗尽预算时，store 落盘**仍必须执行**
        // （它是订单/仓位/规则不丢的最后防线）。
        let persisted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&persisted);
        let stuck = async { std::future::pending::<()>().await };
        let outcome = run_shutdown(Duration::from_millis(50), stuck, async move {
            flag.store(true, std::sync::atomic::Ordering::SeqCst)
        })
        .await;
        assert_eq!(outcome, ShutdownOutcome::TimedOut);
        assert!(
            persisted.load(std::sync::atomic::Ordering::SeqCst),
            "预算超时不得跳过 store 落盘"
        );
    }
}
