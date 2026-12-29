//! 期权链只读导出服务：查询、订阅推送（合并变更直连）与每日快照落盘。
//!
//! 只读零下单：只消费 `OptionChainSource`（CTP 合约目录 + 期权行情表）与
//! `OptionInterest`（通知 CTP 行情线程把对应期权合约并入同一 MdApi 订阅并集），
//! 不触碰任何下单/撤单/改单路径。

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use trading_core::option::{OptionInterest, OptionQuoteTable};
use trading_core::protocol::{ClientEvent, OptionChainEntry};
use trading_exchange::registry::ExchangeRegistry;

use crate::hub::ClientSink;
use crate::venue_config::OptionChainConfig;

/// 期权链唯一支持的交易所规范名（缺省 ctp）。
pub const OPTION_CHAIN_EXCHANGE: &str = "ctp";
/// 快照任务在 `OptionInterest` 中的 owner 名。
pub const SNAPSHOT_OWNER: &str = "snapshot";

/// 一次期权链查询/推送的载荷（服务层组装为 `ClientEvent::option_chain`）。
#[derive(Debug, Clone, PartialEq)]
pub struct OptionChainPayload {
    pub exchange: String,
    pub underlying: String,
    pub trading_day: String,
    pub options: Vec<OptionChainEntry>,
}

/// 单条连接的期权链订阅状态。
struct ConnSubs {
    strategy: String,
    sink: ClientSink,
    /// underlying → 上次推送时的行情表版本号（用于合并变更）。
    underlyings: BTreeMap<String, u64>,
}

/// 期权链服务（进程一份，廉价 Arc 共享）。
pub struct OptionChainService {
    registry: Arc<ExchangeRegistry>,
    quotes: Arc<OptionQuoteTable>,
    interest: Arc<OptionInterest>,
    data_dir: PathBuf,
    config: OptionChainConfig,
    subs: Mutex<HashMap<u64, ConnSubs>>,
}

impl OptionChainService {
    pub fn new(
        registry: Arc<ExchangeRegistry>,
        quotes: Arc<OptionQuoteTable>,
        interest: Arc<OptionInterest>,
        data_dir: PathBuf,
        config: OptionChainConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            quotes,
            interest,
            data_dir,
            config,
            subs: Mutex::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> &OptionChainConfig {
        &self.config
    }

    /// 校验并归一 exchange：空缺省 ctp；仅支持 ctp。
    pub fn validate_exchange(exchange: &str) -> Result<String, String> {
        let exchange = exchange.trim();
        let exchange = if exchange.is_empty() {
            OPTION_CHAIN_EXCHANGE
        } else {
            exchange
        };
        if exchange != OPTION_CHAIN_EXCHANGE {
            return Err(format!("期权链暂不支持交易所 `{exchange}`"));
        }
        Ok(exchange.to_string())
    }

    fn source(
        &self,
        exchange: &str,
    ) -> Result<Arc<dyn trading_exchange::option_chain::OptionChainSource>, String> {
        self.registry
            .option_chain_source(exchange)
            .ok_or_else(|| format!("期权链暂不支持交易所 `{exchange}`（未启用 CTP 或未注册）"))
    }

    /// 当前北京时间自然日 `YYYYMMDD`（快照目录/兜底交易日）。
    fn today_beijing() -> String {
        use chrono::FixedOffset;
        let tz = FixedOffset::east_opt(8 * 3600).expect("UTC+8 固定偏移合法");
        chrono::Utc::now()
            .with_timezone(&tz)
            .format("%Y%m%d")
            .to_string()
    }

    /// 从期权链元素对应行情行取最新交易日；无 tick 时回退 `fallback`。
    fn trading_day_for(&self, entries: &[OptionChainEntry], fallback: &str) -> String {
        entries
            .iter()
            .filter_map(|e| self.quotes.get(&e.instrument))
            .filter_map(|q| q.trading_day)
            .filter(|d| !d.trim().is_empty())
            .max()
            .unwrap_or_else(|| fallback.to_string())
    }

    /// 只读查询某标的期权链（目录未就绪/不支持返回错误文案）。
    pub fn query(&self, exchange: &str, underlying: &str) -> Result<OptionChainPayload, String> {
        let exchange = Self::validate_exchange(exchange)?;
        let underlying = underlying.trim();
        if underlying.is_empty() {
            return Err("期权链查询需要 underlying".to_string());
        }
        let source = self.source(&exchange)?;
        let options = source
            .option_chain(underlying)
            .map_err(|e| format!("期权链查询失败：{e}"))?;
        let trading_day = self.trading_day_for(&options, &Self::today_beijing());
        Ok(OptionChainPayload {
            exchange,
            underlying: underlying.to_string(),
            trading_day,
            options,
        })
    }

    /// 订阅某连接对某标的期权链的兴趣：立即返回当前快照，后续变更由推送任务合并直连推送。
    pub fn subscribe(
        &self,
        conn_id: u64,
        strategy: &str,
        sink: ClientSink,
        exchange: &str,
        underlying: &str,
    ) -> Result<OptionChainPayload, String> {
        let exchange = Self::validate_exchange(exchange)?;
        let underlying = underlying.trim();
        if underlying.is_empty() {
            return Err("subscribe_option_chain 需要 underlying".to_string());
        }
        // 先查询校验（目录未就绪/不支持直接报错，不登记任何兴趣）。
        let version_before = self.quotes.version();
        let source = self.source(&exchange)?;
        let options = source
            .option_chain(underlying)
            .map_err(|e| format!("期权链订阅失败：{e}"))?;
        let trading_day = self.trading_day_for(&options, &Self::today_beijing());
        let owner = format!("conn:{conn_id}");
        self.interest.register(&owner, underlying);
        let mut subs = self.subs.lock().unwrap_or_else(|e| e.into_inner());
        let conn = subs.entry(conn_id).or_insert_with(|| ConnSubs {
            strategy: strategy.to_string(),
            sink: sink.clone(),
            underlyings: BTreeMap::new(),
        });
        conn.strategy = strategy.to_string();
        conn.sink = sink;
        conn.underlyings
            .insert(underlying.to_string(), version_before);
        Ok(OptionChainPayload {
            exchange,
            underlying: underlying.to_string(),
            trading_day,
            options,
        })
    }

    /// 退订某连接对某标的期权链的兴趣；返回该订阅此前是否存在。
    pub fn unsubscribe(&self, conn_id: u64, underlying: &str) -> bool {
        let underlying = underlying.trim();
        let owner = format!("conn:{conn_id}");
        self.interest.unregister(&owner, underlying);
        let mut subs = self.subs.lock().unwrap_or_else(|e| e.into_inner());
        let existed = subs
            .get_mut(&conn_id)
            .is_some_and(|c| c.underlyings.remove(underlying).is_some());
        if subs.get(&conn_id).is_some_and(|c| c.underlyings.is_empty()) {
            subs.remove(&conn_id);
        }
        existed
    }

    /// 连接断开：释放该连接全部期权链订阅与兴趣登记。
    pub fn disconnect(&self, conn_id: u64) {
        let owner = format!("conn:{conn_id}");
        self.interest.release_owner(&owner);
        let mut subs = self.subs.lock().unwrap_or_else(|e| e.into_inner());
        subs.remove(&conn_id);
    }

    /// 当前订阅连接数（诊断/测试用）。
    pub fn subscriber_count(&self) -> usize {
        self.subs.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// 启动推送任务：按 `push_interval_ms` 合并变更，直连推给各订阅连接（不入 hub）。
    pub fn spawn_push_task(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let interval = Duration::from_millis(self.config.push_interval_ms.max(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(svc) = weak.upgrade() else {
                    break;
                };
                svc.push_changed().await;
            }
        });
    }

    /// 检查行情表版本变化并推送最新期权链（同周期多次 tick 合并为一帧）。
    pub async fn push_changed(&self) {
        let current_version = self.quotes.version();
        // 收集待推送项（锁内只拷贝句柄，不跨 await 持锁）。
        let work: Vec<(u64, String, ClientSink, String, u64)> = {
            let subs = self.subs.lock().unwrap_or_else(|e| e.into_inner());
            let mut out = Vec::new();
            for (conn_id, conn) in subs.iter() {
                for (underlying, last_version) in &conn.underlyings {
                    if *last_version != current_version {
                        out.push((
                            *conn_id,
                            conn.strategy.clone(),
                            conn.sink.clone(),
                            underlying.clone(),
                            current_version,
                        ));
                    }
                }
            }
            out
        };
        for (conn_id, strategy, sink, underlying, version) in work {
            let Ok(payload) = self.query(OPTION_CHAIN_EXCHANGE, &underlying) else {
                continue;
            };
            let ev = ClientEvent::option_chain(
                payload.exchange,
                payload.underlying,
                payload.trading_day,
                payload.options,
            );
            let Ok(json) = serde_json::to_string(&ev) else {
                continue;
            };
            if let Err(e) = sink.send_text(json).await {
                tracing::warn!(strategy = %strategy, error = %e, "期权链推送失败");
                continue;
            }
            let mut subs = self.subs.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(conn) = subs.get_mut(&conn_id) {
                if let Some(slot) = conn.underlyings.get_mut(&underlying) {
                    if *slot <= version {
                        *slot = version;
                    }
                }
            }
        }
    }

    /// 写一轮每日快照（配置的每个标的各一份；目录未就绪/无数据源跳过并记日志）。
    pub fn snapshot_all(&self, day: &str, snapshot_time: &str) -> Vec<anyhow::Result<PathBuf>> {
        let mut out = Vec::new();
        let Some(source) = self.registry.option_chain_source(OPTION_CHAIN_EXCHANGE) else {
            tracing::warn!("期权链快照跳过：未启用 CTP 期权链数据源");
            return out;
        };
        for product in &self.config.products {
            match source.option_chain(product) {
                Ok(entries) => {
                    let trading_day = self.trading_day_for(&entries, day);
                    let res = trading_store::option_chain::write_snapshot(
                        &self.data_dir,
                        day,
                        product,
                        &trading_day,
                        snapshot_time,
                        &entries,
                    );
                    match &res {
                        Ok(path) => {
                            tracing::info!(product = %product, path = %path.display(), rows = entries.len(), "期权链每日快照已落盘");
                            if let Err(e) = trading_store::option_chain::cleanup_old_days(
                                &self.data_dir,
                                day,
                                self.config.retain_days,
                            ) {
                                tracing::warn!(error = %e, "期权链旧快照清理失败");
                            }
                        }
                        Err(e) => {
                            tracing::warn!(product = %product, error = %e, "期权链快照写盘失败")
                        }
                    }
                    out.push(res);
                }
                Err(e) => {
                    tracing::warn!(product = %product, error = %e, "期权链快照跳过：合约目录未就绪");
                }
            }
        }
        out
    }

    /// 以当前北京时间/UTC 时间写一轮快照。
    pub fn snapshot_now(&self) -> Vec<anyhow::Result<PathBuf>> {
        let day = Self::today_beijing();
        let snapshot_time = chrono::Utc::now().to_rfc3339();
        self.snapshot_all(&day, &snapshot_time)
    }

    /// 启动每日快照任务：登记配置标的兴趣（供 CTP 订阅），启动即写一份，之后按周期覆盖。
    pub fn start_snapshot_task(self: &Arc<Self>, stop: Arc<AtomicBool>) {
        if !self.config.enabled {
            tracing::info!("[option_chain] enabled=false，每日快照任务不启动");
            return;
        }
        for product in &self.config.products {
            self.interest.register(SNAPSHOT_OWNER, product);
        }
        let svc = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(svc.config.snapshot_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let worker = Arc::clone(&svc);
                let _ = tokio::task::spawn_blocking(move || {
                    worker.snapshot_now();
                })
                .await;
            }
            svc.interest.release_owner(SNAPSHOT_OWNER);
        });
    }
}
