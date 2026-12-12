//! xili-exchange（trading-service 包内二进制）：本地模拟交易所，**作为服务端**运行。
//!
//! * 监听一个固定本地端口（`--addr`，默认 127.0.0.1:9200），同时提供：
//!   - REST：下单/查单 `/orders`、撤单 `/orders/cancel`、持仓 `/positions`、
//!     历史 K线 `/klines`；
//!   - 账户事件 WS：`/ws`，trading-service 主动连入；
//!   - 行情 WS：`/market`，按订阅回放 `--kline-dir` 的 Bar CSV 与 `--tick-dir`
//!     的 CTP 15 列 tick（原始 tick + 聚合 1m bar 一并推送）；
//! * 受理订单后，按 `--order-fill-times/--order-fill-interval` 节奏把 PARTIAL/FILLED
//!   回报以 `{"type":"order_event","name":...,"event":{...}}` 广播给所有 `/ws` 连接；
//!   `--reject-rate/--reject-symbols/--reject-once` 可注入下单失败。
//!
//! trading-service 侧通过 `--exchange <name>=http://<addr>` 配置本地址并主动外连，
//! 方向与真实交易所一致（REST 下单 + 外向 WS 收回报），不再有反向注册。

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};
use tracing::{info, warn};
use trading_core::protocol::{
    OrderEvent, PositionSnapshot, RestAck, RestCancelOrder, RestPlaceOrder,
};
use trading_service::mock_market::{
    BarFileIndex, CtpTick, MarketBar, MarketTick, RejectPolicy, TickAggregator, TickFileIndex,
};

#[derive(Debug, Parser, Clone)]
#[command(name = "xili-exchange", version)]
struct Args {
    #[arg(long = "instance", alias = "mock_instance", default_value = "xili")]
    instance: String,
    #[arg(
        long = "order-fill-times",
        alias = "order_fill_times",
        default_value_t = 1
    )]
    order_fill_times: u32,
    #[arg(
        long = "order-fill-interval",
        alias = "order_fill_interval",
        default_value = "1s"
    )]
    order_fill_interval: String,
    #[arg(long = "price", alias = "mock_price", default_value = "80000")]
    price: String,
    /// REST + 账户事件 WS 的统一监听地址（trading-service 用 --exchange 指向它）。
    #[arg(long = "addr", default_value = "127.0.0.1:9200")]
    addr: String,
    /// 模拟交易所下单 REST 处理延迟（在 /orders 受理业务前 sleep）。
    #[arg(long = "rest-delay", alias = "rest_delay", default_value = "200ms")]
    rest_delay: String,
    /// 加密货币 1m Bar CSV 历史文件根目录（递归扫描，文件名即合约）；空=不供加密货币行情。
    #[arg(long = "kline-dir", alias = "kline_dir")]
    kline_dir: Option<String>,
    /// CTP 15 列历史 tick 文件根目录（递归扫描，文件名即合约）；空=不供 CTP 行情。
    #[arg(long = "tick-dir", alias = "tick_dir")]
    tick_dir: Option<String>,
    /// 行情回放每条之间的固定间隔（毫秒）；0=按历史时间戳与 --market-speed 回放。
    #[arg(
        long = "market-interval-ms",
        alias = "market_interval_ms",
        default_value_t = 100
    )]
    market_interval_ms: u64,
    /// 按时间戳回放时的倍速（仅 --market-interval-ms=0 生效）。
    #[arg(long = "market-speed", alias = "market_speed", default_value_t = 1.0)]
    market_speed: f64,
    /// 历史文件播完后是否从头循环（持续模拟实时前置）。
    #[arg(long = "market-loop", alias = "market_loop", default_value_t = true, action = clap::ArgAction::Set)]
    market_loop: bool,
    /// 每轮循环前等待（毫秒）：重推同一分钟前必须让服务端的分钟聚桶先关桶，
    /// 否则同一根 bar 会在桶内反复累积成超大帧。
    #[arg(
        long = "market-loop-pause-ms",
        alias = "market_loop_pause_ms",
        default_value_t = 2500
    )]
    market_loop_pause_ms: u64,
    /// 下单失败注入概率 [0,1]；0=不注入，1=全部拒绝。
    #[arg(long = "reject-rate", alias = "reject_rate", default_value_t = 0.0)]
    reject_rate: f64,
    /// 仅对这些合约注入拒单（逗号分隔，大小写不敏感）；空=全部合约。
    #[arg(long = "reject-symbols", alias = "reject_symbols", default_value = "")]
    reject_symbols: String,
    /// 只拒第一笔，之后恢复正常受理。
    #[arg(long = "reject-once", alias = "reject_once", default_value_t = false)]
    reject_once: bool,
}

#[derive(Debug, Clone)]
struct WorkingOrder {
    client_order_id: String,
    exchange_order_id: String,
    account: String,
    instrument: String,
    side: String,
    price: Decimal,
    quantity: Decimal,
    filled_quantity: Decimal,
    status: String,
}

#[derive(Clone)]
struct AppState {
    instance: String,
    fill_times: u32,
    fill_interval: Duration,
    price: Decimal,
    orders: Arc<DashMap<String, WorkingOrder>>,
    exchange_seq: Arc<AtomicU64>,
    /// 订单回报广播：每个 /ws 连接订阅一份。
    events: broadcast::Sender<String>,
    /// 下单 REST 入口的人为延迟（模拟交易所处理/网络 RTT）。
    rest_delay: Duration,
    /// 加密货币 1m K线文件索引（None=不供行情）。
    kline_index: Option<Arc<BarFileIndex>>,
    /// CTP tick 文件索引（None=不供行情）。
    tick_index: Option<Arc<TickFileIndex>>,
    /// 行情回放间隔；ZERO 表示按历史时间戳与 `market_speed` 回放。
    market_interval: Duration,
    market_speed: f64,
    market_loop: bool,
    /// 循环重推前的等待（见 `--market-loop-pause-ms`）。
    market_loop_pause: Duration,
    /// 下单失败注入。
    reject: Arc<RejectPolicy>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let args = Args::parse();
    let fill_times = args.order_fill_times.max(1);
    let fill_interval = trading_core::timeutil::parse_duration(&args.order_fill_interval)?;
    let rest_delay = trading_core::timeutil::parse_duration(&args.rest_delay)?;
    info!(?rest_delay, "xili-exchange REST place_order delay");
    let price = Decimal::from_str(&args.price)?;
    if args.market_interval_ms == 0 && args.market_speed <= 0.0 {
        anyhow::bail!(
            "--market-speed 必须 >0（当前 {}），或用 --market-interval-ms 指定间隔",
            args.market_speed
        );
    }
    let kline_index = match args
        .kline_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(dir) => Some(Arc::new(BarFileIndex::discover(std::path::Path::new(dir))?)),
        None => None,
    };
    let tick_index = match args
        .tick_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(dir) => Some(Arc::new(TickFileIndex::discover(std::path::Path::new(
            dir,
        ))?)),
        None => None,
    };
    let reject_symbols: Vec<String> = args
        .reject_symbols
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let reject = Arc::new(RejectPolicy::new(
        args.reject_rate,
        reject_symbols,
        args.reject_once,
    )?);
    info!(
        instance = %args.instance,
        addr = %args.addr,
        fill_times,
        ?fill_interval,
        kline_dir = ?args.kline_dir,
        tick_dir = ?args.tick_dir,
        market_interval_ms = args.market_interval_ms,
        market_speed = args.market_speed,
        market_loop = args.market_loop,
        market_loop_pause_ms = args.market_loop_pause_ms,
        reject_rate = args.reject_rate,
        "starting xili-exchange"
    );

    let (events, _) = broadcast::channel(256);
    let state = AppState {
        instance: args.instance.clone(),
        fill_times,
        fill_interval,
        price,
        orders: Arc::new(DashMap::new()),
        exchange_seq: Arc::new(AtomicU64::new(1)),
        events,
        rest_delay,
        kline_index,
        tick_index,
        market_interval: Duration::from_millis(args.market_interval_ms),
        market_speed: args.market_speed,
        market_loop: args.market_loop,
        market_loop_pause: Duration::from_millis(args.market_loop_pause_ms),
        reject,
    };

    let app = Router::new()
        .route("/orders", post(place_order).get(query_order))
        .route("/orders/cancel", post(cancel_order))
        .route("/positions", get(get_positions))
        .route("/klines", get(get_klines))
        .route("/ws", get(ws_handler))
        .route("/market", get(market_ws))
        .with_state(state);

    let listener = TcpListener::bind(&args.addr).await?;
    info!(
        "xili-exchange REST + account-event ws listening on http://{} (ws path /ws)",
        args.addr
    );
    axum::serve(listener, app).await?;
    Ok(())
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

/// 一条 trading-service 账户事件连接：把广播的订单回报推下去，同时排空对端帧以感知关闭。
async fn handle_ws(socket: WebSocket, state: AppState) {
    info!("trading-service connected (account-event ws)");
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.events.subscribe();
    loop {
        tokio::select! {
            biased;
            ev = rx.recv() => {
                match ev {
                    Ok(text) => {
                        if sender.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(skipped = n, "account-event consumer lagged, continuing");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            frame = receiver.next() => match frame {
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(Message::Ping(p))) => {
                    let _ = sender.send(Message::Pong(p)).await;
                }
                Some(Err(e)) => {
                    warn!(error = %e, "account-event ws read error");
                    break;
                }
                _ => {}
            },
        }
    }
    info!("trading-service disconnected (account-event ws)");
}

#[derive(serde::Deserialize)]
struct MarketSubscribe {
    #[serde(default)]
    symbols: Vec<String>,
}

async fn market_ws(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    ws.on_upgrade(move |socket| handle_market(socket, state))
}

#[derive(serde::Serialize)]
struct MarketMsg<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    bar: Option<&'a MarketBar>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tick: Option<&'a MarketTick>,
}

/// 一条 trading-service 行情连接：按订阅集合回放文件，向对端推 kline/tick 帧。
async fn handle_market(socket: WebSocket, state: AppState) {
    info!("trading-service connected (market ws)");
    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx) = mpsc::channel::<String>(2048);
    let mut tasks: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    loop {
        tokio::select! {
            biased;
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                if sender.send(Message::Text(msg.into())).await.is_err() {
                    break;
                }
            }
            frame = receiver.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    match serde_json::from_str::<MarketSubscribe>(&text) {
                        Ok(sub) => reconcile_market_tasks(&state, &sub.symbols, &tx, &mut tasks),
                        Err(e) => warn!(error = %e, payload = %text, "bad market subscribe frame"),
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = sender.send(Message::Pong(p)).await;
                }
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(e)) => {
                    warn!(error = %e, "market ws read error");
                    break;
                }
                _ => {}
            },
        }
    }
    for (_, handle) in tasks {
        handle.abort();
    }
    info!("trading-service disconnected (market ws)");
}

/// 把订阅符号解析成实际合约：Bar 与 tick 索引都按前缀展开，两边都没命中时
/// 保留原符号，交给分组流程报「无对应历史文件」。
fn expand_symbol(state: &AppState, symbol: &str) -> Vec<String> {
    let mut out: Vec<String> = state
        .kline_index
        .as_ref()
        .map(|index| index.expand(symbol))
        .unwrap_or_default();
    if let Some(index) = state.tick_index.as_ref() {
        out.extend(index.expand(symbol));
    }
    if out.is_empty() {
        return vec![symbol.trim().to_string()];
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// 按订阅项分组的回放计划：一个订阅项（`cu`）展开出的合约共享同一时间轴。
struct GroupPlan {
    key: String,
    members: Vec<GroupMemberPlan>,
}

struct GroupMemberPlan {
    symbol: String,
    from_tick: bool,
}

/// 把订阅符号按订阅项展开成实际合约（`cu` → cu2501/cu2512），同一合约只归
/// 首个命中组，避免跨组重复推送。
fn plan_market_groups(state: &AppState, symbols: &[String]) -> Vec<GroupPlan> {
    let mut claimed: BTreeSet<String> = BTreeSet::new();
    let mut plans = Vec::new();
    for raw in symbols {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let mut members = Vec::new();
        for symbol in expand_symbol(state, raw) {
            if !claimed.insert(symbol.clone()) {
                continue;
            }
            if state
                .kline_index
                .as_ref()
                .is_some_and(|i| i.contains(&symbol))
            {
                members.push(GroupMemberPlan {
                    symbol,
                    from_tick: false,
                });
            } else if state
                .tick_index
                .as_ref()
                .is_some_and(|i| i.contains(&symbol))
            {
                members.push(GroupMemberPlan {
                    symbol,
                    from_tick: true,
                });
            } else {
                warn!(%symbol, "订阅合约没有对应的历史文件");
            }
        }
        if members.is_empty() {
            continue;
        }
        plans.push(GroupPlan {
            key: format!("group:{raw}"),
            members,
        });
    }
    plans
}

fn reconcile_market_tasks(
    state: &AppState,
    symbols: &[String],
    tx: &mpsc::Sender<String>,
    tasks: &mut HashMap<String, tokio::task::JoinHandle<()>>,
) {
    let plans = plan_market_groups(state, symbols);
    let expected: BTreeSet<String> = plans.iter().map(|p| p.key.clone()).collect();
    tasks.retain(|key, handle| {
        if expected.contains(key) {
            true
        } else {
            handle.abort();
            false
        }
    });
    for plan in plans {
        if tasks.contains_key(&plan.key) {
            continue;
        }
        let key = plan.key.clone();
        let task_state = state.clone();
        let task_tx = tx.clone();
        tasks.insert(key, tokio::spawn(replay_group(task_state, plan, task_tx)));
    }
}

/// 已加载的一个合约：bar 按分钟索引，tick 来源额外保留原始逐笔用于推 tick 帧。
struct LoadedMember {
    bars: BTreeMap<i64, MarketBar>,
    ticks: Option<Vec<CtpTick>>,
    cursor: usize,
}

fn load_member(state: &AppState, plan: &GroupMemberPlan) -> Option<LoadedMember> {
    let mut bars = BTreeMap::new();
    let ticks = if plan.from_tick {
        let Some(index) = state.tick_index.as_ref() else {
            return None;
        };
        let ticks = match index.load(&plan.symbol) {
            Ok(ticks) => ticks,
            Err(e) => {
                warn!(symbol = %plan.symbol, error = %e, "读取 CTP tick CSV 失败，跳过该合约");
                return None;
            }
        };
        let mut agg = TickAggregator::new(state.instance.clone());
        for tick in &ticks {
            if let Some(bar) = agg.on_tick(tick) {
                bars.insert(bar.start_ms, bar);
            }
        }
        if let Some(bar) = agg.finish() {
            bars.insert(bar.start_ms, bar);
        }
        Some(ticks)
    } else {
        let Some(index) = state.kline_index.as_ref() else {
            return None;
        };
        match index.load(&plan.symbol) {
            Ok(loaded) => {
                for bar in loaded {
                    bars.insert(bar.start_ms, bar);
                }
            }
            Err(e) => {
                warn!(symbol = %plan.symbol, error = %e, "读取 Bar CSV 失败，跳过该合约");
                return None;
            }
        }
        None
    };
    if bars.is_empty() {
        warn!(symbol = %plan.symbol, "历史文件无数据，跳过该合约");
        return None;
    }
    Some(LoadedMember {
        bars,
        ticks,
        cursor: 0,
    })
}

/// 组回放：时间轴取组内所有合约 bar 起点（分钟桶）的交集，只有全部合约在
/// 同一分钟都有 K线时才一起推送；任一合约该分钟缺数据则整拍不推，等下一拍。
async fn replay_group(state: AppState, plan: GroupPlan, tx: mpsc::Sender<String>) {
    let mut members = Vec::new();
    for member in &plan.members {
        if let Some(loaded) = load_member(&state, member) {
            members.push(loaded);
        }
    }
    let mut timeline: Option<BTreeSet<i64>> = None;
    for member in &members {
        let starts: BTreeSet<i64> = member.bars.keys().copied().collect();
        timeline = Some(match timeline {
            Some(common) => common.intersection(&starts).copied().collect(),
            None => starts,
        });
    }
    let Some(base_ms) = timeline.as_ref().and_then(|t| t.first().copied()) else {
        warn!(
            group = %plan.key,
            symbols = ?plan.members.iter().map(|m| &m.symbol).collect::<Vec<_>>(),
            "组内合约没有共同的分钟桶，停止回放（需所有合约同一分钟都有 K线）"
        );
        return;
    };
    let timeline = timeline.unwrap_or_default();
    info!(
        group = %plan.key,
        symbols = ?plan.members.iter().map(|m| &m.symbol).collect::<Vec<_>>(),
        common_points = timeline.len(),
        "market group replay start"
    );
    loop {
        for member in members.iter_mut() {
            member.cursor = 0;
        }
        let anchor = Instant::now();
        for (seq, t) in timeline.iter().enumerate() {
            pace(
                state.market_interval,
                state.market_speed,
                anchor,
                base_ms,
                *t,
                seq,
            )
            .await;
            // 同一拍先推全部合约该分钟的 tick，再推全部合约该分钟的 bar，保证
            // 组内多个合约在同一时刻成对出现。
            for member in members.iter_mut() {
                let mut cursor = member.cursor;
                if let Some(ticks) = member.ticks.as_ref() {
                    // 未进入共同时间轴的 tick 无对应 bar，丢弃以保持组内对齐。
                    while cursor < ticks.len() && ticks[cursor].event_ms < *t {
                        cursor += 1;
                    }
                    while cursor < ticks.len() && ticks[cursor].event_ms < *t + 60_000 {
                        let out = tick_to_market(&ticks[cursor]);
                        cursor += 1;
                        let msg = MarketMsg {
                            kind: "tick",
                            bar: None,
                            tick: Some(&out),
                        };
                        match serde_json::to_string(&msg) {
                            Ok(text) => {
                                if tx.send(text).await.is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                warn!(group = %plan.key, error = %e, "序列化 tick 帧失败");
                                return;
                            }
                        }
                    }
                }
                member.cursor = cursor;
            }
            for member in &members {
                let Some(bar) = member.bars.get(t) else {
                    warn!(group = %plan.key, start_ms = *t, "共同时间轴上的合约缺 bar");
                    continue;
                };
                if send_kline(&state, &tx, bar).await.is_err() {
                    return;
                }
            }
        }
        if !state.market_loop {
            break;
        }
        // 重推同一分钟前先等服务端分钟聚桶关桶，否则同一根 bar 会被反复并入未关的桶。
        tokio::time::sleep(state.market_loop_pause).await;
        info!(group = %plan.key, "组回放播完，从头循环");
    }
}

async fn send_kline(
    state: &AppState,
    tx: &mpsc::Sender<String>,
    bar: &MarketBar,
) -> Result<(), ()> {
    let mut out = bar.clone();
    out.venue = state.instance.clone();
    let msg = MarketMsg {
        kind: "kline",
        bar: Some(&out),
        tick: None,
    };
    let text = serde_json::to_string(&msg).map_err(|e| {
        warn!(symbol = %bar.symbol, error = %e, "序列化 kline 帧失败");
    })?;
    tx.send(text).await.map_err(|_| ())
}

fn tick_to_market(tick: &CtpTick) -> MarketTick {
    MarketTick {
        symbol: tick.symbol.clone(),
        price: tick.price,
        best_bid: tick.best_bid,
        best_ask: tick.best_ask,
        cum_volume: tick.cum_volume,
        cum_amount: tick.cum_amount,
        cum_position: tick.cum_position,
        event_ms: tick.event_ms,
        trading_day: tick.trading_day,
    }
}

/// 节拍：固定间隔优先；否则按历史时间偏移/倍速与已耗时决定等待。
async fn pace(
    interval: Duration,
    speed: f64,
    anchor: Instant,
    base_ms: i64,
    ts_ms: i64,
    seq: usize,
) {
    if seq == 0 {
        return;
    }
    if interval > Duration::ZERO {
        tokio::time::sleep(interval).await;
        return;
    }
    let offset_ms = ((ts_ms - base_ms) as f64 / speed).max(0.0);
    let due = Duration::from_millis(offset_ms as u64);
    let elapsed = anchor.elapsed();
    if due > elapsed {
        tokio::time::sleep(due - elapsed).await;
    }
}

async fn place_order(
    State(state): State<AppState>,
    Json(req): Json<RestPlaceOrder>,
) -> Json<RestAck> {
    // 模拟交易所处理/网络 RTT：在受理任何业务逻辑前固定延迟。
    if state.rest_delay > Duration::ZERO {
        tokio::time::sleep(state.rest_delay).await;
    }
    info!(instance = %state.instance, ?req, "REST place_order received");
    if let Some(reason) = state.reject.reject_reason(&req.instrument) {
        warn!(instance = %state.instance, instrument = %req.instrument, %reason, "REST place_order simulated rejection");
        return Json(RestAck {
            accepted: false,
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: None,
            status: "REJECTED".to_string(),
            message: Some(reason),
        });
    }
    let seq = state.exchange_seq.fetch_add(1, Ordering::Relaxed);
    let exchange_order_id = format!("{}-{}", state.instance.to_uppercase(), seq);
    let price = if req.price > Decimal::ZERO {
        req.price
    } else {
        state.price
    };
    state.orders.insert(
        req.client_order_id.clone(),
        WorkingOrder {
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            account: req.account.clone(),
            instrument: req.instrument.clone(),
            side: req.side.clone(),
            price,
            quantity: req.quantity,
            filled_quantity: Decimal::ZERO,
            status: "NEW".to_string(),
        },
    );
    let ack = RestAck {
        accepted: true,
        client_order_id: req.client_order_id.clone(),
        exchange_order_id: Some(exchange_order_id),
        status: "NEW".to_string(),
        message: Some("accepted by xili-exchange".to_string()),
    };
    info!(?ack, "REST place_order response 200");
    tokio::spawn(simulate_fills(state, req.client_order_id));
    Json(ack)
}

async fn cancel_order(
    State(state): State<AppState>,
    Json(req): Json<RestCancelOrder>,
) -> Json<RestAck> {
    info!(instance = %state.instance, ?req, "REST cancel_order received");
    let ack = match state.orders.get_mut(&req.client_order_id) {
        Some(mut o) => {
            if o.status == "FILLED" || o.status == "CANCELED" {
                RestAck {
                    accepted: false,
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: Some(o.exchange_order_id.clone()),
                    status: o.status.clone(),
                    message: Some(format!("order already {}", o.status)),
                }
            } else {
                o.status = "CANCELED".to_string();
                RestAck {
                    accepted: true,
                    client_order_id: req.client_order_id.clone(),
                    exchange_order_id: Some(o.exchange_order_id.clone()),
                    status: "CANCELED".to_string(),
                    message: Some("canceled".to_string()),
                }
            }
        }
        None => RestAck {
            accepted: false,
            client_order_id: req.client_order_id.clone(),
            exchange_order_id: None,
            status: "REJECTED".to_string(),
            message: Some("unknown client_order_id".to_string()),
        },
    };
    info!(?ack, "REST cancel_order response");
    if ack.accepted {
        if let Some(o) = state.orders.get(&req.client_order_id).map(|g| g.clone()) {
            push_event(&state, &o, "CANCELED");
        }
    }
    Json(ack)
}

#[derive(serde::Deserialize)]
struct AccountQuery {
    #[serde(default)]
    account: String,
}

async fn get_positions(
    State(state): State<AppState>,
    Query(q): Query<AccountQuery>,
) -> Json<Vec<PositionSnapshot>> {
    let mut agg: std::collections::BTreeMap<String, (Decimal, Decimal, Decimal)> =
        std::collections::BTreeMap::new();
    for o in state.orders.iter() {
        if !q.account.is_empty() && o.account != q.account {
            continue;
        }
        if o.filled_quantity <= Decimal::ZERO {
            continue;
        }
        let signed = match o.side.to_ascii_lowercase().as_str() {
            "long" | "buy" => o.filled_quantity,
            _ => -o.filled_quantity,
        };
        let entry = agg.entry(o.instrument.clone()).or_default();
        entry.0 += signed;
        entry.1 += o.price * o.filled_quantity;
        entry.2 += o.filled_quantity;
    }
    let positions = agg
        .into_iter()
        .filter(|(_, (net, _, _))| *net != Decimal::ZERO)
        .map(|(instrument, (net, notional, total_qty))| {
            let (side, quantity) = if net > Decimal::ZERO {
                ("long", net)
            } else {
                ("short", -net)
            };
            PositionSnapshot {
                account: q.account.clone(),
                exchange: state.instance.clone(),
                instrument,
                side: side.to_string(),
                quantity,
                pos_price: if total_qty > Decimal::ZERO {
                    (notional / total_qty).round_dp(8)
                } else {
                    Decimal::ZERO
                },
                // 模拟所同样不产生本系统仓位 id，由 trading-service 用内存仓表 join 回填。
                position_id: None,
            }
        })
        .collect::<Vec<_>>();
    info!(account = %q.account, ?positions, "REST positions response");
    Json(positions)
}

#[derive(serde::Deserialize)]
struct OrderQuery {
    #[serde(default)]
    client_order_id: String,
}

/// 查单：trading-service 的 `query_order` 用它把 UNKNOWN 收敛回真实状态。
async fn query_order(
    State(state): State<AppState>,
    Query(q): Query<OrderQuery>,
) -> Result<Json<OrderEvent>, (StatusCode, String)> {
    let Some(o) = state.orders.get(&q.client_order_id) else {
        return Err((
            StatusCode::NOT_FOUND,
            format!("unknown client_order_id `{}`", q.client_order_id),
        ));
    };
    let ev = event_of(&o, &o.status);
    info!(?ev, "REST query_order response");
    Ok(Json(ev))
}

fn event_of(order: &WorkingOrder, status: &str) -> OrderEvent {
    OrderEvent {
        client_order_id: order.client_order_id.clone(),
        status: status.to_string(),
        exchange_order_id: Some(order.exchange_order_id.clone()),
        filled_price: Some(order.price),
        filled_quantity: Some(order.filled_quantity),
        exchange_update_time: Some(trading_core::timeutil::now_rfc3339()),
        message: None,
        instrument: order.instrument.clone(),
        direction: None,
        reduce_only: false,
        amount: None,
        limit_price: None,
    }
}

#[derive(serde::Deserialize)]
struct KlinesQuery {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    start_ms: Option<i64>,
    #[serde(default)]
    end_ms: Option<i64>,
    #[serde(default)]
    limit: Option<usize>,
}

/// 历史 K线：读 Bar CSV 文件，供 trading-service 的 `market_history` 回补。
async fn get_klines(
    State(state): State<AppState>,
    Query(q): Query<KlinesQuery>,
) -> Result<Json<Vec<MarketBar>>, (StatusCode, String)> {
    let Some(index) = &state.kline_index else {
        return Ok(Json(Vec::new()));
    };
    let symbol = q.symbol.trim();
    if symbol.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "symbol 不能为空".to_string()));
    }
    let bars = index
        .load(symbol)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let start = q.start_ms.unwrap_or(i64::MIN);
    let end = q.end_ms.unwrap_or(i64::MAX);
    let limit = q.limit.unwrap_or(5000).min(20_000);
    let out: Vec<MarketBar> = bars
        .into_iter()
        .filter(|b| b.start_ms >= start && b.start_ms < end)
        .take(limit)
        .map(|mut b| {
            b.venue = state.instance.clone();
            b
        })
        .collect();
    info!(symbol, count = out.len(), "REST klines response");
    Ok(Json(out))
}

async fn simulate_fills(state: AppState, client_order_id: String) {
    let times = state.fill_times.max(1);
    for step in 1..=times {
        tokio::time::sleep(state.fill_interval).await;
        let mut order = match state.orders.get_mut(&client_order_id) {
            Some(o) => o,
            None => return,
        };
        if order.status == "CANCELED" {
            return;
        }
        let total = order.quantity;
        let cum = if step == times {
            total
        } else {
            ((total / Decimal::from(times)) * Decimal::from(step)).round_dp(8)
        };
        order.filled_quantity = cum;
        let status = if step == times { "FILLED" } else { "PARTIAL" };
        order.status = status.to_string();
        let snapshot = order.clone();
        drop(order);
        push_event(&state, &snapshot, status);
    }
}

fn push_event(state: &AppState, order: &WorkingOrder, status: &str) {
    let event = OrderEvent {
        client_order_id: order.client_order_id.clone(),
        status: status.to_string(),
        exchange_order_id: Some(order.exchange_order_id.clone()),
        filled_price: Some(order.price),
        filled_quantity: Some(order.filled_quantity),
        exchange_update_time: Some(trading_core::timeutil::now_rfc3339()),
        message: None,
        instrument: order.instrument.clone(),
        // xili 非 deribit：venue 委托要素留默认，不触发订单事件播报。
        direction: None,
        reduce_only: false,
        amount: None,
        limit_price: None,
    };
    let text =
        serde_json::json!({"type":"order_event","name":state.instance,"event":event}).to_string();
    // 无 /ws 订阅者时 send 报错属正常（trading-service 暂未连上），仅记录。
    if state.events.send(text.clone()).is_err() {
        warn!(%text, "no account-event subscriber, event dropped");
    } else {
        info!(%text, "order event broadcast to account-event ws");
    }
}

fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    fmt()
        .with_env_filter(filter)
        .with_target(true)
        .try_init()
        .ok();
}
