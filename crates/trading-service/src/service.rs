//! 南向业务编排：解析命令 -> 更新内存订单 -> spawn 任务调用交易所 REST ->
//! 依据应答更新内存并把 ack/事件路由回对应策略连接。
//!
//! 主路径只做内存操作与任务派发，所有阻塞性 IO（交易所 HTTP）都在独立 task 中；
//! 落盘由独立 write-to-disk 线程负责（见 main）。任务之间只共享 [`AppState`]，
//! 不使用 channel。

use rust_decimal::Decimal;
use tracing::{info, warn};
use trading_core::id::new_client_order_id;
use trading_core::protocol::{normalize_instrument_type, ClientEvent, SouthCommand};
use trading_models::{
    InstrumentType, Order, OrderStatus, OrderType, Side, TimeInForce, WatchConditionKind,
    WatchRuleAction, WatchRuleType,
};

use crate::api::filters::OrderQuery;
use crate::hub::ClientSink;
use crate::rules::{build_rule, RuleCreateInput};

use crate::state::AppState;
use trading_exchange::api::{OrderRef, PlaceErrorKind, PlaceOrderRequest};

/// 南向应答出口：在线策略按身份路由到 StrategyHub；只读 observer 直连本人连接。
#[derive(Clone)]
pub(crate) enum ReplyRoute {
    Hub,
    Direct(ClientSink),
}

/// 南向连接上下文：连接唯一 id（期权链订阅按连接登记）+ 握手绑定身份 + 直连写端。
#[derive(Clone)]
pub struct SouthConn {
    pub id: u64,
    pub strategy: String,
    pub sink: ClientSink,
}

/// 选定客户单号：客户端提供且合法（`0x`+32hex）则沿用（压测/幂等配对用），否则服务端生成。
fn choose_client_order_id(provided: Option<&str>) -> String {
    match provided {
        Some(cid) if Order::is_valid_client_order_id(cid) => cid.to_string(),
        _ => new_client_order_id(),
    }
}

// =====================================================================
// 下单/撤单/建规则共享内核参数（WS 与 REST 共用；纯新增，不改 dispatch 契约）
// =====================================================================

/// 内核前置拒绝原因（携带可选 cid，供 WS 拼 REJECTED 帧、REST 转错误码）。
#[derive(Debug, Clone)]
pub(crate) struct RejectReason {
    pub client_order_id: Option<String>,
    pub message: String,
}

impl RejectReason {
    fn new(message: impl Into<String>) -> Self {
        Self {
            client_order_id: None,
            message: message.into(),
        }
    }
    fn with_cid(mut self, cid: &str) -> Self {
        self.client_order_id = Some(cid.to_string());
        self
    }
}

/// 下单内核入参：字段完整，WS 与 REST 各自从报文映射后填入。
#[derive(Debug, Clone)]
pub(crate) struct PlaceOrderInput {
    pub exchange: String,
    pub account: String,
    pub instrument: String,
    pub instrument_type: InstrumentType,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub price: Decimal,
    pub quantity: Decimal,
    pub order_cash: Decimal,
    pub reduce_only: bool,
    /// 是否显式下发 set_leverage（WS 三态、REST 给值即 true）。
    pub set_leverage_explicit: bool,
    pub leverage: u64,
    pub strategy_name: Option<String>,
    pub signal_id: Option<String>,
    pub client_order_id: String,
}

/// 解析有效期策略（缺省 GTC）。未知值按 GTC（本期不做校验）。
pub(crate) fn parse_time_in_force(raw: Option<&str>) -> TimeInForce {
    match raw
        .map(str::trim)
        .unwrap_or("GTC")
        .to_ascii_uppercase()
        .as_str()
    {
        "GTC" => TimeInForce::Gtc,
        "IOC" => TimeInForce::Ioc,
        "FOK" => TimeInForce::Fok,
        "DAY" => TimeInForce::Day,
        _ => TimeInForce::Gtc,
    }
}

/// 撤单内核入参。
#[derive(Debug, Clone)]
pub(crate) struct CancelOrderInput {
    pub client_order_id: String,
    /// 账户/所：撤单需要凭证；WS/REST 可给（或从内存订单回查）。
    pub account: Option<String>,
    pub exchange: Option<String>,
}

/// 内核事件回调出口：决定后台受理/失败事件发往何处。
///
/// * WS 路径：`ToStrategy`——沿用原 send_event 推给策略连接；
/// * REST 路径：`Ignore`——后台事件不推送（靠轮询/WS 路由）。
#[derive(Debug, Clone)]
pub(crate) enum Callback {
    /// 发往该策略身份的南向连接（含原日志）。
    ToStrategy(String),
    /// 不发送后台事件。
    Ignore,
}

impl Callback {
    /// 需要发送时返回目标策略名。
    fn strategy(&self) -> Option<&str> {
        match self {
            Callback::ToStrategy(s) => Some(s),
            Callback::Ignore => None,
        }
    }
}

/// 下单内核失败：普通前置拒绝，或在途信号撞车（WS 静默忽略）。
#[derive(Debug)]
pub(crate) enum OrderCoreError {
    /// 前置/调用阶段拒绝（拼 REJECTED 帧或 REST 错误码）。
    Reject(RejectReason),
    /// 插入时同 (策略,signal) 被并发抢占：WS 静默，REST 不会触发。
    DuplicateSignal(String),
}

impl From<RejectReason> for OrderCoreError {
    fn from(r: RejectReason) -> Self {
        OrderCoreError::Reject(r)
    }
}

/// 下单共享内核：解析账户/标的 → 取量 → 内存建 PLACING 单并立即返回 →
/// spawn 任务调交易所 REST，受理/失败事件按 [`Callback`] 决定去向。
///
/// WS 与 REST 同走此处，逻辑逐字唯一。WS 专属的 signal 必填/在途判重由
/// 调用方在进入内核前完成。
pub(crate) async fn submit_order_core(
    state: AppState,
    input: PlaceOrderInput,
    callback: Callback,
) -> Result<Order, OrderCoreError> {
    let PlaceOrderInput {
        exchange,
        account,
        instrument: raw_instrument,
        instrument_type,
        side,
        order_type,
        time_in_force,
        price,
        quantity: raw_quantity,
        order_cash,
        reduce_only,
        set_leverage_explicit,
        leverage,
        strategy_name,
        signal_id,
        client_order_id,
    } = input;

    // 交易所名只 trim，保持精确名（模拟所名 --exchange 同理）。
    let venue = resolve_venue(&exchange);
    // 任一所都必须已注册且有精确匹配账户，否则前置拒绝。
    let trading_account = state
        .resolve_trading_account(&venue, &account)
        .map_err(RejectReason::new)?;

    // 入站符号按归属所归一（binance→大写）。
    let instrument = state
        .exchanges
        .normalize_instrument(&venue, &raw_instrument);
    if !matches!(order_type, OrderType::Market) && price <= Decimal::ZERO {
        return Err(RejectReason::new("limit 单 price 必须为正数").into());
    }

    let orders = state.store.order_repo().expect("order repo after recover");

    // 规则行在建单前取一次：现金口径的乘数/步长与后续对齐共用同一行。
    let rule_key = trading_models::OrderRuleKey::new(&venue, instrument_type, &instrument);
    let rule_row = state.store.order_rules().get(&rule_key);

    // 取量二选一：quantity 优先；否则 cash ÷（参考价 × 乘数）换算。
    let quantity = if raw_quantity > Decimal::ZERO {
        raw_quantity
    } else if order_cash > Decimal::ZERO {
        let limit_price = (!matches!(order_type, OrderType::Market)).then_some(price);
        // 参考价口径：限价单=委托价；市价单=本地盘口/估值价。市价单本地无价时
        // （期权等标的未进行情订阅集），向**所属适配器**问一次参考价（各所
        // `get_reference_price` 自带口径：deribit=主网 ticker mark）。取价是
        // venue 的职责，服务层只消费结果、不新增网络通道。
        let local_ref = crate::cashqty::reference_price(
            &state.store.quotes(),
            &venue,
            instrument_type,
            &instrument,
            side,
            order_type,
            limit_price,
        );
        let ref_price = match local_ref {
            Some(p) => Some(p),
            None if matches!(order_type, OrderType::Market) => {
                let connect_type = connect_hint(instrument_type);
                match state
                    .exchanges
                    .connect(&venue, Some(connect_type), &account)
                {
                    Ok(adapter) => match adapter.get_reference_price(&instrument).await {
                        Ok(rp) => Some(rp.price),
                        Err(e) => {
                            return Err(RejectReason::new(format!(
                                "order_cash 换算失败：无法取参考价（{e}）"
                            ))
                            .into());
                        }
                    },
                    Err(e) => {
                        return Err(RejectReason::new(format!(
                            "order_cash 换算失败：无法连接交易所（{e}）"
                        ))
                        .into());
                    }
                }
            }
            None => None,
        };
        let Some(ref_price) = ref_price.filter(|p| *p > Decimal::ZERO) else {
            return Err(RejectReason::new(
                "order_cash 换算失败：缺少可用参考价（行情未就绪或未接入该交易所）",
            )
            .into());
        };
        // 规格优先级：规则行 → 交易所 provider 静态规格 → 缺省 1；CTP 缺乘数
        // 时 fail-closed（错误信息带「合约乘数未就绪」）。
        let spec = crate::cashqty::resolve_spec(
            rule_row.as_deref(),
            state.exchanges.contract_spec(&venue, &instrument),
            state.exchanges.requires_contract_multiplier(&venue),
        )
        .map_err(|e| RejectReason::new(format!("order_cash 换算失败：{e}")))?;
        let Some(q) = crate::cashqty::cash_to_quantity(order_cash, ref_price, &spec) else {
            return Err(RejectReason::new("order_cash 换算出的数量非正").into());
        };
        q
    } else {
        return Err(RejectReason::new("必须传正数 quantity 或正数 order_cash").into());
    };

    // 建单前按交易规则步长对齐数量（领域层收口），使订单行数量 = 实际委托量
    // = 通知数量。规则未就绪（启动同步窗口/测试未 seed）时**容错透传**：不改
    // 同步建单契约，最终对齐/校验仍由 venue 在实际下单时兜底。
    let quantity = match rule_row {
        Some(qrow) => trading_core::order_rule::align_quantity(&qrow, order_type, quantity)
            .map_err(|e| RejectReason::new(format!("数量对齐失败 {instrument}: {e:?}")))?,
        // 规则缺失：透传原量，交给 venue 兜底（保持原同步 PLACING 行为）。
        None => quantity,
    };

    // —— 内存建单（PLACING；id/时间戳由框架表分配）——
    let mut order = Order::new(
        trading_account.id,
        client_order_id.clone(),
        venue.clone(),
        instrument.clone(),
        side,
    );
    order.strategy_name = strategy_name;
    order.signal_id = signal_id;
    order.order_cash = order_cash;
    order.instrument_type = instrument_type;
    // 测试网是账户属性：随该下单账户。
    order.test_net = trading_account.is_testnet();
    order.order_type = order_type;
    order.time_in_force = time_in_force;
    order.order_price = if matches!(order_type, OrderType::Market) {
        Decimal::ZERO
    } else {
        price
    };
    order.order_quantity = quantity;
    order.reduce_only = reduce_only;
    order.leverage = leverage;
    order.status = OrderStatus::Placing;
    let order = match orders.insert(order) {
        Ok(stored) => stored,
        Err(trading_store::OrderRepoError::DuplicateSignal(sig)) => {
            return Err(OrderCoreError::DuplicateSignal(sig))
        }
        Err(e) => {
            return Err(RejectReason::new(format!("建单失败: {e}"))
                .with_cid(&client_order_id)
                .into())
        }
    };
    info!(%client_order_id, strategy = ?callback.strategy(), venue = %venue, instrument = %instrument, instrument_type = ?order.instrument_type, test_net = order.test_net, "order created in memory (PLACING)");
    // 返回给调用方的同步结果（PLACING）；spawn 任务另持一份。
    let returned = order.clone();

    // 统一下单请求。
    let req = PlaceOrderRequest {
        instrument: instrument.clone(),
        instrument_type: order.instrument_type,
        side,
        order_type,
        price: if matches!(order_type, OrderType::Market) {
            None
        } else {
            Some(price)
        },
        quantity,
        reduce_only: order.reduce_only,
        // positionSide 统一收口：权威实现在 binance::prep（单向=BOTH，hedge
        // 平仓锁定被平持仓而非反向开仓）。
        position_side: trading_exchange::binance::prep::order_position_side(
            trading_account.position_mode(),
            side,
            order.reduce_only,
        ),
        time_in_force: Some(order.time_in_force),
        client_order_id: client_order_id.clone(),
    };
    // connect 用的标的类型提示（归一小写 wire）。
    let connect_type = connect_hint(instrument_type);

    // —— spawn 任务：REST 下单，受理后按 callback 决定是否回调 ——
    tokio::spawn(async move {
        let adapter = match state
            .exchanges
            .connect(&venue, Some(connect_type), &account)
        {
            Ok(a) => a,
            Err(e) => {
                warn!(%client_order_id, error = %e, "cannot reach exchange");
                if let Err(re) = orders.apply_rejection(&client_order_id) {
                    warn!(%client_order_id, error = %re, "apply_rejection failed");
                }
                emit(&state, &callback, |strategy| {
                    let ev = ClientEvent::error(
                        format!("无法连接交易所: {e}"),
                        Some(strategy.to_string()),
                    );
                    with_cid(ev, &client_order_id)
                })
                .await;
                return;
            }
        };

        // 期货开仓、显式带杠杆、且该所支持程序化杠杆时：读对账缓存，命中相等跳过，
        // 否则 set_leverage。平仓单不碰杠杆；CTP 等不支持杠杆的所整段跳过（其
        // set_leverage 恒报错，不能据此拒单）。
        if matches!(order.instrument_type, InstrumentType::Futures)
            && set_leverage_explicit
            && adapter.supports_programmatic_leverage()
        {
            let cached = state
                .store
                .leverage_repo()
                .get_for(order.account_id, &venue, &instrument);
            let need_set = trading_store::should_set_leverage(reduce_only, cached, leverage as u32);
            if need_set {
                if let Err(e) = adapter.set_leverage(&instrument, leverage as u32).await {
                    warn!(%client_order_id, leverage, error = %e, "set_leverage failed");
                    if let Err(re) = orders.apply_rejection(&client_order_id) {
                        warn!(%client_order_id, error = %re, "apply_rejection failed");
                    }
                    emit(&state, &callback, |strategy| {
                        let ev = ClientEvent::error(
                            format!("设置杠杆失败: {e}"),
                            Some(strategy.to_string()),
                        );
                        with_cid(ev, &client_order_id)
                    })
                    .await;
                    return;
                }
            }
        }

        match adapter.place_order(&req).await {
            Ok(ack) if !ack.accepted => {
                // 适配器以“应答成功但明确未受理”表达确定性拒绝（CTP 小数手/缺价/
                // SHFE 未就绪/柜台同步受理码非 0）：收敛为 REJECTED，不能误标 NEW。
                let reason = ack
                    .message
                    .clone()
                    .unwrap_or_else(|| "交易所拒绝下单".to_string());
                warn!(%client_order_id, error = %reason, "place_order rejected by exchange (ack)");
                if let Err(re) = orders.apply_rejection(&client_order_id) {
                    warn!(%client_order_id, error = %re, "apply_rejection failed");
                }
                emit(&state, &callback, |strategy| {
                    with_cid(
                        ClientEvent::error(
                            format!("交易所拒绝下单: {reason}"),
                            Some(strategy.to_string()),
                        ),
                        &client_order_id,
                    )
                })
                .await;
            }
            Ok(ack) => {
                let acknowledged = orders
                    .apply_ack(&client_order_id, ack.exchange_order_id, OrderStatus::New)
                    .unwrap_or_else(|_| order.clone());
                // 适配器把市价开仓转成限价（如 deribit 漂移）时，回写真实委托类型/价/量；
                // 无回显（binance 原生市价）则原样保留。
                let placed = orders
                    .apply_placed(
                        &client_order_id,
                        ack.placed_type,
                        ack.placed_price,
                        ack.placed_quantity,
                    )
                    .unwrap_or(acknowledged);
                // 下单即时成交应答可能已带真实成交均价（如 HL filled.avgPx）；
                // 先写成交快照，状态仍由统一终态事件推进。
                let updated = if ack.filled_price.is_some() || ack.filled_quantity.is_some() {
                    orders
                        .apply_fill_snapshot(
                            &client_order_id,
                            ack.filled_price,
                            ack.filled_quantity,
                        )
                        .unwrap_or(placed)
                } else {
                    placed
                };
                info!(%client_order_id, exchange_order_id = ?updated.exchange_order_id, "exchange accepted (NEW)");
                emit(&state, &callback, |_| {
                    ClientEvent::order_snapshot("ack", OrderStatus::New.wire(), &updated)
                })
                .await;
            }
            Err(e) => {
                // 按错误性质分流：交易所明确业务拒绝（HTTP400）→ REJECTED 终态；
                // 超时/网络等应答不确定 → UNKNOWN，等回报或 REST 查单收敛。
                match adapter.classify_place_error(&e) {
                    PlaceErrorKind::Rejected => {
                        warn!(%client_order_id, error = %e, "place_order rejected by exchange");
                        // 终态软删由 OrderRepo 内部收口，调用方不碰 deleted。
                        let _ = orders.apply_rejection(&client_order_id);
                        emit(&state, &callback, |strategy| {
                            let ev = ClientEvent::error(
                                format!("交易所拒绝下单: {e}"),
                                Some(strategy.to_string()),
                            );
                            with_cid(ev, &client_order_id)
                        })
                        .await;
                    }
                    PlaceErrorKind::Indeterminate => {
                        warn!(%client_order_id, error = %e, "place_order indeterminate");
                        let updated = orders.mark_unknown(&client_order_id).unwrap_or(order);
                        emit(&state, &callback, |_| {
                            let mut ev = ClientEvent::order_snapshot(
                                "ack",
                                OrderStatus::Unknown.wire(),
                                &updated,
                            );
                            ev.message = Some(format!("交易所调用失败: {e}"));
                            ev
                        })
                        .await;
                    }
                }
            }
        }
    });

    Ok(returned)
}

/// connect 的标的类型提示（归一小写 wire 串）。
/// 生成服务端 client_order_id（REST 一律服务端生成）。
pub(crate) fn new_client_id() -> String {
    new_client_order_id()
}

fn connect_hint(t: InstrumentType) -> &'static str {
    match t {
        InstrumentType::Futures | InstrumentType::Perpetual => "futures",
        InstrumentType::Spot => "spot",
        InstrumentType::Option => "option",
        InstrumentType::Equity => "equity",
        InstrumentType::Fund => "fund",
    }
}

/// 仅当 callback 需要发送时，构造 [`ClientEvent`] 并按策略发出；Ignore 时无操作。
async fn emit<F>(state: &AppState, callback: &Callback, build: F)
where
    F: FnOnce(&str) -> ClientEvent,
{
    let Some(strategy) = callback.strategy() else {
        return;
    };
    send_event(state, strategy, &ReplyRoute::Hub, &build(strategy)).await;
}

// =====================================================================
// 撤单共享内核
// =====================================================================

/// 撤单内核失败：缺 cid、或内存查无此单（REST 转 40004）。
#[derive(Debug)]
pub(crate) enum CancelCoreError {
    /// 缺 cid 等请求问题。
    Reject(RejectReason),
    /// 内存中无此 cid 订单。
    NotFound(String),
}

impl From<RejectReason> for CancelCoreError {
    fn from(r: RejectReason) -> Self {
        CancelCoreError::Reject(r)
    }
}

/// 撤单共享内核：解析内存订单（账户/所未给则回查）→ spawn 调交易所撤单，
/// 受理/失败事件按 [`Callback`] 决定去向。同步返回当前订单。
pub(crate) async fn submit_cancel_core(
    state: AppState,
    input: CancelOrderInput,
    callback: Callback,
) -> Result<Order, CancelCoreError> {
    if input.client_order_id.trim().is_empty() {
        return Err(RejectReason::new("cancel_order 缺少 client_order_id").into());
    }
    let orders = state.store.order_repo().expect("order repo after recover");
    let client_order_id = input.client_order_id.trim().to_string();

    // 内存订单：账户/所/标的以内存行为权威（入参未给则回查）。
    let order = orders
        .get_by_cid(&client_order_id)
        .ok_or_else(|| CancelCoreError::NotFound(client_order_id.clone()))?;
    let exchange = input.exchange.unwrap_or(order.exchange.clone());
    let instrument = order.instrument.clone();
    let connect_type = connect_hint(order.instrument_type);
    let account = input.account.unwrap_or_else(|| "default".to_string());
    // 撤单统一以客户单号 cid 为准（cid 必带）；已知 eid 一并装入，由各适配器
    // 内部决定首选/兜底单号（宿主不写交易所分支），与规则兜底查单同范式。
    let order_ref = OrderRef::from_order(&order);
    let returned = order.clone();

    tokio::spawn(async move {
        match state
            .exchanges
            .connect(&exchange, Some(connect_type), &account)
        {
            Ok(adapter) => match adapter.cancel_order(&instrument, &order_ref).await {
                Ok(ack) => {
                    let updated = orders.apply_canceled(&client_order_id).unwrap_or(order);
                    info!(%client_order_id, exchange_order_id = ?ack.exchange_order_id, "cancel accepted");
                    // 手动撤单成功即终态：若该单由规则产生，把关联规则 in_use → retired
                    // （语义退休，不复位 active）。与 WS 终态回报共用同一收口
                    // （event.rs），retire 幂等；随后的柜台撤单确认重复退休仅 warn。
                    // rule_id=0 的策略单内部直接返回，无副作用。
                    crate::event::retire_rule_for_terminal_order(&state, &updated);
                    emit(&state, &callback, |_| {
                        ClientEvent::order_snapshot("ack", OrderStatus::Canceled.wire(), &updated)
                    })
                    .await;
                }
                Err(e) => {
                    warn!(%client_order_id, error = %e, "cancel_order failed");
                    emit(&state, &callback, |strategy| {
                        let mut ev = ClientEvent::error(
                            format!("撤单失败: {e}"),
                            Some(strategy.to_string()),
                        );
                        ev.client_order_id = Some(client_order_id.clone());
                        ev
                    })
                    .await;
                }
            },
            Err(e) => {
                emit(&state, &callback, |strategy| {
                    let ev = ClientEvent::error(
                        format!("无法连接交易所: {e}"),
                        Some(strategy.to_string()),
                    );
                    with_cid(ev, &client_order_id)
                })
                .await;
            }
        }
    });

    Ok(returned)
}

/// 策略显式指定 venue：交易所名全局唯一，直接使用其传入的精确名，不做任何
/// 别名/大小写归一（仅 trim 入站空白）。合约/现货由 instrument_type 区分，不靠
/// 交易所名；配置的本地模拟所名（xili，见 --exchange）同样原样使用。
fn resolve_venue(exchange: &str) -> String {
    exchange.trim().to_string()
}

/// 标的类型落库：futures→合约、option→期权，其余（含缺省）→现货。
fn instrument_type_of(raw: Option<&str>) -> InstrumentType {
    match normalize_instrument_type(raw).as_str() {
        "futures" => InstrumentType::Futures,
        "option" => InstrumentType::Option,
        _ => InstrumentType::Spot,
    }
}

/// 分发一条已通过连接层解析的南向命令。`conn` 携带该连接绑定的策略身份与直连写端。
pub async fn dispatch(state: AppState, conn: SouthConn, cmd: SouthCommand) {
    let strategy = conn.strategy.clone();
    let route = ReplyRoute::Hub;
    match cmd.option_kind().as_str() {
        "place_order" | "place" => place_order(state, strategy, cmd).await,
        "cancel_order" | "cancel" => cancel_order(state, strategy, cmd).await,
        "get_positions" => get_positions(state, strategy, cmd, &route).await,
        "get_order" => get_order(state, strategy, cmd, &route).await,
        "get_orders" => get_orders(state, strategy, cmd, &route).await,
        "get_klines" => get_klines(state, strategy, cmd, &route).await,
        "get_option_chain" => get_option_chain(state, &conn, cmd).await,
        "subscribe_option_chain" => subscribe_option_chain(state, &conn, cmd).await,
        "unsubscribe_option_chain" => unsubscribe_option_chain(state, &conn, cmd).await,
        "create_rule" | "create_watch_rule" => create_rule(state, strategy, cmd).await,
        "subscribe_kline" | "subscribe_klines" => subscribe_kline(state, strategy, cmd).await,
        "unsubscribe_kline" | "unsubscribe_klines" => unsubscribe_kline(state, strategy, cmd).await,
        other => {
            warn!(option = %other, "unknown south command");
            let ev = ClientEvent::error(format!("未知命令 `{other}`"), Some(strategy.clone()));
            send_event(&state, &strategy, &route, &ev).await;
        }
    }
}

/// 分发一条只读观测连接（observer）的命令：仅放行只读查询/只读期权链订阅，应答直连
/// 发起命令的 observer 连接；写/订阅K线/未知命令一律直连回 error 帧，无任何状态副作用。
pub async fn dispatch_observer(state: AppState, conn: SouthConn, cmd: SouthCommand) {
    let strategy = conn.strategy.clone();
    let route = ReplyRoute::Direct(conn.sink.clone());
    match cmd.option_kind().as_str() {
        "get_order" => get_order(state, strategy, cmd, &route).await,
        "get_orders" => get_orders(state, strategy, cmd, &route).await,
        "get_positions" => get_positions(state, strategy, cmd, &route).await,
        "get_klines" => get_klines(state, strategy, cmd, &route).await,
        "get_option_chain" => get_option_chain(state, &conn, cmd).await,
        "subscribe_option_chain" => subscribe_option_chain(state, &conn, cmd).await,
        "unsubscribe_option_chain" => unsubscribe_option_chain(state, &conn, cmd).await,
        other => {
            warn!(strategy = %strategy, option = %other, "observer command rejected");
            let ev = ClientEvent::error(
                format!("只读观测连接不支持命令 `{other}`"),
                Some(strategy.clone()),
            );
            send_event(&state, &strategy, &route, &ev).await;
        }
    }
}

/// get_option_chain：只读查询期权链，应答直连发起连接（在线策略/observer 同口径）。
async fn get_option_chain(state: AppState, conn: &SouthConn, cmd: SouthCommand) {
    let exchange = cmd.exchange().unwrap_or("ctp");
    let underlying = cmd.underlying.as_deref().unwrap_or("");
    let route = ReplyRoute::Direct(conn.sink.clone());
    match state.option_chain.query(exchange, underlying) {
        Ok(p) => {
            let ev = ClientEvent::option_chain(p.exchange, p.underlying, p.trading_day, p.options);
            send_event(&state, &conn.strategy, &route, &ev).await;
        }
        Err(msg) => {
            let ev = ClientEvent::error(msg, Some(conn.strategy.clone()));
            send_event(&state, &conn.strategy, &route, &ev).await;
        }
    }
}

/// subscribe_option_chain：按(连接,underlying)登记；立即回 ack + 当前快照，之后由推送
/// 任务按 push_interval_ms 合并变更直连推送（不入 hub）。
async fn subscribe_option_chain(state: AppState, conn: &SouthConn, cmd: SouthCommand) {
    let exchange = cmd.exchange().unwrap_or("ctp");
    let underlying = cmd.underlying.as_deref().unwrap_or("");
    let route = ReplyRoute::Direct(conn.sink.clone());
    match state.option_chain.subscribe(
        conn.id,
        &conn.strategy,
        conn.sink.clone(),
        exchange,
        underlying,
    ) {
        Ok(p) => {
            let ack = ClientEvent::ack(
                format!("已订阅 {} 期权链 {}", p.exchange, p.underlying),
                Some(conn.strategy.clone()),
            );
            send_event(&state, &conn.strategy, &route, &ack).await;
            let ev = ClientEvent::option_chain(p.exchange, p.underlying, p.trading_day, p.options);
            send_event(&state, &conn.strategy, &route, &ev).await;
        }
        Err(msg) => {
            let ev = ClientEvent::error(msg, Some(conn.strategy.clone()));
            send_event(&state, &conn.strategy, &route, &ev).await;
        }
    }
}

/// unsubscribe_option_chain：释放该连接对某标的的期权链订阅与兴趣登记。
async fn unsubscribe_option_chain(state: AppState, conn: &SouthConn, cmd: SouthCommand) {
    let route = ReplyRoute::Direct(conn.sink.clone());
    let exchange = match crate::option_chain::OptionChainService::validate_exchange(
        cmd.exchange().unwrap_or("ctp"),
    ) {
        Ok(e) => e,
        Err(msg) => {
            let ev = ClientEvent::error(msg, Some(conn.strategy.clone()));
            send_event(&state, &conn.strategy, &route, &ev).await;
            return;
        }
    };
    let underlying = cmd.underlying.as_deref().unwrap_or("").trim();
    if underlying.is_empty() {
        let ev = ClientEvent::error(
            "unsubscribe_option_chain 需要 underlying",
            Some(conn.strategy.clone()),
        );
        send_event(&state, &conn.strategy, &route, &ev).await;
        return;
    }
    let existed = state.option_chain.unsubscribe(conn.id, underlying);
    let msg = if existed {
        format!("已退订 {} 期权链 {}", exchange, underlying)
    } else {
        format!("未订阅 {} 期权链 {}", exchange, underlying)
    };
    let ev = ClientEvent::ack(msg, Some(conn.strategy.clone()));
    send_event(&state, &conn.strategy, &route, &ev).await;
}

/// 解析一条 K线订阅命令的标的列表：优先 `symbols[]`，否则回退单标的 instrument()。
fn kline_symbols(cmd: &SouthCommand) -> Vec<String> {
    let list: Vec<String> = cmd
        .symbols
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if !list.is_empty() {
        return list;
    }
    cmd.instrument()
        .map(|s| vec![s.to_string()])
        .unwrap_or_default()
}

/// subscribe_kline：校验 exchange/周期/标的后登记（幂等）；交易所侧下轮对账增订。
async fn subscribe_kline(state: AppState, strategy: String, cmd: SouthCommand) {
    if let Some(err) = validate_kline(&state, &cmd) {
        send_event(
            &state,
            &strategy,
            &ReplyRoute::Hub,
            &ClientEvent::error(err, Some(strategy.clone())),
        )
        .await;
        return;
    }
    let exchange = cmd.exchange().unwrap_or_default().to_string();
    let symbols = kline_symbols(&cmd);
    if symbols.is_empty() {
        send_event(
            &state,
            &strategy,
            &ReplyRoute::Hub,
            &ClientEvent::error(
                "subscribe_kline 需要 symbols[] 或 symbol",
                Some(strategy.clone()),
            ),
        )
        .await;
        return;
    }
    let all_contracts = cmd.all_contracts.unwrap_or(false);
    state
        .kline
        .subscribe(&strategy, &exchange, &symbols, all_contracts);
    let scope = if all_contracts {
        "全部合约"
    } else {
        "仅主力"
    };
    let msg = format!(
        "已订阅 {} 个 {} 1m K线标的（{scope}）",
        symbols.len(),
        exchange
    );
    send_event(
        &state,
        &strategy,
        &ReplyRoute::Hub,
        &ClientEvent::ack(msg, Some(strategy.clone())),
    )
    .await;
}

/// unsubscribe_kline：移除该策略对应订阅（归零自动向交易所退订）。
async fn unsubscribe_kline(state: AppState, strategy: String, cmd: SouthCommand) {
    if let Some(err) = validate_kline(&state, &cmd) {
        send_event(
            &state,
            &strategy,
            &ReplyRoute::Hub,
            &ClientEvent::error(err, Some(strategy.clone())),
        )
        .await;
        return;
    }
    let exchange = cmd.exchange().unwrap_or_default().to_string();
    let symbols = kline_symbols(&cmd);
    if !symbols.is_empty() {
        state.kline.unsubscribe(&strategy, &exchange, &symbols);
    }
    let msg = if symbols.is_empty() {
        "未指定标的，无退订".to_string()
    } else {
        format!("已退订 {} 个 {} 1m K线标的", symbols.len(), exchange)
    };
    send_event(
        &state,
        &strategy,
        &ReplyRoute::Hub,
        &ClientEvent::ack(msg, Some(strategy.clone())),
    )
    .await;
}

/// K线命令公共校验：exchange 必填且受支持、周期仅支持 1m。返回错误文案。
fn validate_kline(state: &AppState, cmd: &SouthCommand) -> Option<String> {
    let Some(exchange) = cmd.exchange() else {
        return Some("subscribe_kline 缺少 exchange".to_string());
    };
    // 注册表内已配置的交易所（含自定义 xili 端点名）优先；ctp 在未编译 feature
    // 时没有 provider，但南向订阅登记仍应可用，故保留已知 K 线交易所白名单兜底。
    const KNOWN_KLINE_VENUES: &[&str] = &["binance", "deribit", "hyperliquid", "ctp", "xili"];
    if !state.exchanges.is_supported(exchange) && !KNOWN_KLINE_VENUES.contains(&exchange) {
        return Some(format!("K线暂不支持交易所 `{exchange}`"));
    }
    match trading_core::protocol::normalize_kline_interval(cmd.interval.as_deref()) {
        Some(_) => None,
        None => Some(format!(
            "不支持的 K线周期 `{}`（本期仅 1m）",
            cmd.interval.as_deref().unwrap_or("")
        )),
    }
}

async fn place_order(state: AppState, strategy: String, cmd: SouthCommand) {
    // —— WS 专属前置（dispatch 契约不变）：缺字段直接 REJECTED 回调 ——
    let exchange = match cmd.exchange() {
        Some(e) => e.to_string(),
        None => {
            return reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                None,
                None,
                "缺少 exchange",
            )
            .await
        }
    };
    let account = cmd.account.clone().unwrap_or_else(|| "default".to_string());
    let instrument = match cmd.instrument() {
        Some(s) => s.to_string(),
        None => {
            return reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                None,
                None,
                "缺少 instrument/symbol",
            )
            .await
        }
    };
    let side: Side = match cmd.side() {
        Some(s) => s,
        None => {
            return reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                None,
                None,
                "side 非法（long/short）",
            )
            .await
        }
    };
    let order_type: OrderType = cmd.order_type();
    let instrument_type = instrument_type_of(cmd.instrument_type.as_deref());
    let price = cmd.price.unwrap_or(Decimal::ZERO);

    // WS 下单必带 signal_id；同策略在途信号重复直接忽略（不下单、不回推）。
    let orders = state.store.order_repo().expect("order repo after recover");
    let signal_id = match cmd
        .signal_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(s) => s.to_string(),
        None => {
            return reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                None,
                None,
                "缺少 signal_id",
            )
            .await
        }
    };
    if orders.get_active_by_signal(&strategy, &signal_id).is_some() {
        warn!(%signal_id, strategy = %strategy, "duplicate in-flight signal_id, command ignored");
        return;
    }

    // cid：WS 沿用合法自带值（压测），否则服务端生成。
    let client_order_id = choose_client_order_id(cmd.client_order_id.as_deref());
    let input = PlaceOrderInput {
        exchange,
        account,
        instrument,
        instrument_type,
        side,
        order_type,
        // WS SouthCommand 无 tif 字段：保持原行为默认 GTC。
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: cmd.quantity.unwrap_or(Decimal::ZERO),
        order_cash: cmd.order_cash.unwrap_or(Decimal::ZERO),
        reduce_only: cmd.reduce_only,
        set_leverage_explicit: cmd.leverage.is_some(),
        leverage: cmd.leverage.unwrap_or(1),
        strategy_name: Some(strategy.clone()),
        signal_id: Some(signal_id.clone()),
        client_order_id,
    };

    // 共享内核；后台事件发回本策略连接。
    match submit_order_core(state.clone(), input, Callback::ToStrategy(strategy.clone())).await {
        Ok(_) => {}
        Err(OrderCoreError::Reject(reason)) => {
            reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                reason.client_order_id.as_deref(),
                Some(&signal_id),
                &reason.message,
            )
            .await;
        }
        Err(OrderCoreError::DuplicateSignal(sig)) => {
            warn!(signal_id = %sig, strategy = %strategy, "duplicate signal lost race, command ignored");
        }
    }
}

/// 解析条件主类 wire 串。
fn parse_condition_kind(raw: &str) -> Option<WatchConditionKind> {
    Some(match raw.trim().to_ascii_lowercase().as_str() {
        "roi" => WatchConditionKind::Roi,
        "price" => WatchConditionKind::Price,
        "position" => WatchConditionKind::Position,
        "profit_drawdown" | "drawdown" => WatchConditionKind::ProfitDrawdown,
        _ => return None,
    })
}

/// 解析规则类型 wire 串（缺省 risk）。
fn parse_rule_type(raw: Option<&str>) -> Result<WatchRuleType, String> {
    Ok(
        match raw.unwrap_or("risk").trim().to_ascii_lowercase().as_str() {
            "risk" => WatchRuleType::Risk,
            "new" => WatchRuleType::New,
            other => return Err(format!("rule_type `{other}` 非法（允许 new/risk）")),
        },
    )
}

/// create_rule：策略端按「账户 + 交易所 + 标的 + 方向」创建盯盘规则，全程不接触
/// position_id/rule_id（内部按内存活跃仓位解析绑定；链式规则暂不开放远程创建）。
async fn create_rule(state: AppState, strategy: String, cmd: SouthCommand) {
    // `Result<T,String>` 失败统一回 error 帧，消除重复的 match+return 样板。
    macro_rules! try_field {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(reason) => return rule_error(&state, &strategy, &reason).await,
            }
        };
        ($e:expr, $msg:expr) => {
            match $e {
                Some(v) => v,
                None => return rule_error(&state, &strategy, $msg).await,
            }
        };
    }

    // —— 账户解析（与 place_order 同口径，账户必须在 account.csv 且交易所匹配）——
    let exchange = try_field!(cmd.exchange().map(str::to_string), "缺少 exchange");
    let account = cmd.account.clone().unwrap_or_else(|| "default".to_string());
    let venue = resolve_venue(&exchange);
    let trading_account = try_field!(state.resolve_trading_account(&venue, &account));
    let rule_type = try_field!(parse_rule_type(cmd.rule_type.as_deref()));

    // 标的/方向随规则类型区分：
    // * new 开仓：必须给 instrument + side（开仓方向），position_id 固定 0；
    // * risk 平仓：不使用 instrument/side，按 cmd.position_id 绑定活跃仓位，
    //   命中时交易所/标的/合约形状/平仓方向全部从该仓位派生。
    let (instrument, open_side, position_id) = match rule_type {
        WatchRuleType::New => {
            let instrument_raw = try_field!(cmd.instrument(), "缺少 instrument/symbol");
            let instrument = state.exchanges.normalize_instrument(&venue, instrument_raw);
            let side = try_field!(cmd.side(), "side 非法（long/short）");
            (instrument, Some(side), 0u64)
        }
        WatchRuleType::Risk => {
            // risk 规则行的下单要素以绑定仓位为准，instrument 占位不消费。
            let instrument = cmd
                .instrument()
                .map(|s| state.exchanges.normalize_instrument(&venue, s))
                .unwrap_or_default();
            (instrument, None, cmd.position_id.unwrap_or(0))
        }
    };
    let condition_kind = try_field!(
        parse_condition_kind(cmd.condition_kind.as_deref().unwrap_or("roi")),
        "condition_kind 非法（允许 roi/price/position/profit_drawdown）"
    );
    let condition_instrument = cmd
        .condition_instrument
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        // 跨标的条件（如 FILUSDT）同样按归属所归一大小写。
        .map(|s| state.exchanges.normalize_instrument(&venue, s));
    let operator = try_field!(
        cmd.operator
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        "缺少 operator（>= <= > < ==）"
    );
    let value = try_field!(cmd.value, "缺少 value 阈值");
    let action = match cmd
        .action
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("self") => WatchRuleAction::UseSelf,
        Some(other) => try_field!(
            WatchRuleAction::parse_wire(other),
            "action 非法（支持 self 或 rule:<目标规则id>）"
        ),
    };

    // 仓位/规则仓储：进程内单例，从统一存储取（建规则的仓位存在性校验与落库）。
    let positions = state
        .store
        .position_repo()
        .expect("position repo after recover");
    let watch_rules = state.store.rule_repo().expect("rule repo after recover");

    let input = RuleCreateInput {
        account_id: trading_account.id,
        rule_type,
        position_id,
        // venue 已是全局精确名，直接作为规则存储口径（无别名归一）。
        exchange: venue,
        instrument,
        instrument_type: instrument_type_of(cmd.instrument_type.as_deref()),
        open_side,
        condition_kind,
        condition_instrument,
        operator,
        value,
        action,
        order_type: cmd.order_type(),
        quantity: cmd.quantity.unwrap_or(Decimal::ZERO),
        // new 规则现金口径：与 quantity 二选一，命中时换算数量。
        order_cash: cmd.order_cash.unwrap_or(Decimal::ZERO),
        // 缺省 0：纯构造层把 0 解释为「全平 1」，避免协议层预设业务默认。
        quantity_pct: cmd.quantity_pct.unwrap_or(Decimal::ZERO),
        leverage: cmd.leverage.unwrap_or(1),
        price: cmd.price.unwrap_or(Decimal::ZERO),
        pending: cmd.pending,
    };

    // —— 纯校验/构造（仓位存在性在此判定）→ 落规则表（状态机外的普通插入）——
    let rule = match build_rule(&input, &positions) {
        Ok(r) => r,
        Err(reason) => return rule_error(&state, &strategy, &reason.to_string()).await,
    };
    // 链式动作：目标规则必须存在（未软删）且为 pending，等待本规则激活。
    if let Some(WatchRuleAction::ActivateRule { rule_id: target }) = rule.parsed_action() {
        let target_error = match watch_rules.get(target) {
            Some(t) if t.status == trading_models::WatchRuleStatus::Pending => None,
            Some(t) => Some(format!(
                "链式目标规则 {target} 不是 pending（当前 {:?}）",
                t.status
            )),
            None => Some(format!("链式目标规则 {target} 不存在")),
        };
        if let Some(reason) = target_error {
            return rule_error(&state, &strategy, &reason).await;
        }
    }
    match watch_rules.insert(rule) {
        Ok(stored) => {
            info!(
                rule_id = stored.id,
                rule_type = ?stored.rule_type,
                position_id = stored.position_id,
                account = %account,
                strategy = %strategy,
                condition = %stored.condition_name(),
                "watch rule created"
            );
            let type_wire = if matches!(stored.rule_type, WatchRuleType::New) {
                "new"
            } else {
                "risk"
            };
            let ev = ClientEvent::ack(
                format!("规则创建成功（{} {}）", type_wire, stored.condition_name()),
                Some(strategy.clone()),
            );
            send_event(&state, &strategy, &ReplyRoute::Hub, &ev).await;
        }
        Err(e) => rule_error(&state, &strategy, &format!("规则落库失败: {e}")).await,
    }
}

/// create_rule 失败统一回 error 帧（不带任何 id）。
async fn rule_error(state: &AppState, strategy: &str, msg: &str) {
    warn!(strategy = %strategy, msg, "create_rule rejected");
    let ev = ClientEvent::error(msg.to_string(), Some(strategy.to_string()));
    send_event(state, strategy, &ReplyRoute::Hub, &ev).await;
}

/// get_order：查询单笔订单，返回与下单回报同形的快照。
///
/// 支持两个等价的键：`client_order_id` 或 `signal_id`（后者配合握手策略身份）。
/// 业务查询（活动内存 → 当日 tombstone → 历史归档 CSV）统一走
/// `crate::order_query::query_orders`，与 REST `GET /orders` 共用；本函数只做
/// WS 入参校验与应答封装。
async fn get_order(state: AppState, strategy: String, cmd: SouthCommand, route: &ReplyRoute) {
    let exchange = match cmd.exchange() {
        Some(e) => e.to_string(),
        None => return reject(&state, &strategy, route, None, None, "缺少 exchange").await,
    };
    let account = match cmd
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(a) => a.to_string(),
        None => return reject(&state, &strategy, route, None, None, "缺少 account").await,
    };
    let cid = cmd
        .client_order_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let signal_id = cmd
        .signal_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // cid 与 signal_id 至少给一个。
    if cid.is_none() && signal_id.is_none() {
        return reject(
            &state,
            &strategy,
            route,
            cid.as_deref(),
            None,
            "缺少 client_order_id 或 signal_id",
        )
        .await;
    }

    // 映射为统一查询参数；strategy_name 填握手身份，core 据此限定只能查到本策略的单
    // （越权/查无结果一致，不泄露订单存在性）。账户/所解析也由 core 统一负责。
    let q = OrderQuery {
        account: Some(account),
        exchange: Some(exchange),
        client_order_id: cid,
        signal_id,
        strategy_name: Some(strategy.clone()),
        ..Default::default()
    };
    let order = match crate::order_query::query_orders(&state, q).await {
        // core 报错（账户/所无法解析）→ 带回错误原因。
        Err(e) => return reject(&state, &strategy, route, None, None, &e.0).await,
        Ok(rows) => rows.into_iter().next(),
    };
    let Some(order) = order else {
        return reject(&state, &strategy, route, None, None, "订单不存在").await;
    };

    let ev = ClientEvent::order_snapshot("order", order.status.wire(), &order);
    send_event(&state, &strategy, route, &ev).await;
}

/// get_orders：按 exchange+account 枚举未成交委托（固定 NEW+PARTIAL），分页返回。
///
/// 只读本地订单 store（含当日 tombstone），复用 [`crate::order_query::query_orders`]，
/// 不调交易所 API、无下单/撤单出口。作用域为握手策略身份（与 get_order 同口径）。
/// 元素字段复用 REST [`crate::api::dto::order::OrderDTO`]；空结果回空 `orders:[]`（非错误）。
async fn get_orders(state: AppState, strategy: String, cmd: SouthCommand, route: &ReplyRoute) {
    let exchange = match cmd.exchange() {
        Some(e) => e.to_string(),
        None => return reject(&state, &strategy, route, None, None, "缺少 exchange").await,
    };
    let account = match cmd
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(a) => a.to_string(),
        None => return reject(&state, &strategy, route, None, None, "缺少 account").await,
    };

    // 分页沿用 REST 工具的 0 校验与 500 钳制；缺省每页 100（规格假设，page 缺省 1）。
    let params =
        match crate::api::envelope::page_params(cmd.page, Some(cmd.page_size.unwrap_or(100))) {
            Ok(p) => p,
            Err(e) => {
                let ev = ClientEvent::error(e.message, Some(strategy.clone()));
                return send_event(&state, &strategy, route, &ev).await;
            }
        };

    // 状态固定仅未成交（NEW+PARTIAL），不开放 status 入参；side 透传由 core 校验合法性。
    let q = OrderQuery {
        account: Some(account),
        exchange: Some(exchange),
        instrument: cmd.instrument().map(str::to_string),
        side: cmd.side.clone(),
        status: vec!["NEW".to_string(), "PARTIAL".to_string()],
        strategy_name: Some(strategy.clone()),
        ..Default::default()
    };
    let orders = match crate::order_query::query_orders(&state, q).await {
        Ok(rows) => rows,
        // 账户/所无法解析、参数非法：统一回 error 帧（WS 不细分错误码）。
        Err(e) => {
            let ev = ClientEvent::error(e.0, Some(strategy.clone()));
            return send_event(&state, &strategy, route, &ev).await;
        }
    };

    // 业务载荷复用 REST 投影（完整字段），再按 id 倒序分页。
    let dtos: Vec<crate::api::dto::order::OrderDTO> = orders
        .iter()
        .map(crate::api::dto::order::OrderDTO::from)
        .collect();
    let (page, total) = crate::api::envelope::paginate(dtos, params, |d| d.id);
    let frame = serde_json::json!({
        "type": "orders",
        "status": "OK",
        "orders": page,
        "total": total,
        "page": params.page,
        "page_size": params.page_size,
    });
    send_value(&state, &strategy, route, &frame).await;
}

async fn cancel_order(state: AppState, strategy: String, cmd: SouthCommand) {
    let input = CancelOrderInput {
        client_order_id: cmd
            .client_order_id
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .to_string(),
        account: cmd.account.clone(),
        exchange: None,
    };
    // 共享内核；后台撤单事件发回本策略连接。
    match submit_cancel_core(state.clone(), input, Callback::ToStrategy(strategy.clone())).await {
        Ok(_) => {}
        Err(CancelCoreError::Reject(reason)) => {
            reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                reason.client_order_id.as_deref(),
                None,
                &reason.message,
            )
            .await;
        }
        Err(CancelCoreError::NotFound(cid)) => {
            reject(
                &state,
                &strategy,
                &ReplyRoute::Hub,
                Some(&cid),
                None,
                "订单不存在",
            )
            .await;
        }
    }
}

/// WS 获取仓位：**只读本地仓位表**（不调交易所 API），与 REST `GET /positions`
/// 走同一个 [`crate::position_query::query_positions`]。参数全部可选——传了筛选、
/// 不传不处理；返回元素字段与 REST `PositionDTO` 完全一致，仅外层帧封装不同。
async fn get_positions(state: AppState, strategy: String, cmd: SouthCommand, route: &ReplyRoute) {
    // SouthCommand -> 中性 PositionQuery（不传的字段保持 None=不筛选）。
    // account 是账户名；先取借用/拷贝字段、最后再 move 它，避免部分移动后再借用。
    let query = crate::api::filters::PositionQuery {
        account_id: None,
        exchange: cmd.exchange().map(str::to_string),
        instrument: cmd.instrument().map(str::to_string),
        instrument_type: cmd.instrument_type,
        side: cmd.side,
        min_roi: cmd.min_roi,
        max_roi: cmd.max_roi,
        deleted: cmd.deleted,
        account: cmd.account,
        page: None,
        page_size: None,
    };

    let positions = match crate::position_query::query_positions(&state, query).await {
        Ok(rows) => rows,
        // 账户/所无法解析、参数非法：统一回 error 帧（WS 不细分错误码）。
        Err(e) => {
            let ev = ClientEvent::error(e.message().to_string(), Some(strategy.clone()));
            return send_event(&state, &strategy, route, &ev).await;
        }
    };

    // 业务载荷复用 REST 投影（完整字段），外层包成 WS positions 帧。
    let dtos: Vec<serde_json::Value> = positions
        .iter()
        .map(crate::api::dto::position::PositionDTO::from)
        .map(serde_json::to_value)
        .map(|r| r.unwrap_or(serde_json::Value::Null))
        .collect();
    let frame = serde_json::json!({
        "type": "positions",
        "status": "OK",
        "positions": dtos,
    });
    send_value(&state, &strategy, route, &frame).await;
}

/// get_klines：只读本地（内存保留窗 + 归档 CSV），应答自定义 `kline_history` 帧。
/// 不调交易所（三家现场回补是后续 P4）；非法参数/未知所回 error，无数据回空数组。
async fn get_klines(state: AppState, strategy: String, cmd: SouthCommand, route: &ReplyRoute) {
    // 复用 K线命令公共校验（exchange 必填且四所白名单、interval 仅 1m）。
    if let Some(err) = validate_kline(&state, &cmd) {
        let ev = ClientEvent::error(err, Some(strategy.clone()));
        return send_event(&state, &strategy, route, &ev).await;
    }
    let exchange = cmd.exchange().unwrap_or_default().to_string();
    let Some(symbol) = cmd.instrument() else {
        let ev = ClientEvent::error(
            "get_klines 需要 symbol（或 instrument）".to_string(),
            Some(strategy.clone()),
        );
        return send_event(&state, &strategy, route, &ev).await;
    };
    // 区间非法（start≥end）：回 error。
    if let (Some(s), Some(e)) = (cmd.start_time, cmd.end_time) {
        if s >= e {
            let ev = ClientEvent::error(
                format!("get_klines 非法区间：start_time({s}) 必须 < end_time({e})"),
                Some(strategy.clone()),
            );
            return send_event(&state, &strategy, route, &ev).await;
        }
    }

    let page = match state
        .kline
        .history(&exchange, symbol, cmd.start_time, cmd.end_time, cmd.limit)
        .await
    {
        Ok(page) => page,
        Err(e) => {
            // 冷读 IO 异常等：WS 不细分错误码，回 error 帧。
            let ev = ClientEvent::error(format!("get_klines 失败：{e}"), Some(strategy.clone()));
            return send_event(&state, &strategy, route, &ev).await;
        }
    };

    let klines: Vec<serde_json::Value> = page
        .bars
        .iter()
        .map(crate::kline_history::bar_to_kline_event)
        .map(|k| serde_json::to_value(k).unwrap_or(serde_json::Value::Null))
        .collect();
    let frame = serde_json::json!({
        "type": "kline_history",
        "status": "OK",
        "exchange": exchange,
        "symbol": symbol,
        "interval": crate::kline::KLINE_INTERVAL,
        // 回带本次实际生效查询键（无 req_id 的应答归属依据）；空结果且无区间时为 null。
        "start_time": page.eff_start,
        "end_time": page.eff_end,
        "has_more": page.has_more,
        "klines": klines,
    });
    send_value(&state, &strategy, route, &frame).await;
}

async fn reject(
    state: &AppState,
    strategy: &str,
    route: &ReplyRoute,
    client_order_id: Option<&str>,
    signal_id: Option<&str>,
    msg: &str,
) {
    warn!(strategy = %strategy, client_order_id, signal_id, msg, "order rejected before placement");
    let mut ev = ClientEvent::error(msg.to_string(), Some(strategy.to_string()));
    ev.client_order_id = client_order_id.map(str::to_string);
    // 回传 signal_id，便于策略侧把被拒回报关联回原信号。
    ev.signal_id = signal_id.map(str::to_string);
    send_event(state, strategy, route, &ev).await;
}

fn with_cid(mut ev: ClientEvent, cid: &str) -> ClientEvent {
    ev.client_order_id = Some(cid.to_string());
    ev
}

/// 序列化事件并路由到策略连接；无连接时仅记录（策略可能已断线）。
async fn send_event(state: &AppState, strategy: &str, route: &ReplyRoute, ev: &ClientEvent) {
    let value = match serde_json::to_value(ev) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "serialize client event failed");
            return;
        }
    };
    send_value(state, strategy, route, &value).await
}

/// 把已构造好的 JSON 帧路由到策略连接（positions 等非 ClientEvent 强类型帧复用）。
async fn send_value(
    state: &AppState,
    strategy: &str,
    route: &ReplyRoute,
    value: &serde_json::Value,
) {
    match route {
        ReplyRoute::Hub => {
            if !state.hub.send(strategy, value).await {
                warn!(strategy = %strategy, event = ?value, "no live strategy connection, event dropped");
            } else {
                info!(strategy = %strategy, event = ?value, "callback sent to strategy");
            }
        }
        ReplyRoute::Direct(sink) => {
            let text = value.to_string();
            if let Err(e) = sink.send_text(text).await {
                warn!(strategy = %strategy, error = %e, "observer direct reply failed");
            } else {
                info!(strategy = %strategy, event = ?value, "observer reply sent");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        choose_client_order_id, new_client_id, submit_order_core, Callback, PlaceOrderInput,
    };
    use rust_decimal::Decimal;
    use std::str::FromStr;
    use std::sync::Arc;
    use trading_exchange::market::DesiredSource;
    use trading_models::{InstrumentType, Order, OrderStatus, OrderType, Side, TimeInForce};

    #[test]
    fn reuses_valid_client_supplied_cid() {
        let cid = format!("0x{}", "a".repeat(32));
        assert!(Order::is_valid_client_order_id(&cid));
        assert_eq!(choose_client_order_id(Some(&cid)), cid);
    }

    /// 南向标的类型映射：futures/option 各自命中，别名归一，其余（含缺省）为现货。
    #[test]
    fn instrument_type_maps_futures_option_and_default_spot() {
        use super::instrument_type_of;
        // 合约：本名与常见别名。
        assert_eq!(instrument_type_of(Some("futures")), InstrumentType::Futures);
        assert_eq!(
            instrument_type_of(Some("PERPETUAL")),
            InstrumentType::Futures
        );
        // 期权：本名与复数别名（此前漏配，会被错误归为现货）。
        assert_eq!(instrument_type_of(Some("option")), InstrumentType::Option);
        assert_eq!(instrument_type_of(Some("OPTIONS")), InstrumentType::Option);
        // 现货：未知值与缺省。
        assert_eq!(instrument_type_of(Some("spot")), InstrumentType::Spot);
        assert_eq!(instrument_type_of(None), InstrumentType::Spot);
    }

    /// 构造一条币安 USDM 永续规则行（step=0.001，tick=0.1，名义额下限 5）。
    fn binance_rule() -> trading_models::OrderRule {
        use rust_decimal::Decimal;
        use trading_models::{OrderRule, QtyUnit};
        let d = |s: &str| Decimal::from_str(s).unwrap();
        let mut r = OrderRule::new(
            "binance",
            "BTCUSDT",
            InstrumentType::Futures,
            QtyUnit::Base,
            Decimal::ONE,
            "USDT",
            "USDT",
            d("0.001"),
            "test",
            0,
        );
        r.price_tick = Some(d("0.1"));
        r.qty_min = Some(d("0.001"));
        r.qty_max = Some(d("1000"));
        r.notional_min = Some(d("5"));
        r
    }

    /// 阶段A：建单前数量须按步长对齐——市价单 0.00245534 → 0.002，
    /// 使订单行数量（=通知数量）等于实际可委托量。
    #[tokio::test]
    async fn submit_core_aligns_quantity_to_lot_step_before_insert() {
        // Arrange：起带 binance 账户的应用，并在规则表放入合成交易规则。
        let app = crate::api::test_support::app_with_accounts(
            "0,tb,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        app.state.store.order_rules().put(binance_rule());

        let d = |s: &str| rust_decimal::Decimal::from_str(s).unwrap();
        let input = PlaceOrderInput {
            exchange: "binance".into(),
            account: "tb".into(),
            instrument: "BTCUSDT".into(),
            instrument_type: InstrumentType::Futures,
            side: Side::Buy,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::Gtc,
            price: Decimal::ZERO,
            // 现金换算出的未对齐量。
            quantity: d("0.00245534"),
            order_cash: Decimal::ZERO,
            reduce_only: false,
            set_leverage_explicit: false,
            leverage: 1,
            strategy_name: None,
            signal_id: None,
            client_order_id: new_client_id(),
        };

        // Act
        let order = submit_order_core(app.state.clone(), input, Callback::Ignore)
            .await
            .unwrap();

        // Assert：订单行数量已对齐到 0.002（与实际仓位/通知一致）。
        assert_eq!(order.order_quantity, d("0.002"));
    }

    /// 现金口径计入规则行乘数：30000 ÷ (3000×10) = 1 手（限价单无需行情）。
    #[tokio::test]
    async fn submit_core_cash_quantity_accounts_rule_multiplier() {
        let app = crate::api::test_support::app_with_accounts(
            "0,tb,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let d = |s: &str| rust_decimal::Decimal::from_str(s).unwrap();
        let mut rule = binance_rule();
        rule.multiplier = d("10");
        rule.qty_step = d("1");
        rule.qty_min = Some(d("1"));
        app.state.store.order_rules().put(rule);

        let input = PlaceOrderInput {
            exchange: "binance".into(),
            account: "tb".into(),
            instrument: "BTCUSDT".into(),
            instrument_type: InstrumentType::Futures,
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: d("3000"),
            quantity: Decimal::ZERO,
            order_cash: d("30000"),
            reduce_only: false,
            set_leverage_explicit: false,
            leverage: 1,
            strategy_name: None,
            signal_id: None,
            client_order_id: new_client_id(),
        };

        let order = submit_order_core(app.state.clone(), input, Callback::Ignore)
            .await
            .unwrap();
        assert_eq!(order.order_quantity, d("1"));
    }

    // ---- 现金换算缺价：deribit 期权市价单经适配器参考价补价 ----

    /// 参考价恒返回 mark 的假适配器（模拟 deribit `public/ticker` 取数）；
    /// `place_order` 回 accepted，便于端到端断言数量换算。
    struct FixedRefApi(Decimal);
    #[async_trait::async_trait]
    impl ExchangeApi for FixedRefApi {
        fn exchange(&self) -> &str {
            "fake-opt"
        }
        async fn place_order(&self, _: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
            Ok(OrderAck {
                accepted: true,
                client_order_id: "x".into(),
                exchange_order_id: None,
                status: OrderStatus::New,
                message: None,
                placed_type: None,
                placed_price: None,
                placed_quantity: None,
                filled_price: None,
                filled_quantity: None,
            })
        }
        async fn cancel_order(&self, _: &str, _: &OrderRef) -> anyhow::Result<OrderAck> {
            anyhow::bail!("unused")
        }
        async fn query_order(&self, _: &str, _: &OrderRef) -> OrderLookup {
            OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(&self, instrument: &str) -> anyhow::Result<ReferencePrice> {
            Ok(ReferencePrice {
                instrument: instrument.to_string(),
                basis: trading_exchange::api::PriceBasis::Mark,
                price: self.0,
            })
        }
    }

    /// 假期权所 provider：`contract_spec` 给乘数 1、步长 0.1（真实 eth 期权口径），
    /// `requires_contract_multiplier=true`（与 deribit 一致）。
    struct FakeOptProvider(Decimal);
    impl VenueProvider for FakeOptProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange == "fake-opt"
        }
        fn contract_spec(&self, _: &str, _: &str) -> Option<trading_exchange::api::ContractSpec> {
            Some(trading_exchange::api::ContractSpec {
                multiplier: Decimal::ONE,
                lot_step: Some(Decimal::new(1, 1)),
            })
        }
        fn requires_contract_multiplier(&self) -> bool {
            true
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
            Ok(Arc::new(FixedRefApi(self.0)))
        }
    }

    fn cash_input(venue: &str, itype: InstrumentType, cash: &str) -> PlaceOrderInput {
        PlaceOrderInput {
            exchange: venue.into(),
            account: "default".into(),
            instrument: "ETH-27DEC26-3000-C".into(),
            instrument_type: itype,
            side: Side::Buy,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::Gtc,
            price: Decimal::ZERO,
            quantity: Decimal::ZERO,
            order_cash: Decimal::from_str(cash).unwrap(),
            reduce_only: false,
            set_leverage_explicit: false,
            leverage: 1,
            strategy_name: None,
            signal_id: None,
            client_order_id: new_client_id(),
        }
    }

    /// 本地 QuoteTable 无价（市场行情未订阅该标的）时，期权市价现金单经适配器
    /// `get_reference_price` 补价完成换算：cash=1、mark=0.05、乘数 1、步长 0.1
    /// → 1÷0.05=20 张（再按 0.1 对齐仍 20）。
    #[tokio::test]
    async fn market_cash_option_uses_adapter_reference_price_when_local_missing() {
        let app = crate::api::test_support::app_with_accounts(
            "0,default,fake-opt,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let state = crate::state::AppState {
            exchanges: Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
                FakeOptProvider(Decimal::from_str("0.05").unwrap()),
            )])),
            ..app.state
        };
        let order = submit_order_core(
            state.clone(),
            cash_input("fake-opt", InstrumentType::Option, "1"),
            Callback::Ignore,
        )
        .await
        .expect("应经适配器补价后换算成功");
        assert_eq!(order.order_quantity, Decimal::from_str("20").unwrap());
        let _ = state;
    }

    /// 适配器取价失败（如主网不可达）时按原语义拒单，错误带「无法取参考价」。
    #[tokio::test]
    async fn market_cash_option_rejects_when_adapter_reference_price_fails() {
        let app = crate::api::test_support::app_with_accounts(
            "0,default,fake-fail,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let state = crate::state::AppState {
            exchanges: Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
                FailingRefProvider,
            )])),
            ..app.state
        };
        let err = submit_order_core(
            state,
            cash_input_for(
                "fake-fail",
                InstrumentType::Option,
                "1",
                "ETH-27DEC26-3000-C",
            ),
            Callback::Ignore,
        )
        .await
        .expect_err("取价失败应拒");
        match err {
            crate::service::OrderCoreError::Reject(r) => {
                assert!(r.message.contains("无法取参考价"), "实际: {}", r.message)
            }
            crate::service::OrderCoreError::DuplicateSignal(_) => panic!("不应走重复信号"),
        };
    }

    /// 下单即回 FILLED ack 的假适配器：委托限价 78818 与真实成交均价 82950 分字段。
    struct FilledAckApi;
    #[async_trait::async_trait]
    impl ExchangeApi for FilledAckApi {
        fn exchange(&self) -> &str {
            "fake-fill"
        }
        async fn place_order(&self, req: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
            Ok(OrderAck {
                accepted: true,
                client_order_id: req.client_order_id.clone(),
                exchange_order_id: Some("456".into()),
                status: OrderStatus::Filled,
                message: None,
                placed_type: Some(OrderType::Limit),
                placed_price: Some(Decimal::from(78_818)),
                placed_quantity: Some(Decimal::new(2, 3)),
                filled_price: Some(Decimal::from(82_950)),
                filled_quantity: Some(Decimal::new(2, 3)),
            })
        }
        async fn cancel_order(&self, _: &str, _: &OrderRef) -> anyhow::Result<OrderAck> {
            anyhow::bail!("unused")
        }
        async fn query_order(&self, _: &str, _: &OrderRef) -> OrderLookup {
            OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(&self, _: &str) -> anyhow::Result<ReferencePrice> {
            anyhow::bail!("unused")
        }
    }

    struct FilledAckProvider;
    impl VenueProvider for FilledAckProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange == "fake-fill"
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
            Ok(Arc::new(FilledAckApi))
        }
    }

    /// 下单立即成交 ack：真实成交均价写 filled_price、委托限价写 order_price，
    /// 状态仍保持 NEW（PLACING→NEW）等统一终态事件推进。
    #[tokio::test]
    async fn filled_ack_persists_real_avg_price_not_limit_price() {
        let app = crate::api::test_support::app_with_accounts(
            "0,default,fake-fill,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let state = crate::state::AppState {
            exchanges: Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
                FilledAckProvider,
            )])),
            ..app.state
        };
        let orders = state.store.order_repo().unwrap();
        let input = PlaceOrderInput {
            exchange: "fake-fill".into(),
            account: "default".into(),
            instrument: "BTC".into(),
            instrument_type: InstrumentType::Futures,
            side: Side::Buy,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::Gtc,
            price: Decimal::ZERO,
            quantity: Decimal::new(2, 3),
            order_cash: Decimal::ZERO,
            reduce_only: false,
            set_leverage_explicit: false,
            leverage: 1,
            strategy_name: None,
            signal_id: None,
            client_order_id: new_client_id(),
        };
        let returned = submit_order_core(state.clone(), input, Callback::Ignore)
            .await
            .unwrap();
        let cid = returned.client_order_id.clone();

        let saved = wait_until(|| {
            orders
                .get_by_cid(&cid)
                .filter(|o| o.filled_price == Decimal::from(82_950))
        })
        .await;
        assert_eq!(saved.status, OrderStatus::New);
        assert_eq!(saved.order_price, Decimal::from(78_818));
        assert_eq!(saved.filled_price, Decimal::from(82_950));
        assert_eq!(saved.filled_quantity, Decimal::new(2, 3));
    }

    /// 取价必失败的桩：provider → api.get_reference_price 直接 bail。
    struct FailingRefApi;
    #[async_trait::async_trait]
    impl ExchangeApi for FailingRefApi {
        fn exchange(&self) -> &str {
            "fake-fail"
        }
        async fn place_order(&self, _: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
            anyhow::bail!("unused")
        }
        async fn cancel_order(&self, _: &str, _: &OrderRef) -> anyhow::Result<OrderAck> {
            anyhow::bail!("unused")
        }
        async fn query_order(&self, _: &str, _: &OrderRef) -> OrderLookup {
            OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(&self, _: &str) -> anyhow::Result<ReferencePrice> {
            anyhow::bail!("ticker unreachable")
        }
    }

    struct FailingRefProvider;
    impl VenueProvider for FailingRefProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange == "fake-fail"
        }
        fn contract_spec(&self, _: &str, _: &str) -> Option<trading_exchange::api::ContractSpec> {
            Some(trading_exchange::api::ContractSpec {
                multiplier: Decimal::ONE,
                lot_step: Some(Decimal::new(1, 1)),
            })
        }
        fn requires_contract_multiplier(&self) -> bool {
            true
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
            Ok(Arc::new(FailingRefApi))
        }
    }

    fn cash_input_for(
        venue: &str,
        itype: InstrumentType,
        cash: &str,
        instrument: &str,
    ) -> PlaceOrderInput {
        let mut input = cash_input(venue, itype, cash);
        input.instrument = instrument.to_string();
        input
    }

    // ---- get_order：南向 WS 查单（活动/tombstone/历史/缺参/越权）----

    /// 连上策略身份 s1 的南向 WS（dev 旁路：只带 strategy_name 即可）。
    async fn connect_south(
        url: &str,
        strategy: &str,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        let ws_url = format!("{url}?strategy_name={strategy}");
        tokio_tungstenite::connect_async(&ws_url).await.unwrap().0
    }

    /// 发一条 get_order 命令并读回一帧应答。
    async fn send_get_order(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        body: &str,
    ) -> serde_json::Value {
        use futures_util::{SinkExt, StreamExt};
        let cmd = format!(r#"{{"option":"get_order","exchange":"binance",{body}}}"#);
        ws.send(tokio_tungstenite::tungstenite::Message::Text(cmd.into()))
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        serde_json::from_str(msg.to_text().unwrap()).unwrap()
    }

    /// 装配一条挂在指定账户/策略下的订单（可指定终态/删除）。
    /// account_id 必须传该测试 app 解析出的真实账户 id（core 按账户归属过滤）。
    fn strategy_order(account_id: u64, cid: &str, strategy: &str, terminal: bool) -> Order {
        let mut o = Order::new(account_id, cid, "binance", "BTCUSDT", Side::Buy);
        o.strategy_name = Some(strategy.to_string());
        if terminal {
            o.status = OrderStatus::Filled;
            o.deleted = true;
        }
        o
    }

    #[tokio::test]
    async fn get_order_returns_active_order() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let cid = "0x000000000000000000000000000000a1";
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(strategy_order(acct_id, cid, "s1", false))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_order(
            &mut ws,
            &(r#""account":"alice","client_order_id":""#.to_owned() + cid + r#"""#),
        )
        .await;

        assert_eq!(v["type"], "order");
        assert_eq!(v["client_order_id"], cid);
        assert_eq!(v["status"], "PLACING");
        assert_eq!(v["exchange"], "binance");
    }

    #[tokio::test]
    async fn get_order_returns_terminal_tombstone() {
        // 当日终态单已软删：peek tombstone 仍须可读。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let cid = "0x000000000000000000000000000000a2";
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(strategy_order(acct_id, cid, "s1", true))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_order(
            &mut ws,
            &(r#""account":"alice","client_order_id":""#.to_owned() + cid + r#"""#),
        )
        .await;

        assert_eq!(v["client_order_id"], cid);
        assert_eq!(v["status"], "FILLED");
    }

    #[tokio::test]
    async fn get_order_falls_back_to_history_file() {
        // 跨日已 purge：内存无此单，从历史 CSV 回读。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let cid = "0x000000000000000000000000000000a3";
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        // 在历史日目录写订单（账户目录名 alice，account_id 取当前解析 id）。
        let dir = app.state.store.root().join("2026-09-19").join("alice");
        std::fs::create_dir_all(&dir).unwrap();
        let mut wtr = csv::Writer::from_path(dir.join("order.csv")).unwrap();
        wtr.serialize(strategy_order(acct_id, cid, "s1", true))
            .unwrap();
        wtr.flush().unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_order(
            &mut ws,
            &(r#""account":"alice","client_order_id":""#.to_owned() + cid + r#"""#),
        )
        .await;

        assert_eq!(v["client_order_id"], cid);
        assert_eq!(v["status"], "FILLED");
    }

    #[tokio::test]
    async fn get_order_errors_on_missing_cid() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        // 缺 client_order_id：error 帧。
        let v = send_get_order(&mut ws, r#""account":"alice""#).await;
        assert_eq!(v["type"], "error");
    }

    #[tokio::test]
    async fn get_order_rejects_other_strategy_order() {
        // 订单属于 s2：s1 不得查到（归属校验失败按查无处理）。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let cid = "0x000000000000000000000000000000a4";
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(strategy_order(acct_id, cid, "s2", false))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_order(
            &mut ws,
            &(r#""account":"alice","client_order_id":""#.to_owned() + cid + r#"""#),
        )
        .await;
        assert_eq!(v["type"], "error");
    }

    #[tokio::test]
    async fn get_order_supports_signal_id_key() {
        // WS get_order 也应支持按 signal_id（配合握手策略身份）查询，
        // 与 REST GET /orders 等价。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let cid = "0x000000000000000000000000000000a5";
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let mut o = strategy_order(acct_id, cid, "s1", true);
        o.signal_id = Some("sig-abc".into());
        app.state.store.order_repo().unwrap().insert(o).unwrap();
        let mut ws = connect_south(&url, "s1").await;

        // 只带 signal_id，不带 client_order_id。
        let v = send_get_order(&mut ws, r#""account":"alice","signal_id":"sig-abc""#).await;

        assert_eq!(v["type"], "order");
        assert_eq!(v["client_order_id"], cid);
        assert_eq!(v["signal_id"], "sig-abc");
    }

    #[test]
    fn generates_when_missing_or_invalid() {
        let g1 = choose_client_order_id(None);
        assert!(Order::is_valid_client_order_id(&g1));
        assert!(choose_client_order_id(Some("not-a-cid")).starts_with("0x"));
        assert!(choose_client_order_id(Some("0x123")).starts_with("0x"));
        // 两次生成不应相同。
        assert_ne!(choose_client_order_id(None), choose_client_order_id(None));
    }

    // ---- get_orders：南向 WS 未成交委托列表（只读/分页/过滤/隔离/错误）----

    /// 发一条 get_orders 命令并读回一帧应答（body 自带上 exchange/account 等字段）。
    async fn send_get_orders(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        body: &str,
    ) -> serde_json::Value {
        use futures_util::{SinkExt, StreamExt};
        let cmd = format!(r#"{{"option":"get_orders",{body}}}"#);
        ws.send(tokio_tungstenite::tungstenite::Message::Text(cmd.into()))
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        serde_json::from_str(msg.to_text().unwrap()).unwrap()
    }

    /// 装配一条指定状态/软删标记、归属指定策略的订单（默认 BTCUSDT 买入）。
    fn order_with_status(
        account_id: u64,
        cid: &str,
        strategy: &str,
        status: OrderStatus,
        deleted: bool,
    ) -> Order {
        let mut o = Order::new(account_id, cid, "binance", "BTCUSDT", Side::Buy);
        o.strategy_name = Some(strategy.to_string());
        o.status = status;
        o.deleted = deleted;
        o
    }

    /// 仅未成交（NEW+PARTIAL）：PLACING 与终态（含 tombstone）不返回；元素字段与 REST OrderDTO 同口径。
    #[tokio::test]
    async fn get_orders_returns_only_unfilled() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let repo = app.state.store.order_repo().unwrap();
        repo.insert(order_with_status(
            acct_id,
            "0x0000000000000000000000000000b101",
            "s1",
            OrderStatus::New,
            false,
        ))
        .unwrap();
        repo.insert(order_with_status(
            acct_id,
            "0x0000000000000000000000000000b102",
            "s1",
            OrderStatus::Partial,
            false,
        ))
        .unwrap();
        repo.insert(order_with_status(
            acct_id,
            "0x0000000000000000000000000000b103",
            "s1",
            OrderStatus::Placing,
            false,
        ))
        .unwrap();
        repo.insert(order_with_status(
            acct_id,
            "0x0000000000000000000000000000b104",
            "s1",
            OrderStatus::Filled,
            true,
        ))
        .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(&mut ws, r#""exchange":"binance","account":"alice""#).await;

        assert_eq!(v["type"], "orders");
        assert_eq!(v["status"], "OK");
        assert_eq!(v["total"], 2);
        assert_eq!(v["page"], 1);
        assert_eq!(v["page_size"], 100);
        let orders = v["orders"].as_array().unwrap();
        assert_eq!(orders.len(), 2);
        // 元素状态只可能是 NEW/PARTIAL，PLACING 与终态单不出现。
        assert!(orders.iter().all(|o| {
            let s = o["status"].as_str().unwrap();
            s == "NEW" || s == "PARTIAL"
        }));
        assert!(!orders
            .iter()
            .any(|o| o["client_order_id"] == "0x0000000000000000000000000000b103"));
        // 字段与 REST OrderDTO 同口径：至少含 instrument/side/created_at。
        assert!(orders[0].get("instrument").is_some());
        assert!(orders[0].get("side").is_some());
        assert!(orders[0].get("created_at").is_some());
    }

    /// 分页：缺省每页 100、page 缺省 1；显式 page=2 取第二页；total 为全量。
    #[tokio::test]
    async fn get_orders_paginates_and_reports_total() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let repo = app.state.store.order_repo().unwrap();
        for i in 0..150u64 {
            let cid = format!("0x{:032x}", i + 1);
            repo.insert(order_with_status(
                acct_id,
                &cid,
                "s1",
                OrderStatus::New,
                false,
            ))
            .unwrap();
        }
        let mut ws = connect_south(&url, "s1").await;

        let first = send_get_orders(&mut ws, r#""exchange":"binance","account":"alice""#).await;
        assert_eq!(first["total"], 150);
        assert_eq!(first["page"], 1);
        assert_eq!(first["page_size"], 100);
        assert_eq!(first["orders"].as_array().unwrap().len(), 100);

        let second = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","page":2"#,
        )
        .await;
        assert_eq!(second["total"], 150);
        assert_eq!(second["page"], 2);
        assert_eq!(second["orders"].as_array().unwrap().len(), 50);
    }

    /// page_size 超上限钳到 500。
    #[tokio::test]
    async fn get_orders_clamps_page_size() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(order_with_status(
                acct_id,
                "0x0000000000000000000000000000c101",
                "s1",
                OrderStatus::New,
                false,
            ))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","page_size":1000"#,
        )
        .await;
        assert_eq!(v["type"], "orders");
        assert_eq!(v["page_size"], 500);
    }

    /// 空结果：返回空 orders 列表（非错误）。
    #[tokio::test]
    async fn get_orders_empty_is_not_error() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(&mut ws, r#""exchange":"binance","account":"alice""#).await;
        assert_eq!(v["type"], "orders");
        assert_eq!(v["total"], 0);
        assert!(v["orders"].as_array().unwrap().is_empty());
    }

    /// 可选 instrument/side 透传过滤。
    #[tokio::test]
    async fn get_orders_filters_by_instrument_and_side() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let repo = app.state.store.order_repo().unwrap();
        let mut btc_buy = order_with_status(
            acct_id,
            "0x0000000000000000000000000000d101",
            "s1",
            OrderStatus::New,
            false,
        );
        btc_buy.instrument = "BTCUSDT".into();
        btc_buy.side = Side::Buy;
        let mut eth_buy = order_with_status(
            acct_id,
            "0x0000000000000000000000000000d102",
            "s1",
            OrderStatus::New,
            false,
        );
        eth_buy.instrument = "ETHUSDT".into();
        eth_buy.side = Side::Buy;
        let mut btc_sell = order_with_status(
            acct_id,
            "0x0000000000000000000000000000d103",
            "s1",
            OrderStatus::New,
            false,
        );
        btc_sell.instrument = "BTCUSDT".into();
        btc_sell.side = Side::Sell;
        repo.insert(btc_buy).unwrap();
        repo.insert(eth_buy).unwrap();
        repo.insert(btc_sell).unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let by_instrument = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","instrument":"BTCUSDT""#,
        )
        .await;
        assert_eq!(by_instrument["total"], 2);

        let by_side = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","instrument":"BTCUSDT","side":"buy""#,
        )
        .await;
        assert_eq!(by_side["total"], 1);
    }

    /// 越权隔离：他策略（s2）的未成交单，s1 查不到。
    #[tokio::test]
    async fn get_orders_isolates_other_strategy() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(order_with_status(
                acct_id,
                "0x0000000000000000000000000000e101",
                "s2",
                OrderStatus::New,
                false,
            ))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(&mut ws, r#""exchange":"binance","account":"alice""#).await;
        assert_eq!(v["type"], "orders");
        assert_eq!(v["total"], 0);
    }

    /// 缺 exchange/account、page/page_size 为 0、未知账户：一律 error 帧带原因。
    #[tokio::test]
    async fn get_orders_rejects_invalid_params() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        let missing_exchange = send_get_orders(&mut ws, r#""account":"alice""#).await;
        assert_eq!(missing_exchange["type"], "error");
        assert!(missing_exchange["message"]
            .as_str()
            .unwrap()
            .contains("exchange"));

        let missing_account = send_get_orders(&mut ws, r#""exchange":"binance""#).await;
        assert_eq!(missing_account["type"], "error");
        assert!(missing_account["message"]
            .as_str()
            .unwrap()
            .contains("account"));

        let zero_page = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","page":0"#,
        )
        .await;
        assert_eq!(zero_page["type"], "error");

        let zero_page_size = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","page_size":0"#,
        )
        .await;
        assert_eq!(zero_page_size["type"], "error");

        let unknown_account =
            send_get_orders(&mut ws, r#""exchange":"binance","account":"ghost""#).await;
        assert_eq!(unknown_account["type"], "error");
        assert!(!unknown_account["message"].as_str().unwrap().is_empty());
    }

    /// page 越界（total=1、page=2）：回空 orders 且 total 仍为全量（非错误）。
    #[tokio::test]
    async fn get_orders_page_out_of_range_returns_empty() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        app.state
            .store
            .order_repo()
            .unwrap()
            .insert(order_with_status(
                acct_id,
                "0x0000000000000000000000000000f101",
                "s1",
                OrderStatus::New,
                false,
            ))
            .unwrap();
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(
            &mut ws,
            r#""exchange":"binance","account":"alice","page":2"#,
        )
        .await;
        assert_eq!(v["type"], "orders");
        assert_eq!(v["total"], 1);
        assert!(v["orders"].as_array().unwrap().is_empty());
    }

    /// 未知交易所：不 panic，回 error 帧，message 带原因（未知/无法解析）。
    #[tokio::test]
    async fn get_orders_unknown_exchange_errors() {
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_orders(&mut ws, r#""exchange":"bogus","account":"alice""#).await;
        assert_eq!(v["type"], "error");
        assert!(v["message"].as_str().unwrap().contains("未知"));
    }

    // ---- get_positions：南向 WS 查本地仓位（不调交易所 API / 过滤 / 完整字段 / 空）----

    /// 发一条 get_positions 命令并读回一帧应答（body 为 JSON 片段，可空）。
    async fn send_get_positions(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        body: &str,
    ) -> serde_json::Value {
        use futures_util::{SinkExt, StreamExt};
        // body 为空时不补逗号，避免 {"option":"get_positions",} 这种非法 JSON。
        let cmd = if body.trim().is_empty() {
            r#"{"option":"get_positions"}"#.to_string()
        } else {
            format!(r#"{{"option":"get_positions",{body}}}"#)
        };
        ws.send(tokio_tungstenite::tungstenite::Message::Text(cmd.into()))
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        serde_json::from_str(msg.to_text().unwrap()).unwrap()
    }

    // ---- get_klines：南向 WS 本地历史取数（热读/空/翻页/错误）----

    /// 发一条 get_klines 命令（body 为 exchange 之后的 JSON 片段）并读回一帧。
    async fn send_get_klines(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        body: &str,
    ) -> serde_json::Value {
        use futures_util::{SinkExt, StreamExt};
        let cmd = format!(r#"{{"option":"get_klines",{body}}}"#);
        ws.send(tokio_tungstenite::tungstenite::Message::Text(cmd.into()))
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        serde_json::from_str(msg.to_text().unwrap()).unwrap()
    }

    /// 往内存 BarTable 灌入最近 n 根（结束于当前分钟）binance BTCUSDT bar，返回各 start。
    fn seed_recent_bars(state: &crate::state::AppState, n: i64) -> Vec<i64> {
        use chrono::TimeZone;
        use trading_models::Bar;
        let now_min = chrono::Utc::now().timestamp_millis() / 60_000 * 60_000;
        let mut starts = Vec::new();
        for i in 0..n {
            let start = now_min - (n - 1 - i) * 60_000;
            let day: u32 = chrono::Utc
                .timestamp_millis_opt(start)
                .single()
                .unwrap()
                .format("%Y%m%d")
                .to_string()
                .parse()
                .unwrap();
            let mut b = Bar::new("binance", "BTCUSDT", day, start, start + 60_000);
            b.close = rust_decimal::Decimal::from(100 + i);
            state.store.bar_table().upsert(b);
            starts.push(start);
        }
        starts
    }

    #[tokio::test]
    async fn get_klines_explicit_window_returns_frame_and_keys() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let starts = seed_recent_bars(&app.state, 3);
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_klines(
            &mut ws,
            &format!(
                r#""exchange":"binance","symbol":"BTCUSDT","start_time":{},"end_time":{}"#,
                starts[0],
                starts[2] + 60_000
            ),
        )
        .await;

        assert_eq!(v["type"], "kline_history");
        assert_eq!(v["status"], "OK");
        assert_eq!(v["exchange"], "binance");
        assert_eq!(v["symbol"], "BTCUSDT");
        assert_eq!(v["interval"], "1m");
        assert_eq!(v["start_time"], starts[0]);
        assert_eq!(v["end_time"], starts[2] + 60_000);
        assert_eq!(v["has_more"], false);
        assert_eq!(v["klines"].as_array().unwrap().len(), 3);
        // 元素与实时推送同形（venue/start/flatten 公共字段）。
        assert_eq!(v["klines"][0]["venue"], "binance");
        assert_eq!(v["klines"][0]["start_time"], starts[0]);
        assert_eq!(v["klines"][0]["close"], 100);
    }

    #[tokio::test]
    async fn get_klines_no_data_returns_empty_list_not_error() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        let v = send_get_klines(&mut ws, r#""exchange":"binance","symbol":"ETHUSDT""#).await;
        assert_eq!(v["type"], "kline_history");
        assert_eq!(v["status"], "OK");
        assert_eq!(v["klines"].as_array().unwrap().len(), 0);
        assert_eq!(v["has_more"], false);
    }

    #[tokio::test]
    async fn get_klines_limit_has_more_and_pagination_no_overlap() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let starts = seed_recent_bars(&app.state, 5);
        let mut ws = connect_south(&url, "s1").await;

        // 宽窗 + limit=2 → 最早 2 根、has_more=true。
        let v1 = send_get_klines(
            &mut ws,
            &format!(
                r#""exchange":"binance","symbol":"BTCUSDT","start_time":{},"end_time":{},"limit":2"#,
                starts[0],
                starts[4] + 60_000
            ),
        )
        .await;
        assert_eq!(v1["klines"].as_array().unwrap().len(), 2);
        assert_eq!(v1["klines"][0]["start_time"], starts[0]);
        assert_eq!(v1["klines"][1]["start_time"], starts[1]);
        assert_eq!(v1["has_more"], true);

        // 翻页：起点用上一页最后一根 start + step（左闭右开，无重叠）。
        let v2 = send_get_klines(
            &mut ws,
            &format!(
                r#""exchange":"binance","symbol":"BTCUSDT","start_time":{},"end_time":{},"limit":2"#,
                starts[2],
                starts[4] + 60_000
            ),
        )
        .await;
        assert_eq!(v2["klines"][0]["start_time"], starts[2]);
        assert_eq!(v2["klines"][1]["start_time"], starts[3]);
    }

    #[tokio::test]
    async fn get_klines_recent_default_returns_last_n_with_effective_keys() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let starts = seed_recent_bars(&app.state, 3);
        let mut ws = connect_south(&url, "s1").await;

        // 不给区间：取最近 N（默认 300，3 根全回），eff 键回填首/末根 start。
        let v = send_get_klines(&mut ws, r#""exchange":"binance","symbol":"BTCUSDT""#).await;
        assert_eq!(v["klines"].as_array().unwrap().len(), 3);
        assert_eq!(v["start_time"], starts[0]);
        assert_eq!(v["end_time"], starts[2]);
        assert_eq!(v["has_more"], false);
    }

    #[tokio::test]
    async fn get_klines_rejects_bad_params_with_error_frame() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        seed_recent_bars(&app.state, 1);
        let mut ws = connect_south(&url, "s1").await;

        // 未知所。
        let v = send_get_klines(&mut ws, r#""exchange":"x","symbol":"BTCUSDT""#).await;
        assert_eq!(v["type"], "error");
        // 缺 symbol。
        let v = send_get_klines(&mut ws, r#""exchange":"binance""#).await;
        assert_eq!(v["type"], "error");
        // 周期非 1m。
        let v = send_get_klines(
            &mut ws,
            r#""exchange":"binance","symbol":"BTCUSDT","interval":"5m""#,
        )
        .await;
        assert_eq!(v["type"], "error");
        // start≥end。
        let v = send_get_klines(
            &mut ws,
            r#""exchange":"binance","symbol":"BTCUSDT","start_time":100,"end_time":100"#,
        )
        .await;
        assert_eq!(v["type"], "error");
    }

    /// 在本地仓位表插入一条指定账户/标的/方向/合约形状的仓位，返回其本地 id。
    fn insert_position(
        state: &crate::state::AppState,
        account_id: u64,
        exchange: &str,
        instrument: &str,
        side: Side,
        itype: InstrumentType,
    ) -> u64 {
        let mut p = trading_models::Position::new(account_id, exchange, instrument, side);
        p.instrument_type = itype;
        state.store.positions().unwrap().insert(p).unwrap().id
    }

    #[tokio::test]
    async fn get_positions_reads_local_table_with_full_fields() {
        // Arrange：本地仓位表有一条活跃仓（不接入任何交易所适配器）。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let local_id = insert_position(
            &app.state,
            acct_id,
            "binance",
            "BTCUSDT",
            Side::Buy,
            InstrumentType::Futures,
        );
        let mut ws = connect_south(&url, "s1").await;

        // Act：不带任何过滤参数。
        let v = send_get_positions(&mut ws, "").await;

        // Assert：帧类型 positions，命中本地行，元素字段与 REST PositionDTO 同集（26）。
        assert_eq!(v["type"], "positions", "整帧: {v}");
        let list = v["positions"].as_array().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["id"], local_id);
        assert_eq!(list[0]["account_id"], acct_id);
        assert_eq!(list[0]["exchange"], "binance");
        assert_eq!(list[0]["instrument"], "BTCUSDT");
        assert_eq!(list[0]["side"], "BUY");
        assert_eq!(list[0]["deleted"], false);
        // 与 REST PositionDTO 完全一致的 26 个业务键。
        assert_eq!(
            list[0].as_object().unwrap().len(),
            26,
            "WS 仓位元素应含完整 26 字段: {}",
            list[0]
        );
    }

    #[tokio::test]
    async fn get_positions_no_args_returns_all_rows() {
        // Arrange：两个账户各一条仓位。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n2,bob,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let alice_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        let bob_id = app
            .state
            .resolve_trading_account("binance", "bob")
            .unwrap()
            .id;
        insert_position(
            &app.state,
            alice_id,
            "binance",
            "BTCUSDT",
            Side::Buy,
            InstrumentType::Futures,
        );
        insert_position(
            &app.state,
            bob_id,
            "binance",
            "ETHUSDT",
            Side::Sell,
            InstrumentType::Futures,
        );
        let mut ws = connect_south(&url, "s1").await;

        // Act + Assert：不传参=不筛选，返回两条（跨账户）。
        let v = send_get_positions(&mut ws, "").await;
        assert_eq!(v["positions"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn get_positions_filters_by_account_exchange_type_instrument() {
        // Arrange：同账户两条不同标的仓位。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        insert_position(
            &app.state,
            acct_id,
            "binance",
            "BTCUSDT",
            Side::Buy,
            InstrumentType::Futures,
        );
        insert_position(
            &app.state,
            acct_id,
            "binance",
            "ETHUSDT",
            Side::Buy,
            InstrumentType::Futures,
        );
        let mut ws = connect_south(&url, "s1").await;

        // Act：account+exchange+instrument_type+instrument 精确过滤。
        let v = send_get_positions(
            &mut ws,
            r#""account":"alice","exchange":"binance","instrument_type":"futures","instrument":"BTCUSDT""#,
        )
        .await;

        // Assert：仅命中 BTCUSDT 一条。
        let list = v["positions"].as_array().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["instrument"], "BTCUSDT");
    }

    #[tokio::test]
    async fn get_positions_no_match_returns_empty_list_not_error() {
        // Arrange：本地有一条 BTCUSDT 仓位。
        let app = crate::api::test_support::app_with_accounts(
            "1,alice,binance,\"{\"\"api_key\"\":\"\"K\"\",\"\"api_secret\"\":\"\"s\"\"}\",0,0,0\n",
        )
        .await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let acct_id = app
            .state
            .resolve_trading_account("binance", "alice")
            .unwrap()
            .id;
        insert_position(
            &app.state,
            acct_id,
            "binance",
            "BTCUSDT",
            Side::Buy,
            InstrumentType::Futures,
        );
        let mut ws = connect_south(&url, "s1").await;

        // Act：查一个不存在的标的（账户合法）。
        let v = send_get_positions(
            &mut ws,
            r#""account":"alice","exchange":"binance","instrument":"DOGEUSDT""#,
        )
        .await;

        // Assert：正常空列表，而非错误帧。
        assert_eq!(v["type"], "positions");
        assert_eq!(v["positions"].as_array().unwrap().len(), 0);
    }

    // ---- 手动撤单成功 → 关联规则语义退休（真机 rule7 卡 in_use 回归）----

    use std::time::Duration;

    use trading_exchange::api::{
        ExchangeApi, OrderAck, OrderLookup, OrderRef, PlaceOrderRequest, PositionInfo,
        ReferencePrice,
    };
    use trading_exchange::provider::VenueProvider;
    use trading_exchange::registry::ExchangeRegistry;
    use trading_models::{WatchConditionKind, WatchRule, WatchRuleAction, WatchRuleStatus};

    use super::{submit_cancel_core, CancelOrderInput};

    /// 撤单恒受理的假适配器：不发出任何网络请求，`cancel_order` 直接回 accepted。
    struct CancelOkApi;
    #[async_trait::async_trait]
    impl ExchangeApi for CancelOkApi {
        fn exchange(&self) -> &str {
            "cancel-ok"
        }
        async fn place_order(&self, _: &PlaceOrderRequest) -> anyhow::Result<OrderAck> {
            anyhow::bail!("本夹具只覆盖撤单路径")
        }
        async fn cancel_order(
            &self,
            _instrument: &str,
            order: &OrderRef,
        ) -> anyhow::Result<OrderAck> {
            Ok(OrderAck {
                accepted: true,
                client_order_id: order.client_order_id.clone(),
                exchange_order_id: Some("eid-cancel-ok".to_string()),
                status: OrderStatus::Canceled,
                message: None,
                placed_type: None,
                placed_price: None,
                placed_quantity: None,
                filled_price: None,
                filled_quantity: None,
            })
        }
        async fn query_order(&self, _: &str, _: &OrderRef) -> OrderLookup {
            OrderLookup::Unavailable
        }
        async fn get_positions(&self) -> anyhow::Result<Vec<PositionInfo>> {
            Ok(vec![])
        }
        async fn set_leverage(&self, _: &str, _: u32) -> anyhow::Result<()> {
            Ok(())
        }
        async fn get_reference_price(&self, _: &str) -> anyhow::Result<ReferencePrice> {
            anyhow::bail!("本夹具只覆盖撤单路径")
        }
    }

    /// 只产出 [`CancelOkApi`] 的假所 provider（精确名匹配，唯一所名 `cancel-ok`）。
    #[derive(Clone)]
    struct CancelOkProvider;
    impl VenueProvider for CancelOkProvider {
        fn matches(&self, exchange: &str) -> bool {
            exchange == "cancel-ok"
        }
        fn build_api(
            &self,
            _exchange: &str,
            _instrument_type: Option<&str>,
            _account: &str,
        ) -> anyhow::Result<Arc<dyn ExchangeApi>> {
            Ok(Arc::new(CancelOkApi))
        }
    }

    /// 起空账户应用，把交易所注册表替换为仅含「撤单恒受理」假所的注册表。
    async fn app_with_cancel_ok() -> crate::state::AppState {
        let app = crate::api::test_support::app_with_accounts("").await;
        crate::state::AppState {
            exchanges: Arc::new(ExchangeRegistry::from_providers(vec![Arc::new(
                CancelOkProvider,
            )])),
            ..app.state
        }
    }

    /// 撤单内核入参（账户/所固定为假所）。
    fn cancel_input(cid: &str) -> CancelOrderInput {
        CancelOrderInput {
            client_order_id: cid.to_string(),
            account: Some("default".to_string()),
            exchange: Some("cancel-ok".to_string()),
        }
    }

    /// 撤单 ack 在 spawn 的后台任务里落地，轮询至多 1s 等待谓词命中，超时即失败。
    async fn wait_until<T>(mut ready: impl FnMut() -> Option<T>) -> T {
        for _ in 0..50 {
            if let Some(value) = ready() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("等待撤单后台任务收口超时（>1s）");
    }

    /// 种一条非终态订单；with_rule=true 时同时种已 claim（in_use）的关联风控规则，
    /// 订单 rule_id 指向该规则；否则 rule_id=0（策略单）。返回 (cid, rule_id)。
    fn seed_cancel_order(state: &crate::state::AppState, with_rule: bool) -> (String, u64) {
        let cid = format!("0x{}", "c".repeat(32));
        let rule_id = if with_rule {
            let rules = state.store.rule_repo().unwrap();
            let rule = rules
                .insert(WatchRule::new_risk(
                    1,
                    1,
                    WatchConditionKind::Price,
                    Some("rb2612".to_string()),
                    ">=",
                    Decimal::ONE,
                    WatchRuleAction::UseSelf,
                    OrderType::Limit,
                    Decimal::from(4050),
                    Decimal::ZERO,
                    Decimal::ONE,
                ))
                .unwrap();
            // 规则已命中：active → in_use（等待平仓单终态退休）。
            assert!(rules.claim_self(rule.id).unwrap());
            rule.id
        } else {
            0
        };

        let mut order = Order::new(1, cid.clone(), "cancel-ok", "rb2612", Side::Sell);
        order.rule_id = rule_id;
        state.store.order_repo().unwrap().insert(order).unwrap();
        (cid, rule_id)
    }

    /// 手动撤 in_use 规则单成功：规则必须语义退休（retired + deleted），不复位 active。
    #[tokio::test]
    async fn cancel_accepted_retires_associated_inuse_rule() {
        // Arrange：in_use 风控规则 + 其非终态订单。
        let state = app_with_cancel_ok().await;
        let (cid, rule_id) = seed_cancel_order(&state, true);
        assert_ne!(rule_id, 0);

        // Act：手动撤单内核受理（后台任务执行适配器撤单 + 本地收口）。
        let returned = submit_cancel_core(state.clone(), cancel_input(&cid), Callback::Ignore)
            .await
            .unwrap();
        // 同步返回的是撤单前快照。
        assert_eq!(returned.status, OrderStatus::Placing);

        // Assert：规则语义退休（不是复位 active）；订单进入 Canceled 终态。
        let rules = state.store.rule_repo().unwrap();
        let rule = wait_until(|| rules.get_including_deleted(rule_id).filter(|r| r.deleted)).await;
        assert_eq!(
            rule.status,
            WatchRuleStatus::Retired,
            "手动撤单成功必须把 in_use 关联规则退休（真机 rule7 卡 in_use 回归）"
        );
        let orders = state.store.order_repo().unwrap();
        let order = wait_until(|| {
            orders
                .peek_by_cid(&cid)
                .filter(|o| o.status == OrderStatus::Canceled)
        })
        .await;
        assert_eq!(order.status, OrderStatus::Canceled);
    }

    /// 策略单（rule_id=0）撤单成功：无规则可退、幂等无副作用，订单照常 Canceled。
    #[tokio::test]
    async fn cancel_accepted_strategy_order_has_no_rule_to_retire() {
        // Arrange：无关联规则的策略单。
        let state = app_with_cancel_ok().await;
        let (cid, rule_id) = seed_cancel_order(&state, false);
        assert_eq!(rule_id, 0);

        // Act：撤单受理不报错。
        submit_cancel_core(state.clone(), cancel_input(&cid), Callback::Ignore)
            .await
            .unwrap();

        // Assert：订单终态 Canceled；规则表始终为空（没有任何退休动作）。
        let orders = state.store.order_repo().unwrap();
        let order = wait_until(|| {
            orders
                .peek_by_cid(&cid)
                .filter(|o| o.status == OrderStatus::Canceled)
        })
        .await;
        assert_eq!(order.status, OrderStatus::Canceled);
        assert!(state
            .store
            .rule_repo()
            .unwrap()
            .list_non_retired()
            .is_empty());
    }

    /// 发一条 K线命令并读回一帧应答。
    async fn send_kline(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        body: &str,
    ) -> serde_json::Value {
        use futures_util::{SinkExt, StreamExt};
        ws.send(tokio_tungstenite::tungstenite::Message::Text(body.into()))
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        serde_json::from_str(msg.to_text().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn subscribe_kline_acks_and_registers_then_disconnect_clears() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        // 订阅 CTP 具体合约 + 品种前缀。
        let v = send_kline(
            &mut ws,
            r#"{"option":"subscribe_kline","exchange":"ctp","instrument_type":"futures","symbols":["cu2512","cu"],"interval":"1m"}"#,
        )
        .await;
        assert_eq!(v["type"], "ack");
        // 登记表作用域快照立即含两符号（驱动交易所下轮增订）。
        assert_eq!(
            app.state
                .kline
                .source_for("ctp", InstrumentType::Futures)
                .symbols(),
            vec!["cu".to_string(), "cu2512".to_string()]
        );

        // 退订具体合约：只剩品种。
        let v = send_kline(
            &mut ws,
            r#"{"option":"unsubscribe_kline","exchange":"ctp","symbols":["cu2512"]}"#,
        )
        .await;
        assert_eq!(v["type"], "ack");
        assert_eq!(
            app.state
                .kline
                .source_for("ctp", InstrumentType::Futures)
                .symbols(),
            vec!["cu".to_string()]
        );

        // 关闭连接 → 断连清理：该策略订阅全部消失。
        use futures_util::StreamExt;
        ws.close(None).await.unwrap();
        // 给服务端读循环处理关闭帧的时间。
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut deadline = 0u32;
        while !app
            .state
            .kline
            .source_for("ctp", InstrumentType::Futures)
            .symbols()
            .is_empty()
            && deadline < 50
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            deadline += 1;
        }
        assert!(app
            .state
            .kline
            .source_for("ctp", InstrumentType::Futures)
            .symbols()
            .is_empty());
        let _ = ws.next().await;
    }

    #[tokio::test]
    async fn subscribe_kline_all_contracts_acks_scope_and_unsubscribe_clears_both_modes() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        // all_contracts=true：ack 文案标注“全部合约”。
        let v = send_kline(
            &mut ws,
            r#"{"option":"subscribe_kline","exchange":"ctp","instrument_type":"futures","symbols":["cu"],"all_contracts":true}"#,
        )
        .await;
        assert_eq!(v["type"], "ack");
        assert!(
            v["message"].as_str().unwrap_or("").contains("全部合约"),
            "ack 应标注订阅范围: {v}"
        );

        // 退订不传开关：两种模式的 key 都摘除，作用域快照清空。
        let v = send_kline(
            &mut ws,
            r#"{"option":"unsubscribe_kline","exchange":"ctp","symbols":["cu"]}"#,
        )
        .await;
        assert_eq!(v["type"], "ack");
        assert!(app
            .state
            .kline
            .source_for("ctp", InstrumentType::Futures)
            .symbols()
            .is_empty());

        // 缺省（不传开关）：按“仅主力”登记并回显。
        let v = send_kline(
            &mut ws,
            r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu"]}"#,
        )
        .await;
        assert_eq!(v["type"], "ack");
        assert!(
            v["message"].as_str().unwrap_or("").contains("仅主力"),
            "缺省 ack 应标注仅主力: {v}"
        );
        assert_eq!(
            app.state
                .kline
                .source_for("ctp", InstrumentType::Futures)
                .symbols(),
            vec!["cu".to_string()]
        );
    }

    #[tokio::test]
    async fn subscribe_kline_rejects_bad_interval_and_unknown_venue() {
        let app = crate::api::test_support::app_with_accounts("").await;
        let url = crate::api::test_support::serve_south_ws(&app.state).await;
        let mut ws = connect_south(&url, "s1").await;

        let v = send_kline(
            &mut ws,
            r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu2512"],"interval":"5m"}"#,
        )
        .await;
        assert_eq!(v["type"], "error");

        let v = send_kline(
            &mut ws,
            r#"{"option":"subscribe_kline","exchange":"nope","symbols":["x"]}"#,
        )
        .await;
        assert_eq!(v["type"], "error");

        // 缺 exchange（validate 返回 None 分支：exchange 缺失）。
        let v = send_kline(&mut ws, r#"{"option":"subscribe_kline","symbols":["x"]}"#).await;
        assert_eq!(v["type"], "error");

        // 被拒后登记表保持为空。
        assert!(app
            .state
            .kline
            .source_for("ctp", InstrumentType::Futures)
            .symbols()
            .is_empty());
    }

    // ---- W7（实现plan §5 裁定 v1.1）：Polymarket 既有机制零特判回归 ----
    // 热加载 / 重启恢复 / 跨日落盘 / 手动下单同入口——全部复用与既有所相同的
    // 通用代码路径，此处按 polymarket 行数据回归证明无特判需求。

    /// polymarket 账户行（credentials JSON：api_key 空回退私钥推导地址；
    /// api_secret 为官方公共测试私钥，与 W7 本地 mock 联调专用）。
    const PM_CSV: &str = "0,pm1,polymarket,\"{\"\"api_key\"\":\"\"\"\",\"\"api_secret\"\":\"\"e908f86dbb4d55ac876378565aafeabc187f6690f046459397b17d9b9a19688e\"\"}\",0,0,0\n";

    /// 同目录二次 bootstrap（模拟重启）。
    async fn reopen(app: &crate::api::test_support::TestApp) -> trading_store::init::Initialized {
        trading_store::init::Initialized::bootstrap(trading_store::init::InitParams {
            data_dir: app.dir.to_str().unwrap(),
            clock: Arc::new(store_core::MockClock::new(1_700_000_000_000)),
            flush_interval: None,
            account_file: app.account_csv.clone(),
            account_key_file: app.account_key.clone(),
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn pm_hot_reload_generic_ports_no_special_case() {
        // 空表启动 → 追加 polymarket 行 → reload：目标供给/精确匹配/connect/
        // build_api 全部走既有通用端口，服务层零新代码。
        let app = crate::api::test_support::app_with_accounts("").await;
        assert!(
            trading_exchange::port::AccountTargets::active_targets(&app.state.accounts)
                .iter()
                .all(|t| t.exchange != "polymarket")
        );

        std::fs::write(
            &app.account_csv,
            format!("{}{}", crate::api::test_support::ACCOUNT_HEADER, PM_CSV),
        )
        .unwrap();
        app.state.accounts.reload().unwrap();

        let targets = trading_exchange::port::AccountTargets::active_targets(&app.state.accounts);
        assert!(
            targets
                .iter()
                .any(|t| t.exchange == "polymarket" && t.account == "pm1"),
            "热加载后目标集应含 polymarket：{targets:?}"
        );
        assert!(app.state.exchanges.is_supported("polymarket"));
        // resolve（凭证解密）与 connect（provider 路由）零特判命中。
        let resolved = app
            .state
            .resolve_trading_account("polymarket", "pm1")
            .unwrap();
        assert_eq!(resolved.name, "pm1");
        let api = app
            .state
            .exchanges
            .connect("polymarket", Some("spot"), "pm1")
            .unwrap();
        assert_eq!(api.exchange(), "polymarket");
        // 上层按账户表去重出的交易所名包含 polymarket（market services 门控同源）。
        assert!(app
            .state
            .accounts
            .distinct_exchanges()
            .contains(&"polymarket".to_string()));
    }

    #[tokio::test]
    async fn pm_restart_recovery_reads_back_order_and_position() {
        // 落 polymarket 订单/仓位 → flush → 二次 bootstrap 回读（机制跨所一致）。
        let app = crate::api::test_support::app_with_accounts(PM_CSV).await;
        let acct_id = app
            .state
            .resolve_trading_account("polymarket", "pm1")
            .unwrap()
            .id;
        let mut order = Order::new(acct_id, "0xfeedface", "polymarket", "1075", Side::Buy);
        order.instrument_type = InstrumentType::Spot;
        order.status = OrderStatus::Filled;
        order.filled_price = Decimal::from_str("0.42").unwrap();
        order.filled_quantity = Decimal::from_str("100").unwrap();
        order.exchange_order_id = Some("0xserveroid".into());
        app.state.store.orders().unwrap().insert(order).unwrap();
        insert_position(
            &app.state,
            acct_id,
            "polymarket",
            "1075",
            Side::Buy,
            InstrumentType::Spot,
        );
        app.state.store.flush().unwrap();

        let reopened = reopen(&app).await;
        let orders = reopened.store.orders().unwrap();
        let back = orders
            .list_including_deleted()
            .into_iter()
            .find(|o| o.client_order_id == "0xfeedface")
            .expect("重启后 polymarket 订单应回读");
        assert_eq!(back.exchange, "polymarket");
        assert_eq!(back.status, OrderStatus::Filled);
        assert_eq!(back.exchange_order_id.as_deref(), Some("0xserveroid"));
        let positions = reopened.store.position_repo().unwrap().list_active();
        assert!(positions.iter().any(|p| {
            p.exchange == "polymarket"
                && p.instrument == "1075"
                && p.instrument_type == InstrumentType::Spot
        }));
    }

    #[tokio::test]
    async fn pm_cross_day_flush_and_reopen_keeps_rows() {
        // 当日落盘 → 时钟跨 UTC 日界 → run_tick 滚动 → 新日重启回读。
        let app = crate::api::test_support::app_with_accounts(PM_CSV).await;
        let acct_id = app
            .state
            .resolve_trading_account("polymarket", "pm1")
            .unwrap()
            .id;
        let mut order = Order::new(acct_id, "0xcrossday", "polymarket", "1075", Side::Buy);
        order.instrument_type = InstrumentType::Spot;
        order.status = OrderStatus::Filled;
        app.state.store.orders().unwrap().insert(order).unwrap();
        app.state.store.flush().unwrap();

        // 跨日 tick（与 trading-store rollover 同一驱动收口，交易所无关）：
        // 首次仅落当日；推过 UTC 日界后二次 tick 触发日切并写新日目录。
        let mut last_day: Option<String> = None;
        store_core::run_tick(
            app.state.store.core().as_ref(),
            app.state.store.root(),
            &mut last_day,
        )
        .unwrap();
        app.clock.set(1_700_000_000_000 + 86_400_000 + 1_000);
        let outcome = store_core::run_tick(
            app.state.store.core().as_ref(),
            app.state.store.root(),
            &mut last_day,
        )
        .unwrap();
        assert!(outcome.rolled_over, "应发生日切");
        assert_eq!(
            store_core::day_key(1_700_000_000_000 + 86_400_000),
            outcome.day
        );

        // 新日重开（重启恢复路径取最新日目录）：polymarket 行仍在。
        let reopened =
            trading_store::init::Initialized::bootstrap(trading_store::init::InitParams {
                data_dir: app.dir.to_str().unwrap(),
                clock: Arc::new(store_core::MockClock::new(
                    1_700_000_000_000 + 86_400_000 + 2_000,
                )),
                flush_interval: None,
                account_file: app.account_csv.clone(),
                account_key_file: app.account_key.clone(),
            })
            .await
            .unwrap();
        assert!(reopened
            .store
            .orders()
            .unwrap()
            .list_including_deleted()
            .iter()
            .any(|o| o.client_order_id == "0xcrossday" && o.exchange == "polymarket"));
    }

    #[tokio::test]
    async fn pm_manual_order_same_entry_cash_and_new() {
        // 手动下单与规则链共用 submit_order_core 入口：order_cash 经 cashqty
        // 通用换算 → 步长对齐 → 既有注册表 connect → 本地 mock CLOB 受理 NEW。
        // venue 端点经 [polymarket] 覆盖指向 127.0.0.1，全程零外联、零真实订单。
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen2 = Arc::clone(&seen);
        let mock = axum::Router::new()
            .route(
                "/auth/derive-api-key",
                axum::routing::get(|| async {
                    r#"{"apiKey":"k1","secret":"c2VjcmV0","passphrase":"p1"}"#
                }),
            )
            .route(
                "/order",
                axum::routing::post(move |body: String| {
                    let seen = Arc::clone(&seen2);
                    async move {
                        seen.lock().unwrap().push(body);
                        r#"{"success":true,"errorMsg":"","orderID":"0xmockoid","status":"live"}"#
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, mock).await;
        });

        let mut venue = crate::venue_config::default_configs();
        venue.polymarket = trading_exchange::polymarket::provider::PolymarketConfig {
            rest_base_url: base.clone(),
            data_base_url: base,
            ws_base_url: "ws://127.0.0.1:1".into(),
        };
        let app = crate::api::test_support::app_with_accounts_and_venue(PM_CSV, venue).await;
        let d = |s: &str| Decimal::from_str(s).unwrap();

        // 预热规则行（tick 0.01 / step 0.01 / min 1）与盘口（买吃 ask 0.53）。
        let mut row = trading_models::OrderRule::new(
            "polymarket",
            "1075",
            InstrumentType::Spot,
            trading_models::QtyUnit::Base,
            Decimal::ONE,
            "USDC",
            "USDC",
            d("0.01"),
            "test",
            0,
        );
        row.price_tick = Some(d("0.01"));
        row.qty_min = Some(d("1"));
        row.extra.insert(
            "exchange_address".into(),
            "0xE111180000d2663C0091e4f400237545B87B996B".into(),
        );
        row.extra.insert("domain_version".into(), "2".into());
        app.state.store.order_rules().put(row);
        app.state.store.quotes().put(
            &trading_models::Instrument::new(
                trading_models::Venue::Polymarket,
                trading_models::MarketKind::Spot,
                "1075",
            ),
            trading_models::Quote {
                last: None,
                mark: None,
                mid: Some(d("0.52")),
                book: Some(trading_models::TopOfBook::new(
                    Some(d("0.51")),
                    Some(d("0.53")),
                )),
                ts_exchange_ms: 1,
                ts_recv_ms: 1,
            },
        );

        let input = PlaceOrderInput {
            exchange: "polymarket".into(),
            account: "pm1".into(),
            instrument: "1075".into(),
            instrument_type: InstrumentType::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::Gtc,
            price: Decimal::ZERO,
            quantity: Decimal::ZERO,
            order_cash: d("10.5"),
            reduce_only: false,
            set_leverage_explicit: false,
            leverage: 1,
            strategy_name: None,
            signal_id: None,
            client_order_id: new_client_id(),
        };
        let created = submit_order_core(app.state.clone(), input, Callback::Ignore)
            .await
            .unwrap();
        // 现金换算（10.5÷0.53 截断 8 位）后按步长对齐 19.81（通用 cashqty+rule 路径）。
        assert_eq!(created.order_quantity, d("19.81"));
        assert_eq!(created.status, OrderStatus::Placing);

        // spawn 的 REST 下单异步收敛到 NEW（mock 受理）。
        let orders = app.state.store.order_repo().unwrap();
        let mut final_status = created.status;
        for _ in 0..200 {
            let o = orders.get_by_cid(&created.client_order_id).unwrap();
            final_status = o.status;
            if matches!(o.status, OrderStatus::New) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(final_status, OrderStatus::New, "mock 受理应收敛 NEW");

        let bodies = seen.lock().unwrap();
        assert_eq!(bodies.len(), 1, "mock 应恰收到一笔 POST /order");
        let body: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
        assert_eq!(body["orderType"], "FAK", "市价→FAK 转换在适配器内完成");
        assert_eq!(body["order"]["side"], "BUY");
        // 委托量 ×1e6：19.81 份 = 19810000。
        assert_eq!(body["order"]["takerAmount"], "19810000");
    }
}
