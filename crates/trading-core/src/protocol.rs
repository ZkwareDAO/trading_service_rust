//! 线上报文协议（三个进程共享同一份定义，避免字符串各自漂移）：
//!
//! * 南向（strategy -> trading-service）：[`SouthCommand`]，`option` 取值
//!   `place_order` / `cancel_order` / `get_order` / `get_positions` / `create_rule`
//!   （create_rule 的规则字段见结构体尾部；place_order/new 规则可选 `leverage`；
//!   get_order 必填 account/exchange/client_order_id，返回订单与下单回报同形；
//!   get_positions 只读本地仓位、参数全部可选，与 REST `GET /positions` 同逻辑；
//!   get_orders 按 exchange+account 枚举未成交（NEW+PARTIAL）、page/page_size 分页，
//!   元素字段与 REST OrderDTO 同口径）；
//! * 北向（交易所 -> trading-service）：[`NorthMessage`]，
//!   `type=register` 注册 REST 基址，`type=order_event` 推送订单回报；
//! * 交易所 REST（trading-service -> 交易所）：[`RestPlaceOrder`] /
//!   [`RestCancelOrder`] / [`RestAck`]；
//! * 回报/应答（trading-service -> strategy）：[`ClientEvent`]。

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use trading_models::{KlineExtra, Order, OrderStatus, OrderType, Side};

use crate::decimal_wire;

/// 交易所 REST：下单路径。
pub const REST_PLACE_PATH: &str = "/orders";
/// 交易所 REST：撤单路径。
pub const REST_CANCEL_PATH: &str = "/orders/cancel";
/// 交易所 REST：持仓查询路径。
pub const REST_POSITIONS_PATH: &str = "/positions";

// =============================================================================
// 南向：strategy -> trading-service
// =============================================================================

/// 策略端命令。字段全部宽松可选，由服务层按 `option` 校验必填项。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SouthCommand {
    /// place_order / cancel_order / get_position。
    pub option: String,
    /// 策略身份；同时是回报路由键。
    #[serde(default)]
    pub strategy_name: Option<String>,
    /// 早期示例里的身份字段，作为 strategy_name 的回退（线兼容旧名）。
    #[serde(default, alias = "strategy_mock")]
    pub strategy: Option<String>,
    /// 目标交易所名（xili / binance…）。线兼容旧字段名 exchange_mock。
    #[serde(default, alias = "exchange_mock")]
    pub exchange: Option<String>,
    /// 账户名（v0 由服务映射为 account_id）。
    #[serde(default)]
    pub account: Option<String>,
    /// 交易所原生标的；兼容旧示例的 symbol。
    #[serde(default)]
    pub instrument: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    /// long/short（兼容 buy/sell）。
    #[serde(default)]
    pub side: Option<String>,
    /// limit/market…，缺省 limit。
    #[serde(default)]
    pub order_type: Option<String>,
    /// 委托价；市价单可省略。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub price: Option<Decimal>,
    /// 委托数量。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub quantity: Option<Decimal>,
    /// 撤单目标：客户订单号（查单首选键）。
    #[serde(default)]
    pub client_order_id: Option<String>,
    /// 标的类型：spot / futures（perpetual/swap 同义）。缺省按 spot。
    #[serde(default, alias = "instrumentType")]
    pub instrument_type: Option<String>,
    /// 杠杆倍数：place_order 期货开仓消费。三态语义：缺省 None=不下发
    /// set_leverage（维持账户当前杠杆）；显式给值（含 1）= 下单前总是下发该倍数。
    /// create_rule 的 new 规则同样消费；平仓单（reduce_only=true）不消费。
    #[serde(default)]
    pub leverage: Option<u64>,
    /// 只减仓不反手：true=立即平仓信号（配合反向下单，全平/减仓由 quantity 决定）；
    /// 缺省 false=普通开仓。平仓单不触发 set_leverage。仅单向(BOTH)持仓生效。
    #[serde(default)]
    pub reduce_only: bool,
    /// risk 风控规则绑定的本地仓位 id（值来自 get_position 回填的 position_id）；
    /// place_order 不消费。create_rule 的 risk 规则必填，服务端按此取活跃仓位。
    #[serde(default)]
    pub position_id: Option<u64>,
    /// 来源信号 id：place_order 必填（WS 下单必带）；一个 signal_id 仅对应一笔订单，
    /// 重复 signal_id 的下单命令直接忽略（不重复下单）。规则单不带。
    #[serde(default)]
    pub signal_id: Option<String>,
    /// 下单金额（报价币种计，如 USDT）。与 quantity 二选一：
    /// 传了 quantity 用 quantity；否则用 order_cash ÷ 参考价换算出 quantity
    /// （limit 用委托价；market 用盘口可成交价、回退估值价 mark>mid>last）。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub order_cash: Option<Decimal>,
    /// get_positions 过滤：最小 ROI（比率，如 0.1）。仅查询消费，其余命令忽略。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub min_roi: Option<Decimal>,
    /// get_positions 过滤：最大 ROI。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub max_roi: Option<Decimal>,
    /// get_positions 过滤：0=仅活跃、1=已平仓、不传=全部（与 REST 一致）。
    #[serde(default)]
    pub deleted: Option<i64>,
    /// get_orders 分页：页码（>=1，缺省 1；0 非法）。其余命令忽略。
    #[serde(default)]
    pub page: Option<usize>,
    /// get_orders 分页：每页条数（缺省 100、上限 500 钳制；0 非法）。其余命令忽略。
    #[serde(default)]
    pub page_size: Option<usize>,

    // —— create_rule 专用（place_order 等命令忽略；全部可选，服务层按 rule_type 校验）——
    /// 规则类型：new（开仓）/ risk（风控）。缺省 risk。
    #[serde(default)]
    pub rule_type: Option<String>,
    /// 条件主类：roi / price / position / profit_drawdown。
    #[serde(default, alias = "condition")]
    pub condition_kind: Option<String>,
    /// price_/position_ 条件的标的后缀；空=绑定仓位自身标的。
    #[serde(default, alias = "conditionSymbol")]
    pub condition_instrument: Option<String>,
    /// 条件比较操作符：>= <= > < ==。
    #[serde(default)]
    pub operator: Option<String>,
    /// 条件阈值（比率/价格/数量）。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub value: Option<Decimal>,
    /// 命中动作：self（执行本规则）。链式 rule:<id> 本期不开放远程创建。
    #[serde(default)]
    pub action: Option<String>,
    /// risk 按持仓比例减/平仓（1=全平、0.5=半仓）；与 quantity 绝对量互斥。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub quantity_pct: Option<Decimal>,
    /// 创建为 pending（链式后继，等待激活）；缺省 active。
    #[serde(default)]
    pub pending: bool,

    // —— subscribe_kline / unsubscribe_kline 专用（其余命令忽略）——
    /// 要订阅的标的列表：具体合约（BTCUSDT/cu2512）或 CTP 品种前缀（cu）。
    /// 兼容单标的 `symbol`：未给 symbols 时服务层回退取 instrument()。
    #[serde(default)]
    pub symbols: Vec<String>,
    /// K线周期；缺省/仅支持 "1m"。
    #[serde(default)]
    pub interval: Option<String>,
    /// K线订阅范围开关：false/缺省＝品种前缀订阅只推当前主力合约；
    /// true＝推该品种全部在交易合约。仅对品种前缀（如 CTP `cu`）生效，
    /// 具体合约订阅（如 `cu2512`）不受影响；非 CTP 所无品种语义，开关为 no-op。
    #[serde(default, alias = "allContracts")]
    pub all_contracts: Option<bool>,

    // —— get_klines 专用（其余命令忽略；全部可选）——
    /// 历史 K线查询起点（UTC 毫秒，含）；缺省=取最近 N 根。
    #[serde(default)]
    pub start_time: Option<i64>,
    /// 历史 K线查询终点（UTC 毫秒，不含）；缺省=开放。
    #[serde(default)]
    pub end_time: Option<i64>,
    /// 返回根数上限；缺省/0 用服务默认（300），超过服务硬上限（1500）截断。
    #[serde(default)]
    pub limit: Option<usize>,

    // —— 期权链命令专用（get_option_chain / subscribe_option_chain /
    // unsubscribe_option_chain；其余命令忽略）——
    /// 标的品种代码（如 rb/cu）；期权链按此筛选合约。
    #[serde(default)]
    pub underlying: Option<String>,
}

/// K线周期统一归一：空/1m/1min/1minute → "1m"；其余 None（本期仅支持 1m）。
pub fn normalize_kline_interval(raw: Option<&str>) -> Option<&'static str> {
    match raw.unwrap_or("1m").trim().to_ascii_lowercase().as_str() {
        "" | "1m" | "1min" | "1minute" => Some("1m"),
        _ => None,
    }
}

/// 标的类型归一化：futures/perpetual/swap/futures_usdm -> futures，option -> option，
/// 其余视为 spot。
pub fn normalize_instrument_type(raw: Option<&str>) -> String {
    match raw.unwrap_or("spot").trim().to_ascii_lowercase().as_str() {
        "futures" | "perpetual" | "perp" | "swap" | "usdm" | "futures_usdm" => {
            "futures".to_string()
        }
        "option" | "options" => "option".to_string(),
        _ => "spot".to_string(),
    }
}

impl SouthCommand {
    pub fn option_kind(&self) -> String {
        self.option.trim().to_ascii_lowercase()
    }

    pub fn strategy(&self) -> Option<&str> {
        self.strategy_name
            .as_deref()
            .or(self.strategy.as_deref())
            .filter(|s| !s.is_empty())
    }

    pub fn exchange(&self) -> Option<&str> {
        self.exchange.as_deref().filter(|s| !s.is_empty())
    }

    pub fn instrument(&self) -> Option<&str> {
        self.instrument
            .as_deref()
            .or(self.symbol.as_deref())
            .filter(|s| !s.is_empty())
    }

    pub fn side(&self) -> Option<Side> {
        self.side.as_deref().and_then(Side::from_wire)
    }

    pub fn order_type(&self) -> OrderType {
        OrderType::from_wire(self.order_type.as_deref().unwrap_or("limit"))
    }
}

// =============================================================================
// 北向：交易所 -> trading-service
// =============================================================================

/// 交易所在北向 WS 上发送的消息。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NorthMessage {
    /// register / order_event。
    #[serde(rename = "type")]
    pub kind: String,
    /// 交易所实例名（register 与回报均携带）。
    #[serde(default)]
    pub name: Option<String>,
    /// register：交易所 REST 基址，如 http://127.0.0.1:40513。
    #[serde(default)]
    pub rest_base_url: Option<String>,
    /// order_event：订单回报体。
    #[serde(default)]
    pub event: Option<OrderEvent>,
}

impl NorthMessage {
    pub fn is_register(&self) -> bool {
        self.kind.eq_ignore_ascii_case("register")
    }
}

/// 交易所订单回报。`client_order_id` 原样带回，是匹配与路由的首选键。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderEvent {
    pub client_order_id: String,
    /// NEW / PARTIAL / FILLED / CANCELED / REJECTED / EXPIRED / UNKNOWN。
    pub status: String,
    #[serde(default)]
    pub exchange_order_id: Option<String>,
    /// 成交均价（兼容旧字段名 avg_price）。
    #[serde(default, alias = "avg_price")]
    #[serde(with = "decimal_wire::opt")]
    pub filled_price: Option<Decimal>,
    /// 累计成交量（兼容旧字段名 cum_qty）。
    #[serde(default, alias = "cum_qty")]
    #[serde(with = "decimal_wire::opt")]
    pub filled_quantity: Option<Decimal>,
    #[serde(default)]
    pub exchange_update_time: Option<String>,
    #[serde(default)]
    pub message: Option<String>,

    /// 合约 / 标的名（如 BTC-31JUL26-66000-P）。通知 A 在本地无 order 时也需展示，
    /// 故随回报透传；`#[serde(default)]` 兼容旧 south 客户端。
    #[serde(default)]
    pub instrument: String,

    // —— venue 原生委托要素（仅 Deribit 订单事件播报使用；其余 venue 留默认）——
    // 全部 #[serde(default)]：旧 south 客户端缺字段也能正常反序列化。
    /// 订单原生方向（"buy"/"sell"）；reduce_only 时播报需取反得仓位方向。
    #[serde(default)]
    pub direction: Option<String>,
    /// 是否 reduce_only 平仓/减仓单。
    #[serde(default)]
    pub reduce_only: bool,
    /// 委托总量（挂单阶段数量；部分成交判定基准）。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub amount: Option<Decimal>,
    /// 委托价（挂单阶段价格；市价单缺省）。
    #[serde(default)]
    #[serde(with = "decimal_wire::opt")]
    pub limit_price: Option<Decimal>,
}

impl OrderEvent {
    /// 把交易所状态串解析为领域状态。
    pub fn resolved_status(&self) -> Option<OrderStatus> {
        parse_status(&self.status)
    }
}

/// 宽松解析交易所/内部状态串（大小写、连字符均容忍）。
/// 权威实现位于 [`OrderStatus::from_wire`]，此处保留协议层入口便于调用方引用。
pub fn parse_status(raw: &str) -> Option<OrderStatus> {
    OrderStatus::from_wire(raw)
}

// =============================================================================
// 交易所 REST 报文（trading-service <-> 交易所）
// =============================================================================

/// 下单请求体。client_order_id 由 trading-service 生成并透传。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestPlaceOrder {
    pub client_order_id: String,
    pub account: String,
    pub instrument: String,
    pub side: String,
    pub order_type: String,
    pub time_in_force: String,
    #[serde(with = "decimal_wire")]
    pub price: Decimal,
    #[serde(with = "decimal_wire")]
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub leverage: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestCancelOrder {
    pub client_order_id: String,
    pub instrument: String,
}

/// 交易所 REST 应答。HTTP 2xx 且 accepted=true 视为受理。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestAck {
    pub accepted: bool,
    pub client_order_id: String,
    #[serde(default)]
    pub exchange_order_id: Option<String>,
    pub status: String,
    #[serde(default)]
    pub message: Option<String>,
}

// =============================================================================
// trading-service -> strategy 的事件/应答
// =============================================================================

/// 推送给策略端的统一事件体（ack、订单回报、错误、持仓查询结果）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientEvent {
    /// ack / order_event / error / positions。
    #[serde(rename = "type")]
    pub kind: String,
    /// 统一信封按事件类别只填空载荷；空字段序列化时整体省略（不输出 null），
    /// 读侧仍由 `default` 兼容缺省。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    /// 来源信号 id（原样回传下单时的 signal_id），供策略侧据此识别回报归属；
    /// 规则单（无 signal_id）省略。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_type: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "decimal_wire::opt"
    )]
    pub order_price: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "decimal_wire::opt"
    )]
    pub order_quantity: Option<Decimal>,
    /// 平仓单标记（reduce_only=true）；仅 ack/order_event 随订单快照带出。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reduce_only: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "decimal_wire::opt"
    )]
    pub filled_price: Option<Decimal>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "decimal_wire::opt"
    )]
    pub filled_quantity: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positions: Option<Vec<PositionSnapshot>>,
    /// type=kline_1m 时的定稿 bar 载荷（其余事件省略）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kline: Option<KlineEvent>,
    /// type=kline_1m_batch 时的同所批量定稿 bar 载荷（一帧多标的，其余事件省略）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub klines: Option<Vec<KlineEvent>>,
    /// type=option_chain 时的标的品种（其余事件省略）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub underlying: Option<String>,
    /// type=option_chain 时的归属交易日（YYYYMMDD；其余事件省略）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trading_day: Option<String>,
    /// type=option_chain 时的期权链元素（其余事件省略）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<OptionChainEntry>>,
}

/// 期权链元素（`option_chain` 应答/推送的 `options[]` 项）。
///
/// 合约元数据来自 CTP 合约目录（缺失为 null，不解析合约名猜测）；行情字段来自
/// 期权行情表（无 tick 为 null，不编造报价）。`exchange` 为交易所规范名（ctp）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OptionChainEntry {
    /// 期权合约代码。
    pub instrument: String,
    /// 交易所规范名（ctp）。
    pub exchange: String,
    /// 标的品种代码（如 rb/cu）。
    pub underlying: String,
    /// 到期日（YYYYMMDD；目录缺失为 null）。
    #[serde(default)]
    pub expiry: Option<String>,
    /// 行权价（目录缺失为 null）。
    #[serde(default, with = "decimal_wire::opt")]
    pub strike: Option<Decimal>,
    /// 期权类型：call / put（目录缺失为 null）。
    #[serde(default)]
    pub option_type: Option<String>,
    /// 买一价（无行情为 null）。
    #[serde(default, with = "decimal_wire::opt")]
    pub bid_price: Option<Decimal>,
    /// 买一量（无行情为 null）。
    #[serde(default)]
    pub bid_volume: Option<i64>,
    /// 卖一价（无行情为 null）。
    #[serde(default, with = "decimal_wire::opt")]
    pub ask_price: Option<Decimal>,
    /// 卖一量（无行情为 null）。
    #[serde(default)]
    pub ask_volume: Option<i64>,
    /// 最新价（无行情为 null）。
    #[serde(default, with = "decimal_wire::opt")]
    pub last_price: Option<Decimal>,
    /// 持仓量（无行情为 null）。
    #[serde(default, with = "decimal_wire::opt")]
    pub open_interest: Option<Decimal>,
    /// 行情时间（交易所本地 `HH:MM:SS.mmm`；无行情为 null）。
    #[serde(default)]
    pub update_time: Option<String>,
}

/// `kline_1m` 推送载荷：一根已定稿的 1 分钟 K线（只推定稿，不补历史）。
///
/// 12 个公共强类型字段四所一致；各所差异（CTP 的 exchange_id/open_interest、
/// 币安的成交笔数/主动买入量额）经 [`Self::extras`] 以 `#[serde(flatten)]` 平铺到
/// bar JSON 根。反序列化对未知 extra 键天然宽容（收进 map），客户端勿开 deny_unknown。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct KlineEvent {
    /// 交易所标识（binance/deribit/hyperliquid/ctp）。
    pub venue: String,
    /// 标的：CTP 如实为具体合约（cu2512，不拼主力连续）。
    pub symbol: String,
    /// 周期标识（本期仅 "1m"）。
    pub interval: String,
    /// 归属交易日 YYYYMMDD（CTP 夜盘归次日）。
    pub trading_day: u32,
    /// 桶开始时间（UTC 毫秒，含）。
    pub start_time: i64,
    /// 桶结束时间（UTC 毫秒，不含）。
    pub end_time: i64,
    #[serde(with = "decimal_wire")]
    pub open: Decimal,
    #[serde(with = "decimal_wire")]
    pub high: Decimal,
    #[serde(with = "decimal_wire")]
    pub low: Decimal,
    #[serde(with = "decimal_wire")]
    pub close: Decimal,
    /// 周期内成交量（增量；WS 所按各自口径，CTP 为累计差分）。
    pub volume: i64,
    /// 周期内成交额（增量，计价货币口径；CTP=Turnover、币安=q）。
    #[serde(with = "decimal_wire")]
    pub quote_volume: Decimal,
    /// 各所扩展字段，flatten 平铺到 bar 根（CTP: exchange_id/open_interest；
    /// 币安: trade_num/active_buy_volume/active_buy_quote_volume；其余所空）。
    #[serde(flatten, default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extras: BTreeMap<String, KlineExtra>,
}

/// 持仓快照（get_position 应答元素，来自交易所实时查询）。
/// `position_id` 不是交易所字段：由服务端用内存活跃仓表按
/// 账户+所+合约形状+标的+方向 join 回填；匹配不上（如刚开仓尚未对账）为 null。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub account: String,
    pub exchange: String,
    pub instrument: String,
    pub side: String,
    #[serde(with = "decimal_wire")]
    pub quantity: Decimal,
    #[serde(with = "decimal_wire")]
    pub pos_price: Decimal,
    /// 本系统内存仓位主键，供 create_rule(risk) 绑定；交易所侧无此 id。
    #[serde(default)]
    pub position_id: Option<u64>,
}

impl ClientEvent {
    /// 依据订单当前内存快照构造事件（ack / order_event 共用）。
    pub fn order_snapshot(kind: &str, status: &str, order: &Order) -> Self {
        ClientEvent {
            kind: kind.to_string(),
            status: Some(status.to_string()),
            client_order_id: Some(order.client_order_id.clone()),
            signal_id: order.signal_id.clone(),
            exchange_order_id: order.exchange_order_id.clone(),
            exchange: Some(order.exchange.clone()),
            strategy_name: order.strategy_name.clone(),
            instrument: Some(order.instrument.clone()),
            side: Some(order.side.to_string()),
            order_type: Some(order.order_type.wire().to_string()),
            order_price: Some(order.order_price),
            order_quantity: Some(order.order_quantity),
            reduce_only: Some(order.reduce_only),
            filled_price: Some(order.filled_price),
            filled_quantity: Some(order.filled_quantity),
            message: None,
            positions: None,
            kline: None,
            klines: None,
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    pub fn error(message: impl Into<String>, strategy_name: Option<String>) -> Self {
        ClientEvent {
            kind: "error".to_string(),
            status: Some("REJECTED".to_string()),
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: None,
            strategy_name,
            instrument: None,
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: Some(message.into()),
            positions: None,
            kline: None,
            klines: None,
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    /// 无订单/无 id 的纯文本成功应答（如 create_rule 创建成功；本期不回 rule_id/position_id）。
    pub fn ack(message: impl Into<String>, strategy_name: Option<String>) -> Self {
        ClientEvent {
            kind: "ack".to_string(),
            status: Some("OK".to_string()),
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: None,
            strategy_name,
            instrument: None,
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: Some(message.into()),
            positions: None,
            kline: None,
            klines: None,
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    pub fn positions(strategy_name: Option<String>, positions: Vec<PositionSnapshot>) -> Self {
        ClientEvent {
            kind: "positions".to_string(),
            status: Some("OK".to_string()),
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: None,
            strategy_name,
            instrument: None,
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: Some(
                "持仓来自交易所实时查询，position_id 由服务端按内存活跃仓 join 回填".to_string(),
            ),
            positions: Some(positions),
            kline: None,
            klines: None,
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    /// 定稿 1 分钟 K线推送（type=kline_1m）；广播给订阅者，不带订单身份。
    pub fn kline_1m(k: KlineEvent) -> Self {
        ClientEvent {
            kind: "kline_1m".to_string(),
            status: None,
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: Some(k.venue.clone()),
            strategy_name: None,
            instrument: Some(k.symbol.clone()),
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: None,
            positions: None,
            kline: Some(k),
            klines: None,
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    /// 同一交易所同一时刻定稿的多标的 1 分钟 K线**批量**推送
    /// （type=kline_1m_batch）：一帧携带数组，南向客户端按 venue 一次收齐。
    ///
    /// 组内按 `(symbol, start_time)` 升序排序，保证帧内容确定（不依赖入序）；
    /// 不带任何订单身份，`kline`(单数) 恒为 None。
    pub fn kline_1m_batch(venue: String, mut klines: Vec<KlineEvent>) -> Self {
        klines.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.start_time.cmp(&b.start_time))
        });
        ClientEvent {
            kind: "kline_1m_batch".to_string(),
            status: None,
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: Some(venue),
            strategy_name: None,
            instrument: None,
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: None,
            positions: None,
            kline: None,
            klines: Some(klines),
            underlying: None,
            trading_day: None,
            options: None,
        }
    }

    /// 期权链应答/推送（type=option_chain）：按标的返回合约元数据与最新行情。
    pub fn option_chain(
        exchange: String,
        underlying: String,
        trading_day: String,
        options: Vec<OptionChainEntry>,
    ) -> Self {
        ClientEvent {
            kind: "option_chain".to_string(),
            status: None,
            client_order_id: None,
            signal_id: None,
            exchange_order_id: None,
            exchange: Some(exchange),
            strategy_name: None,
            instrument: None,
            side: None,
            order_type: None,
            order_price: None,
            order_quantity: None,
            reduce_only: None,
            filled_price: None,
            filled_quantity: None,
            message: None,
            positions: None,
            kline: None,
            klines: None,
            underlying: Some(underlying),
            trading_day: Some(trading_day),
            options: Some(options),
        }
    }
}

#[cfg(test)]
#[cfg(test)]
mod tests {
    use super::normalize_instrument_type;

    #[test]
    fn instrument_type_normalizes() {
        assert_eq!(normalize_instrument_type(Some("futures")), "futures");
        assert_eq!(normalize_instrument_type(Some("PERPETUAL")), "futures");
        assert_eq!(normalize_instrument_type(Some("swap")), "futures");
        assert_eq!(normalize_instrument_type(Some("FUTURES")), "futures");
        assert_eq!(normalize_instrument_type(Some("spot")), "spot");
        assert_eq!(normalize_instrument_type(None), "spot");
        assert_eq!(normalize_instrument_type(Some("weird")), "spot");
        // 期权（Deribit）独立归一为 option，大小写不敏感。
        assert_eq!(normalize_instrument_type(Some("option")), "option");
        assert_eq!(normalize_instrument_type(Some("OPTION")), "option");
    }
    use super::*;
    use std::str::FromStr;

    #[test]
    fn parses_v1plan_place_command() {
        let raw = r#"{"option":"place_order","strategy_name":"test_binance","instrument":"btcusdt","side":"long","price":80000,"quantity":20,"order_type":"market"}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.option_kind(), "place_order");
        assert_eq!(cmd.strategy(), Some("test_binance"));
        assert_eq!(cmd.instrument(), Some("btcusdt"));
        assert_eq!(cmd.side(), Some(Side::Buy));
        assert!(matches!(cmd.order_type(), OrderType::Market));
        assert_eq!(cmd.quantity, Some(Decimal::from(20)));
    }

    #[test]
    fn place_command_parses_signal_id_and_order_cash() {
        // 现金口径下单：带 signal_id 与 order_cash、不带 quantity。
        let raw = r#"{"option":"place_order","exchange":"binance","instrument":"btcusdt","side":"long","order_type":"market","signal_id":"sig-001","order_cash":100}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.signal_id.as_deref(), Some("sig-001"));
        assert_eq!(cmd.order_cash, Some(Decimal::from(100)));
        assert_eq!(cmd.quantity, None);
    }

    #[test]
    fn place_command_defaults_signal_id_and_cash_absent() {
        let raw = r#"{"option":"place_order","exchange":"binance","instrument":"btcusdt","side":"long","quantity":1}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.signal_id, None);
        assert_eq!(cmd.order_cash, None);
    }

    #[test]
    fn status_parsing_is_lenient() {
        assert_eq!(parse_status("new"), Some(OrderStatus::New));
        assert_eq!(parse_status("PARTIAL"), Some(OrderStatus::Partial));
        assert_eq!(parse_status("filled"), Some(OrderStatus::Filled));
        assert_eq!(parse_status("rejected"), Some(OrderStatus::Rejected));
        assert_eq!(parse_status("nope"), None);
    }

    #[test]
    fn south_command_defaults_reduce_only_and_position_id() {
        // 缺省：reduce_only=false、position_id=None（旧客户端报文向后兼容）。
        let raw = r#"{"option":"place_order","exchange":"binance","instrument":"btcusdt","side":"long","quantity":1}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert!(!cmd.reduce_only);
        assert_eq!(cmd.position_id, None);
    }

    #[test]
    fn get_orders_page_params_are_optional_and_backward_compatible() {
        // 旧报文（无 page/page_size）照常解析，两字段缺省 None（向后兼容）。
        let old: SouthCommand = serde_json::from_str(
            r#"{"option":"get_order","exchange":"binance","account":"alice","client_order_id":"0xabc"}"#,
        )
        .unwrap();
        assert_eq!(old.page, None);
        assert_eq!(old.page_size, None);
        // get_orders 新字段可解析。
        let new: SouthCommand = serde_json::from_str(
            r#"{"option":"get_orders","exchange":"binance","account":"alice","page":2,"page_size":100}"#,
        )
        .unwrap();
        assert_eq!(new.page, Some(2));
        assert_eq!(new.page_size, Some(100));
    }

    #[test]
    fn south_command_parses_reduce_only_and_position_id() {
        // 立即平仓信号：reduce_only=true + 本地仓位 id。
        let raw = r#"{"option":"place_order","exchange":"binance","instrument":"btcusdt","side":"short","quantity":1,"reduce_only":true,"position_id":42}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert!(cmd.reduce_only);
        assert_eq!(cmd.position_id, Some(42));
    }

    #[test]
    fn order_snapshot_carries_reduce_only_flag() {
        use trading_models::Side;
        let mut order = Order::new(
            1,
            "0x0123456789abcdef0123456789abcdef",
            "binance",
            "BTCUSDT",
            Side::Sell,
        );
        order.reduce_only = true;
        let ev = ClientEvent::order_snapshot("ack", "NEW", &order);
        assert_eq!(
            ev.reduce_only,
            Some(true),
            "平仓单快照必须带出 reduce_only=true"
        );
    }

    #[test]
    fn order_snapshot_echoes_signal_id() {
        use trading_models::Side;
        let mut order = Order::new(
            1,
            "0x0123456789abcdef0123456789abcdef",
            "binance",
            "BTCUSDT",
            Side::Buy,
        );
        order.signal_id = Some("sig-0001".to_string());
        // ack 与 order_event 复用同一构造，都必须原样回传 signal_id。
        let ack = ClientEvent::order_snapshot("ack", "NEW", &order);
        let ev = ClientEvent::order_snapshot("order_event", "FILLED", &order);
        assert_eq!(ack.signal_id.as_deref(), Some("sig-0001"));
        assert_eq!(ev.signal_id.as_deref(), Some("sig-0001"));
    }

    #[test]
    fn position_snapshot_carries_optional_local_id() {
        // 构造层缺省 position_id=None；get_position 回填后给 Some。
        let snap = PositionSnapshot {
            account: "a".into(),
            exchange: "binance".into(),
            instrument: "BTCUSDT".into(),
            side: "long".into(),
            quantity: Decimal::ONE,
            pos_price: Decimal::ZERO,
            position_id: Some(7),
        };
        let json = serde_json::to_string(&snap).unwrap();
        let back: PositionSnapshot = serde_json::from_str(&json).unwrap();
        assert_eq!(back.position_id, Some(7));
    }

    #[test]
    fn subscribe_kline_command_parses_symbols_and_interval() {
        let raw = r#"{"option":"subscribe_kline","exchange":"ctp","instrument_type":"futures","symbols":["cu","cu2512"],"interval":"1m"}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.option_kind(), "subscribe_kline");
        assert_eq!(cmd.symbols, vec!["cu", "cu2512"]);
        assert_eq!(cmd.interval.as_deref(), Some("1m"));
        // 旧报文（无 symbols/interval）默认空列表/缺省，向后兼容。
        let old: SouthCommand = serde_json::from_str(r#"{"option":"place_order"}"#).unwrap();
        assert!(old.symbols.is_empty());
        assert_eq!(old.interval, None);
    }

    #[test]
    fn subscribe_kline_all_contracts_defaults_none_and_parses_alias() {
        // 缺省＝只推主力（None）；显式 true/false 与驼峰别名都要能解析。
        let raw = r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu"]}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.all_contracts, None);

        let raw = r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu"],"all_contracts":true}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.all_contracts, Some(true));

        let raw =
            r#"{"option":"subscribe_kline","exchange":"ctp","symbols":["cu"],"allContracts":true}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.all_contracts, Some(true));
    }

    #[test]
    fn kline_interval_normalizes_leniently_or_rejects() {
        assert_eq!(normalize_kline_interval(None), Some("1m"));
        assert_eq!(normalize_kline_interval(Some("")), Some("1m"));
        assert_eq!(normalize_kline_interval(Some("1M")), Some("1m"));
        assert_eq!(normalize_kline_interval(Some("5m")), None);
    }

    #[test]
    fn get_klines_command_parses_optional_window_and_limit() {
        // 显式带区间与 limit：三字段原样解析（校验/归一在服务层）。
        let raw = r#"{"option":"get_klines","exchange":"binance","symbol":"BTCUSDT",
                       "interval":"1m","start_time":1729000000000,
                       "end_time":1729003600000,"limit":500}"#;
        let cmd: SouthCommand = serde_json::from_str(raw).unwrap();
        assert_eq!(cmd.option_kind(), "get_klines");
        assert_eq!(cmd.exchange.as_deref(), Some("binance"));
        assert_eq!(cmd.symbol.as_deref(), Some("BTCUSDT"));
        assert_eq!(cmd.start_time, Some(1_729_000_000_000));
        assert_eq!(cmd.end_time, Some(1_729_003_600_000));
        assert_eq!(cmd.limit, Some(500));
    }

    #[test]
    fn get_klines_command_defaults_window_and_limit_absent() {
        // 旧报文/不带窗口：三字段缺省 None，向后兼容（取最近 N 由服务层补默认）。
        let cmd: SouthCommand =
            serde_json::from_str(r#"{"option":"get_klines","exchange":"ctp","symbol":"cu2512"}"#)
                .unwrap();
        assert_eq!(cmd.start_time, None);
        assert_eq!(cmd.end_time, None);
        assert_eq!(cmd.limit, None);
    }

    #[test]
    fn kline_1m_event_round_trips_with_bar_payload() {
        let ev = ClientEvent::kline_1m(KlineEvent {
            venue: "ctp".into(),
            symbol: "cu2512".into(),
            interval: "1m".into(),
            trading_day: 20261024,
            start_time: 60_000,
            end_time: 120_000,
            open: rust_decimal::Decimal::from(75000),
            high: rust_decimal::Decimal::from(75200),
            low: rust_decimal::Decimal::from(74950),
            close: rust_decimal::Decimal::from(75100),
            volume: 12,
            quote_volume: rust_decimal::Decimal::from(900000),
            extras: BTreeMap::new(),
        });
        assert_eq!(ev.kind, "kline_1m");
        let json = serde_json::to_string(&ev).unwrap();
        let back: ClientEvent = serde_json::from_str(&json).unwrap();
        let k = back.kline.unwrap();
        assert_eq!(k.symbol, "cu2512");
        assert_eq!(k.trading_day, 20261024);
        assert_eq!(k.volume, 12);
        assert_eq!(k.quote_volume, rust_decimal::Decimal::from(900000));
        assert!(json.contains("\"type\":\"kline_1m\""));
        // 成交额键已更名 quote_volume；旧键 turnover/open_interest 不再出现在公共字段。
        assert!(json.contains("\"quote_volume\":900000"));
        assert!(!json.contains("turnover"));
        assert!(!json.contains("open_interest"));
        // 避免未用告警：占位引用宏路径（实际用全路径）。
        let _ = std::any::type_name::<Decimal>();
    }

    /// 构造一根最小可辨 K线（仅关键字段，便于断言排序/透传）。
    fn batch_kline(venue: &str, symbol: &str, start: i64, close: i64) -> KlineEvent {
        KlineEvent {
            venue: venue.into(),
            symbol: symbol.into(),
            interval: "1m".into(),
            trading_day: 20261027,
            start_time: start,
            end_time: start + 60_000,
            open: Decimal::from(close),
            high: Decimal::from(close),
            low: Decimal::from(close),
            close: Decimal::from(close),
            volume: 1,
            quote_volume: Decimal::ZERO,
            extras: BTreeMap::new(),
        }
    }

    #[test]
    fn binance_bar_flattens_three_extras_and_omits_open_interest() {
        use trading_models::KlineExtra;
        let mut extras = BTreeMap::new();
        extras.insert("trade_num".into(), KlineExtra::Int(1280));
        // 小数取值证明 Num 走精确 JSON 数字（不经 f64、不带引号）。
        let frac: Decimal = "55.5".parse().unwrap();
        extras.insert("active_buy_volume".into(), KlineExtra::Num(frac));
        extras.insert(
            "active_buy_quote_volume".into(),
            KlineExtra::Num(Decimal::from(5500)),
        );
        let k = KlineEvent {
            venue: "binance".into(),
            symbol: "BTCUSDT".into(),
            interval: "1m".into(),
            trading_day: 20261028,
            start_time: 0,
            end_time: 60_000,
            open: Decimal::from(1),
            high: Decimal::from(1),
            low: Decimal::from(1),
            close: Decimal::from(1),
            volume: 100,
            quote_volume: Decimal::from(9000),
            extras,
        };
        let json = serde_json::to_string(&k).unwrap();
        // 12 个公共字段中的 quote_volume；3 个币安 extra 平铺到根；无 open_interest/exchange_id。
        assert!(json.contains("\"quote_volume\":9000"));
        assert!(json.contains("\"trade_num\":1280"));
        assert!(json.contains("\"active_buy_volume\":55.5"));
        assert!(json.contains("\"active_buy_quote_volume\":5500"));
        assert!(!json.contains("open_interest"));
        assert!(!json.contains("exchange_id"));
        // 往返：Int 严格回整数；小数 Num 必须保持 Num（Int 装不下分数，as_decimal 相等即无损）。
        let back: KlineEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(back.extras.get("trade_num"), Some(&KlineExtra::Int(1280)));
        assert_eq!(
            back.extras
                .get("active_buy_volume")
                .and_then(|v| v.as_decimal()),
            Some(frac)
        );
        assert_eq!(
            back.extras
                .get("active_buy_quote_volume")
                .and_then(|v| v.as_decimal()),
            Some(Decimal::from(5500))
        );
    }

    #[test]
    fn ctp_bar_flattens_exchange_id_and_open_interest_extras() {
        use trading_models::KlineExtra;
        let mut extras = BTreeMap::new();
        extras.insert("exchange_id".into(), KlineExtra::Str("SHFE".into()));
        extras.insert(
            "open_interest".into(),
            KlineExtra::Num(Decimal::from(120000)),
        );
        let k = KlineEvent {
            venue: "ctp".into(),
            symbol: "cu2512".into(),
            interval: "1m".into(),
            trading_day: 20261028,
            start_time: 60_000,
            end_time: 120_000,
            open: Decimal::from(75200),
            high: Decimal::from(75350),
            low: Decimal::from(75180),
            close: Decimal::from(75300),
            volume: 128,
            quote_volume: Decimal::from(9650000),
            extras,
        };
        let json = serde_json::to_string(&k).unwrap();
        assert!(json.contains("\"exchange_id\":\"SHFE\""));
        assert!(json.contains("\"open_interest\":120000"));
        // open_interest 来自 extras 平铺，KlineEvent 上不再有该具名字段。
        let back: KlineEvent = serde_json::from_str(&json).unwrap();
        // Str 严格回字符串；数值型 open_interest 整数取值可能回为 Int，按数值口径比较。
        assert_eq!(
            back.extras.get("exchange_id"),
            Some(&KlineExtra::Str("SHFE".into()))
        );
        assert_eq!(
            back.extras
                .get("open_interest")
                .and_then(KlineExtra::as_decimal),
            Some(Decimal::from(120000))
        );
    }

    #[test]
    fn unknown_extra_keys_are_tolerated_on_deserialize() {
        // 未来新所/新键：未知的标量 extra（字符串/数字）收进 flatten map，不致反序列化失败，
        // 公共协议零改动即可透传。extras 约定为 str/int/num 三种标量。
        let raw = r#"{"venue":"binance","symbol":"X","interval":"1m","trading_day":20261028,
            "start_time":0,"end_time":60000,"open":1,"high":1,"low":1,"close":1,
            "volume":1,"quote_volume":2,"future_metric":"abc","trade_num":7,"future_amt":1.25}"#;
        let k: KlineEvent = serde_json::from_str(raw).unwrap();
        assert_eq!(k.extras.get("trade_num"), Some(&KlineExtra::Int(7)));
        assert_eq!(
            k.extras.get("future_metric"),
            Some(&KlineExtra::Str("abc".into()))
        );
        assert_eq!(
            k.extras.get("future_amt").and_then(KlineExtra::as_decimal),
            Some("1.25".parse::<Decimal>().unwrap())
        );
    }

    #[test]
    fn kline_1m_batch_carries_sorted_array_and_round_trips() {
        // 故意乱序传入：构造器须按 (symbol, start_time) 排序，帧内容确定。
        let ev = ClientEvent::kline_1m_batch(
            "binance".to_string(),
            vec![
                batch_kline("binance", "ETHUSDT", 120_000, 2),
                batch_kline("binance", "BTCUSDT", 60_000, 1),
                batch_kline("binance", "BTCUSDT", 0, 9),
            ],
        );

        // 帧头：新 type 名、exchange=venue；单帧 kline(单数) 必为 None。
        assert_eq!(ev.kind, "kline_1m_batch");
        assert_eq!(ev.exchange.as_deref(), Some("binance"));
        assert!(ev.kline.is_none());
        assert!(ev.instrument.is_none());

        let klines = ev.klines.clone().expect("批量载荷存在");
        assert_eq!(klines.len(), 3);
        // 组内按 (symbol, start_time) 升序：BTCUSDT(0) < BTCUSDT(60000) < ETHUSDT(120000)。
        assert_eq!(
            klines
                .iter()
                .map(|k| (k.symbol.as_str(), k.start_time))
                .collect::<Vec<_>>(),
            vec![("BTCUSDT", 0), ("BTCUSDT", 60_000), ("ETHUSDT", 120_000)]
        );

        // serde 往返：JSON 含批量 type；单数 kline 为 None 时整个键省略（不再输出 null），
        // klines 三元素回读齐全。
        let json = serde_json::to_string(&ev).unwrap();
        assert!(json.contains("\"type\":\"kline_1m_batch\""));
        assert!(!json.contains("\"kline\""));
        assert!(json.contains("\"exchange\":\"binance\""));
        let back: ClientEvent = serde_json::from_str(&json).unwrap();
        let back_klines = back.klines.expect("回读批量载荷存在");
        assert_eq!(back_klines, klines);
        assert!(back.kline.is_none());
    }

    #[test]
    fn kline_1m_batch_empty_is_still_distinct_frame() {
        // 空数组也是合法批量帧（生产不会主动发空帧，但协议层不禁止、可往返）。
        let ev = ClientEvent::kline_1m_batch("ctp".to_string(), Vec::new());
        assert_eq!(ev.kind, "kline_1m_batch");
        assert_eq!(ev.exchange.as_deref(), Some("ctp"));
        let json = serde_json::to_string(&ev).unwrap();
        let back: ClientEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(back.klines.as_ref().map(Vec::len), Some(0));
    }

    #[test]
    fn kline_batch_frame_omits_all_unrelated_null_fields() {
        // 信封只保留有值的键：批量 K线帧恰为 type/exchange/klines，
        // 不再附带订单/成交/持仓/ack 等十几个无关 null 字段。
        let ev = ClientEvent::kline_1m_batch(
            "ctp".to_string(),
            vec![batch_kline("ctp", "rb2612", 0, 1)],
        );
        let v = serde_json::to_value(&ev).unwrap();
        let keys: std::collections::BTreeSet<String> =
            v.as_object().unwrap().keys().cloned().collect();
        let expected: std::collections::BTreeSet<String> = ["type", "exchange", "klines"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(keys, expected);
        // 省略空字段后仍能靠 #[serde(default)] 完整回读。
        let back: ClientEvent = serde_json::from_value(v).unwrap();
        assert_eq!(back.kind, "kline_1m_batch");
        assert_eq!(back.klines.unwrap().len(), 1);
        assert!(back.client_order_id.is_none() && back.positions.is_none() && back.kline.is_none());
    }

    #[test]
    fn non_kline_frames_omit_kline_and_other_null_fields() {
        // 对称性：订单/ack/持仓类帧同样不出现与本事件无关的 null 键（含 kline/klines）。
        let ack = serde_json::to_string(&ClientEvent::ack("OK", None)).unwrap();
        assert!(ack.contains("\"type\":\"ack\""));
        for absent in [
            "\"kline\"",
            "\"klines\"",
            "\"positions\"",
            "\"client_order_id\"",
            "\"filled_price\"",
            "\"side\"",
        ] {
            assert!(!ack.contains(absent), "ack 不应出现空字段 {absent}: {ack}");
        }
    }

    #[test]
    fn order_event_accepts_legacy_field_names() {
        let ev: OrderEvent = serde_json::from_str(
            r#"{"client_order_id":"0xabc","status":"partial","avg_price":"100.5","cum_qty":2}"#,
        )
        .unwrap();
        assert_eq!(ev.filled_price, Some(Decimal::from_str("100.5").unwrap()));
        assert_eq!(ev.filled_quantity, Some(Decimal::from(2)));
        assert_eq!(ev.resolved_status(), Some(OrderStatus::Partial));
    }

    #[test]
    fn south_command_parses_underlying_for_option_chain() {
        let cmd: SouthCommand = serde_json::from_str(
            r#"{"option":"get_option_chain","exchange":"ctp","underlying":"rb"}"#,
        )
        .unwrap();
        assert_eq!(cmd.option_kind(), "get_option_chain");
        assert_eq!(cmd.exchange(), Some("ctp"));
        assert_eq!(cmd.underlying.as_deref(), Some("rb"));
    }

    #[test]
    fn option_chain_frame_has_expected_keys_and_null_fields() {
        let entry = OptionChainEntry {
            instrument: "rb2705C3600".into(),
            exchange: "ctp".into(),
            underlying: "rb".into(),
            expiry: Some("20261116".into()),
            strike: Some(Decimal::from(3600)),
            option_type: Some("call".into()),
            bid_price: None,
            bid_volume: None,
            ask_price: None,
            ask_volume: None,
            last_price: None,
            open_interest: None,
            update_time: None,
        };
        let ev =
            ClientEvent::option_chain("ctp".into(), "rb".into(), "20261229".into(), vec![entry]);
        let v = serde_json::to_value(&ev).unwrap();
        let keys: std::collections::BTreeSet<String> =
            v.as_object().unwrap().keys().cloned().collect();
        let expected: std::collections::BTreeSet<String> =
            ["type", "exchange", "underlying", "trading_day", "options"]
                .into_iter()
                .map(String::from)
                .collect();
        assert_eq!(keys, expected);
        assert_eq!(v["type"], "option_chain");
        assert_eq!(v["exchange"], "ctp");
        assert_eq!(v["underlying"], "rb");
        assert_eq!(v["trading_day"], "20261229");
        let opt = &v["options"][0];
        assert_eq!(opt["instrument"], "rb2705C3600");
        assert_eq!(opt["strike"], 3600);
        assert!(opt["bid_price"].is_null(), "无行情字段必须为 null");
        assert!(opt["update_time"].is_null());
        let back: ClientEvent = serde_json::from_value(v).unwrap();
        assert_eq!(back.kind, "option_chain");
        assert_eq!(back.options.unwrap().len(), 1);
    }
}
