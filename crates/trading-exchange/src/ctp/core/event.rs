//! 网关对上层产出的事件，以及委托/成交的 owned 快照。
//!
//! 这些类型在 SPI 回调内即时拷贝生成，不含任何指向 C++ 内存的指针，
//! 可安全地跨线程/在回调返回后使用。

use crate::ctp::core::types::{Direction, Offset, OrderStatus};

/// 委托快照（柜台 `CThostFtdcOrderField` 的安全副本）。
#[derive(Debug, Clone)]
pub struct OrderSnapshot {
    /// 报单引用（本会话内唯一）。
    pub order_ref: String,
    /// 合约代码。
    pub instrument: String,
    /// 交易所代码。
    pub exchange_id: String,
    /// 报单编号（交易所系统号）。
    pub order_sys_id: String,
    /// 委托时间（`HH:MM:SS`）。
    pub insert_time: String,
    /// 买卖方向。
    pub direction: Direction,
    /// 开平标志（开仓/平仓/平今/平昨）；未知字符为 None。
    ///
    /// 只读透传给通知层（`VenueOrderExtra.reduce_only`）；缺失时不播订单事件，
    /// 不把平仓误标成开仓。业务状态机不读取本字段。
    pub offset: Option<Offset>,
    /// 委托状态。
    pub status: OrderStatus,
    /// 委托价。
    pub limit_price: f64,
    /// 委托总量。
    pub volume_total: i32,
    /// 已成交数量。
    pub volume_traded: i32,
    /// 状态信息（GB18030 解码后的中文文本）。
    pub status_msg: String,
    /// 前置编号。
    pub front_id: i32,
    /// 会话编号。
    pub session_id: i32,
}

impl OrderSnapshot {
    /// 剩余未成交手数。
    pub fn remaining(&self) -> i32 {
        (self.volume_total - self.volume_traded).max(0)
    }

    /// 委托是否已进入终态。
    pub fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }
}

/// 成交快照（柜台 `CThostFtdcTradeField` 的安全副本）。
#[derive(Debug, Clone)]
pub struct TradeSnapshot {
    /// 报单引用（客户端自填，柜台原样回传；cid 关联键）。
    pub order_ref: String,
    /// 成交编号。
    pub trade_id: String,
    /// 合约代码。
    pub instrument: String,
    /// 交易所代码。
    pub exchange_id: String,
    /// 报单系统号。
    pub order_sys_id: String,
    /// 买卖方向。
    pub direction: Direction,
    /// 开平标志（开仓/平仓/平今/平昨）；未知字符为 None。
    ///
    /// 供会话内存 PositionDir 做今/昨仓增量：开仓→今仓+、平今→今仓−、
    /// 平昨→昨仓−；笼统 Close 不可分今昨，不更新（等持仓快照收敛）。
    pub offset: Option<Offset>,
    /// 成交价。
    pub price: f64,
    /// 成交手数。
    pub volume: i32,
    /// 成交日期（`YYYYMMDD`）。
    pub trade_date: String,
    /// 成交时间（`HH:MM:SS`）。
    pub trade_time: String,
}

/// 网关向上层推送的事件。
#[derive(Debug, Clone)]
pub enum CtpEvent {
    /// 前置连接建立（未登录）。
    FrontConnected,
    /// 前置连接断开，附带原因码。
    FrontDisconnected(i32),
    /// 客户端认证应答；错误码为 0 表示通过。
    Authenticated { code: i32, msg: String },
    /// 登录应答成功，附带交易日与系统会话信息。
    Login(LoginInfo),
    /// 结算单确认完成。
    SettlementConfirmed,
    /// 报单回报（委托状态变化）。
    Order(OrderSnapshot),
    /// 当日报单**查询应答行**（`on_rsp_qry_order`），区别于实时回报 [`CtpEvent::Order`]：
    /// 查询行进前台 oneshot 缓冲或后台重放桥，实时回报始终透传订单端口，二者
    /// 不可混用——否则按需查单的行污染状态机，或实时回报被查询缓冲吞掉。
    OrderQuery(OrderSnapshot),
    /// 成交回报。
    Trade(TradeSnapshot),
    /// 报单录入被柜台拒绝（`on_rsp_order_insert` / `on_err_rtn_order_insert`）。
    ///
    /// 此类拒单柜台**不会再推 `OnRtnOrder`**，若不据此收敛，订单会卡在 `NEW`。
    /// 事件携带原始输入字段要素，供上层按 `order_ref` 反查 cid 并收敛终态。
    /// 撤单错误帧（24/25/26）没有此语义，仍走 [`Error`](Self::Error)。
    OrderRejected {
        /// 报单引用（客户端自填，cid 关联键）。
        order_ref: String,
        /// 合约代码。
        instrument: String,
        /// 买卖方向。
        direction: Direction,
        /// 开平标志（开仓/平仓/平今/平昨）；未知字符为 None。
        offset: Option<Offset>,
        /// 委托总量（手）。
        volume: i32,
        /// 柜台错误码。
        code: i32,
        /// 错误信息（GB18030 解码后的中文文本）。
        msg: String,
    },
    /// 报单被拒/错误回报。
    Error {
        code: i32,
        msg: String,
        /// 柜台请求编号（查询请求按此匹配在途闸门；非查询错误为 0）。
        request_id: i32,
    },
    /// 合约信息（查询应答逐条返回）。
    Instrument(InstrumentInfo),
    /// 持仓信息（查询应答逐条返回；数量为 0 的行柜台也会推送，由上层过滤）。
    Position(PositionSnapshot),
    /// 资金账户信息（`on_rsp_qry_trading_account` 应答，通常一行）。
    TradingAccount(TradingAccountSnapshot),
    /// 查询应答结束（`is_last=true` 或错误帧），携带请求编号供在途闸门匹配。
    QueryEnd { request_id: i32 },
}

/// 资金账户快照（柜台 `CThostFtdcTradingAccountField` 的安全副本）。
///
/// 仅拷贝余额查询消费的字段：权益（Balance）、可用（Available）、
/// 占用保证金（CurrMargin）、持仓盈亏（PositionProfit）与币种。
#[derive(Debug, Clone)]
pub struct TradingAccountSnapshot {
    /// 结算准备金/账户权益（含持仓盈亏）。
    pub balance: f64,
    /// 可用资金。
    pub available: f64,
    /// 当前占用保证金。
    pub curr_margin: f64,
    /// 持仓盈亏（未实现）。
    pub position_profit: f64,
    /// 币种代码（如 CNY）。
    pub currency_id: String,
}

/// 持仓快照（柜台 `CThostFtdcInvestorPositionField` 的安全副本）。
#[derive(Debug, Clone)]
pub struct PositionSnapshot {
    /// 合约代码。
    pub instrument: String,
    /// 持仓方向（柜台字符：'2'=买/多头，'3'=卖/空头）。
    pub direction: char,
    /// 总持仓（手）。
    pub position: i32,
    /// 昨仓（手）。
    pub yd_position: i32,
    /// 今仓（手）。
    pub today_position: i32,
    /// 持仓成本（CTP `PositionCost`，逐日盯市口径：昨仓按昨结算价重算）。
    pub position_cost: f64,
    /// 当前持仓的最初开仓成本（CTP `OpenCost`：Σ 最初开仓价 × 乘数 × 手数）。
    ///
    /// **期货与期权的成本价（entry_price）基准均用本字段**：它不随结算重算，
    /// 跨日/跨结算后成本价保持稳定。`position_cost` 仅用于保证金兜底估算
    /// （交易所保证金基数=今仓成交价 / 历史仓昨结算价，恰为其口径）。
    /// 0/负/NaN 视为缺失，映射层按行回退 `position_cost`。
    pub open_cost: f64,
    /// 占用保证金。
    pub use_margin: f64,
    /// 持仓盈亏。
    pub position_profit: f64,
}

/// 合约基础信息（查询应答快照）。
#[derive(Debug, Clone, Default)]
pub struct InstrumentInfo {
    /// 合约代码。
    pub instrument: String,
    /// 交易所代码。
    pub exchange_id: String,
    /// 产品代码。
    pub product_id: String,
    /// 产品类型（CTP `ProductClass`：'1'=期货、'2'=期权）。
    ///
    /// 依旧归属 `exchange="ctp"`、`instrument_type=futures` 的“场内合约”类别；
    /// 期权与期货的成本/保证金/市价单差异只在本字段上做内部语义分支，不新开类型。
    pub product_class: u8,
    /// 是否交易中。
    pub is_trading: bool,
    /// 合约乘数（每手对应的标的数量；持仓成本折算单价必需）。
    pub volume_multiple: i32,
    /// 最小变动价位（SHFE 市价单转穿价限价时按其取整；缺失/非正为 0.0）。
    pub price_tick: f64,
    /// 单笔限价报单上限（CTP `MaxLimitOrderVolume`；0/缺失 = 未知，不拆单）。
    pub max_limit_volume: i32,
    /// 单笔市价报单上限（CTP `MaxMarketOrderVolume`；0/缺失 = 未知/不支持市价）。
    pub max_market_volume: i32,
    /// 多头保证金率（占用保证金/成交额；柜台持仓回报 UseMargin=0 时按
    /// 持仓成本×该比率估算多头占用保证金）。合约级静态属性，缺失/非正为 0.0。
    pub long_margin_ratio: f64,
    /// 空头保证金率（口径同 [`Self::long_margin_ratio`]，用于空头持仓兜底估算）。
    pub short_margin_ratio: f64,
    /// 行权价（期权；缺失/非正为 0.0）。
    pub strike_price: f64,
    /// 期权类型（CTP `OptionsType`：'1'=call、'2'=put；非期权/缺失为 0）。
    pub options_type: u8,
    /// 到期日（`YYYYMMDD`；缺失为空串）。
    pub expire_date: String,
    /// 标的合约代码（CTP `UnderlyingInstrID`；缺失为空串）。
    pub underlying_instr_id: String,
}

/// 登录成功后从柜台取得的会话信息。
#[derive(Debug, Clone)]
pub struct LoginInfo {
    /// 交易日（`YYYYMMDD`）。
    pub trading_day: String,
    /// 前置编号。
    pub front_id: i32,
    /// 会话编号。
    pub session_id: i32,
    /// 当前最大报单引用（后续 OrderRef 从其递增）。
    pub max_order_ref: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ctp::core::types::*;

    fn order(status: OrderStatus, total: i32, traded: i32) -> OrderSnapshot {
        OrderSnapshot {
            order_ref: "1".into(),
            instrument: "rb2510".into(),
            exchange_id: "SHFE".into(),
            order_sys_id: "    1".into(),
            insert_time: "13:30:00".into(),
            direction: Direction::Buy,
            offset: Some(Offset::Open),
            status,
            limit_price: 3205.0,
            volume_total: total,
            volume_traded: traded,
            status_msg: String::new(),
            front_id: 1,
            session_id: 9001,
        }
    }

    #[test]
    fn remaining_volume_is_total_minus_traded() {
        let s = order(OrderStatus::PartTradedQueueing, 3, 1);
        assert_eq!(s.remaining(), 2);
    }

    #[test]
    fn fully_traded_order_has_zero_remaining() {
        let s = order(OrderStatus::AllTraded, 2, 2);
        assert_eq!(s.remaining(), 0);
    }

    #[test]
    fn snapshot_is_terminal_only_when_order_status_is_terminal() {
        assert!(order(OrderStatus::AllTraded, 1, 1).is_terminal());
        assert!(order(OrderStatus::Cancelled, 1, 0).is_terminal());
        assert!(!order(OrderStatus::NoTradeQueueing, 1, 0).is_terminal());
    }

    #[test]
    fn trade_snapshot_carries_fill_fields() {
        let t = TradeSnapshot {
            order_ref: "1".into(),
            trade_id: "42".into(),
            instrument: "rb2510".into(),
            exchange_id: "SHFE".into(),
            order_sys_id: "1".into(),
            direction: Direction::Buy,
            offset: Some(Offset::Open),
            price: 3205.0,
            volume: 1,
            trade_date: "20261009".into(),
            trade_time: "10:30:00".into(),
        };
        assert_eq!(t.trade_id, "42");
        assert_eq!(t.price, 3205.0);
    }
}
