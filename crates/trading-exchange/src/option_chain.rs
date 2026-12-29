//! 期权链查询能力端口：由支持期权行情的交易所 provider 提供，服务层只读消费。
//!
//! 只读零下单：本 trait 仅暴露「按标的列出期权合约 + 当前行情快照」，不提供任何
//! 下单/撤单/改单能力。

use trading_core::protocol::OptionChainEntry;

/// 期权链查询错误（服务层据此回 error 帧）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OptionChainError {
    /// 合约目录尚未预热（冷启动在线查询未完成且无种子文件）。
    DirectoryNotReady,
}

impl std::fmt::Display for OptionChainError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OptionChainError::DirectoryNotReady => write!(f, "合约目录未就绪"),
        }
    }
}

impl std::error::Error for OptionChainError {}

/// 期权链数据源：按标的返回期权合约元数据与最新行情。
pub trait OptionChainSource: Send + Sync {
    /// 返回某标的当前在交易期权链（按合约号升序）；目录未就绪返回错误。
    fn option_chain(&self, underlying: &str) -> Result<Vec<OptionChainEntry>, OptionChainError>;

    /// 返回某标的当前在交易期权合约号（用于并入 MdApi 订阅并集）；目录未就绪返回错误。
    fn option_instruments(&self, underlying: &str) -> Result<Vec<String>, OptionChainError>;
}
