//! Polymarket 端点与请求常量。
//!
//! 官方文档（docs.polymarket.com，2026-12-13 核实）未提供 CLOB 测试网：正式网
//! 即唯一网络，账户 `is_testnet` 在 provider 构造用户主体时直接拒绝（防止
//! 误把「测试账户」打到正式网）。端点默认取官方常量，允许经
//! `config/venue.toml [polymarket]` 覆盖（本地 mock server 联调用）。

/// 正式网 CLOB REST 基址（下单/撤/查/公共行情/鉴权派生共用）。
pub(crate) const CLOB_REST: &str = "https://clob.polymarket.com";
/// 公开持仓数据 API 基址（data-api，无认证）。
pub(crate) const DATA_REST: &str = "https://data-api.polymarket.com";
/// WS 订阅基址（`/market` 公共盘口、`/user` 用户事件拼在其后）。
pub(crate) const WS_BASE: &str = "wss://ws-subscriptions-clob.polymarket.com/ws";

/// 用户主体连接端点三元组（REST 基址、data-api 基址、WS 基址）。
///
/// 对外可见（同 HyperliquidConfig 口径）：服务侧 venue_config 装配与断言用。
#[derive(Debug, Clone)]
pub struct Endpoints {
    pub rest: String,
    pub data_rest: String,
    pub ws: String,
}

impl Endpoints {
    /// 官方默认端点。
    pub fn official() -> Self {
        Self {
            rest: CLOB_REST.to_string(),
            data_rest: DATA_REST.to_string(),
            ws: WS_BASE.to_string(),
        }
    }

    pub fn user_ws(&self) -> String {
        format!("{}/user", self.ws.trim_end_matches('/'))
    }

    pub fn market_ws(&self) -> String {
        format!("{}/market", self.ws.trim_end_matches('/'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_endpoints_match_docs() {
        // 以官方文档为准的锚点：改了必须同步调研节。
        assert_eq!(CLOB_REST, "https://clob.polymarket.com");
        assert_eq!(DATA_REST, "https://data-api.polymarket.com");
        let e = Endpoints::official();
        assert_eq!(
            e.user_ws(),
            "wss://ws-subscriptions-clob.polymarket.com/ws/user"
        );
        assert_eq!(
            e.market_ws(),
            "wss://ws-subscriptions-clob.polymarket.com/ws/market"
        );
    }
}
