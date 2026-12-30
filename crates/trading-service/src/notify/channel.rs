//! 通知档位、消息类别路由表与飞书 Webhook URL 对照表。
//!
//! 飞书自定义机器人按用途分 4 档（余额 / 订单 / 智能风控 / 仓位播报），
//! 消息类别统一经 [`NotifyKind::tier`] 路由到档位；URL 统一登记进 [`FeishuUrls`]，
//! 空串一律视为未配置（对应消息静默跳过，不做跨档位回退）。

use std::collections::HashMap;
use std::sync::Arc;

/// 飞书通知档位（与 4 个自定义机器人 Webhook 一一对应）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FeishuTier {
    /// 余额通知（每小时）。
    Balance,
    /// 订单通知：开/平仓成交、订单状态、订单事件（通知 A）。
    Order,
    /// 智能风控通知：价差告警、ROI 告警、未设盯盘规则仓位告警。
    RiskAlert,
    /// 仓位播报：仓位定时播报与 Polymarket 到期日汇总。
    PositionCast,
}

impl FeishuTier {
    /// 日志/回执用的档位名（只记档位，不记 URL）。
    pub fn as_str(self) -> &'static str {
        match self {
            FeishuTier::Balance => "balance",
            FeishuTier::Order => "order",
            FeishuTier::RiskAlert => "risk",
            FeishuTier::PositionCast => "position",
        }
    }
}

/// 消息类别 → 档位路由表。
///
/// 旧企微 5 通道（Open/Close/Test/ManualClose/Position）的语义在此归并：
/// 成交/订单类 → Order；价差告警（原 manual_close，含其旧 close 回退语义的
/// 归属调整）与其余告警 → RiskAlert；播报 → PositionCast；余额 → Balance。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotifyKind {
    /// 开仓成交。
    OpenFill,
    /// 风控平仓成交。
    CloseFill,
    /// Deribit 订单状态播报（与订单事件共用 Order 档，当前统一经订单事件路径投递）。
    #[allow(dead_code)]
    OrderStatus,
    /// 订单事件播报（通知 A）。
    OrderEvent,
    /// 期权价差告警（需人工平仓，原 manual_close 通道）。
    SpreadAlert,
    /// ROI 低于阈值告警（含 W49 Polymarket 阈值告警）。
    RoiAlert,
    /// W14 未设盯盘规则仓位告警。
    NoRuleAlert,
    /// 仓位定时播报（含 W6/W13 播报、Polymarket 到期日汇总）。
    PositionReport,
    /// 余额通知。
    BalanceReport,
}

impl NotifyKind {
    pub fn tier(self) -> FeishuTier {
        match self {
            NotifyKind::OpenFill
            | NotifyKind::CloseFill
            | NotifyKind::OrderStatus
            | NotifyKind::OrderEvent => FeishuTier::Order,
            NotifyKind::SpreadAlert | NotifyKind::RoiAlert | NotifyKind::NoRuleAlert => {
                FeishuTier::RiskAlert
            }
            NotifyKind::PositionReport => FeishuTier::PositionCast,
            NotifyKind::BalanceReport => FeishuTier::Balance,
        }
    }
}

/// 档位 → Webhook URL 对照表（廉价克隆，内部 `Arc<HashMap>`，clone 仅增引用）。
#[derive(Debug, Clone)]
pub struct FeishuUrls {
    urls: Arc<HashMap<FeishuTier, String>>,
}

impl FeishuUrls {
    /// 由四档 URL 构造（空串=未配置）。
    pub fn new(balance: String, order: String, risk: String, position: String) -> Self {
        let raw = [
            (FeishuTier::Balance, balance),
            (FeishuTier::Order, order),
            (FeishuTier::RiskAlert, risk),
            (FeishuTier::PositionCast, position),
        ];
        // 统一 trim；空串不进表，target_url 据此判定「未配置」。
        let urls = raw
            .into_iter()
            .map(|(tier, url)| (tier, url.trim().to_string()))
            .filter(|(_, url)| !url.is_empty())
            .collect();
        Self {
            urls: Arc::new(urls),
        }
    }

    /// 取档位对应的投递 URL；未配置返回 None（对应消息静默跳过）。
    pub fn target_url(&self, tier: FeishuTier) -> Option<&str> {
        self.urls.get(&tier).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn urls(balance: &str, order: &str, risk: &str, position: &str) -> FeishuUrls {
        FeishuUrls::new(
            balance.to_string(),
            order.to_string(),
            risk.to_string(),
            position.to_string(),
        )
    }

    #[test]
    fn routing_table_maps_every_message_kind() {
        // 订单类（成交 + 订单状态 + 订单事件）→ Order 档。
        for kind in [
            NotifyKind::OpenFill,
            NotifyKind::CloseFill,
            NotifyKind::OrderStatus,
            NotifyKind::OrderEvent,
        ] {
            assert_eq!(kind.tier(), FeishuTier::Order, "{kind:?}");
        }
        // 风控/告警类（原 manual_close 价差告警、ROI 告警、未设规则告警）→ RiskAlert 档。
        for kind in [
            NotifyKind::SpreadAlert,
            NotifyKind::RoiAlert,
            NotifyKind::NoRuleAlert,
        ] {
            assert_eq!(kind.tier(), FeishuTier::RiskAlert, "{kind:?}");
        }
        assert_eq!(NotifyKind::PositionReport.tier(), FeishuTier::PositionCast);
        assert_eq!(NotifyKind::BalanceReport.tier(), FeishuTier::Balance);
    }

    #[test]
    fn target_url_returns_configured_tier() {
        let u = urls(
            "http://balance",
            "http://order",
            "http://risk",
            "http://position",
        );
        assert_eq!(u.target_url(FeishuTier::Balance), Some("http://balance"));
        assert_eq!(u.target_url(FeishuTier::Order), Some("http://order"));
        assert_eq!(u.target_url(FeishuTier::RiskAlert), Some("http://risk"));
        assert_eq!(
            u.target_url(FeishuTier::PositionCast),
            Some("http://position")
        );
    }

    #[test]
    fn empty_url_is_none_and_no_cross_tier_fallback() {
        // 空串（含纯空白）视为未配置；旧 manual_close→close 回退语义已随通道归并取消。
        let u = urls("", "  ", "http://risk", "");
        assert_eq!(u.target_url(FeishuTier::Balance), None);
        assert_eq!(u.target_url(FeishuTier::Order), None);
        assert_eq!(u.target_url(FeishuTier::PositionCast), None);
        assert_eq!(u.target_url(FeishuTier::RiskAlert), Some("http://risk"));
        let none = urls("", "", "", "");
        for tier in [
            FeishuTier::Balance,
            FeishuTier::Order,
            FeishuTier::RiskAlert,
            FeishuTier::PositionCast,
        ] {
            assert_eq!(none.target_url(tier), None);
        }
    }
}
