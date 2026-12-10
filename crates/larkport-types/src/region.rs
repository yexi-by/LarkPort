use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::LarkPortError;

/// 支持的飞书 / Lark 部署区域。
///
/// 账号在登录时绑定到单一区域，凭证与 Cookie 严禁跨区域混用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Region {
    /// 中国内地飞书（`feishu.cn`）。
    Feishu,
    /// 国际版 Lark（`larksuite.com`）。
    Lark,
}

/// 单个 [`Region`] 对应的完整上游 Web / Frontier 端点集合。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionEndpoints {
    pub root_domain: &'static str,
    pub web_origin: &'static str,
    pub accounts_origin: &'static str,
    pub frontier_ticket_url: &'static str,
    pub internal_api_origin: &'static str,
    pub file_service_origin: &'static str,
    pub frontier_ws_url: &'static str,
    pub default_locale: &'static str,
}

impl Region {
    /// 返回当前区域对应的全部标准端点。
    #[must_use]
    pub const fn endpoints(self) -> RegionEndpoints {
        match self {
            Self::Feishu => RegionEndpoints {
                root_domain: "feishu.cn",
                web_origin: "https://open-dev.feishu.cn",
                accounts_origin: "https://accounts.feishu.cn",
                frontier_ticket_url: "https://login.feishu.cn/suite/passport/frontier_ticket/",
                internal_api_origin: "https://internal-api-lark-api.feishu.cn",
                file_service_origin: "https://internal-api-lark-file.feishu.cn",
                frontier_ws_url: "wss://msg-frontier.feishu.cn/ws/v2",
                default_locale: "zh_CN",
            },
            Self::Lark => RegionEndpoints {
                root_domain: "larksuite.com",
                web_origin: "https://open-dev.larksuite.com",
                accounts_origin: "https://accounts.larksuite.com",
                frontier_ticket_url: "https://login.larksuite.com/suite/passport/frontier_ticket/",
                internal_api_origin: "https://internal-api-lark-api.larksuite.com",
                file_service_origin: "https://internal-api-lark-file.larksuite.com",
                frontier_ws_url: "wss://msg-frontier.larksuite.com/ws/v2",
                default_locale: "en_US",
            },
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Feishu => "feishu",
            Self::Lark => "lark",
        }
    }

    #[must_use]
    pub const fn root_domain(self) -> &'static str {
        self.endpoints().root_domain
    }

    #[must_use]
    pub const fn web_origin(self) -> &'static str {
        self.endpoints().web_origin
    }

    #[must_use]
    pub const fn accounts_origin(self) -> &'static str {
        self.endpoints().accounts_origin
    }

    #[must_use]
    pub fn qr_login_init_url(self) -> String {
        format!("{}/accounts/qrlogin/init", self.accounts_origin())
    }

    #[must_use]
    pub fn qr_login_poll_url(self) -> String {
        format!("{}/accounts/qrlogin/polling", self.accounts_origin())
    }

    #[must_use]
    pub const fn frontier_ticket_url(self) -> &'static str {
        self.endpoints().frontier_ticket_url
    }

    #[must_use]
    pub const fn internal_api_origin(self) -> &'static str {
        self.endpoints().internal_api_origin
    }

    #[must_use]
    pub fn im_gateway_url(self) -> String {
        format!("{}/im/gateway/", self.internal_api_origin())
    }

    #[must_use]
    pub const fn file_service_origin(self) -> &'static str {
        self.endpoints().file_service_origin
    }

    #[must_use]
    pub const fn frontier_ws_url(self) -> &'static str {
        self.endpoints().frontier_ws_url
    }

    #[must_use]
    pub const fn default_locale(self) -> &'static str {
        self.endpoints().default_locale
    }
}

impl fmt::Display for Region {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Region {
    type Err = LarkPortError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "feishu" | "cn" => Ok(Self::Feishu),
            "lark" | "intl" => Ok(Self::Lark),
            other => Err(LarkPortError::InvalidArgument(format!(
                "不支持的区域 '{other}'，仅支持 'feishu' 或 'lark'"
            ))),
        }
    }
}
