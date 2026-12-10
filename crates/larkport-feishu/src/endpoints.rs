use std::collections::BTreeMap;
use std::time::Duration;

use larkport_types::{LarkPortError, Region, Result};
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::FeishuConfig;

/// 飞书 / Lark Web 协议请求默认使用的类浏览器 User-Agent。
pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36";

/// 可覆写的飞书 / Lark Web 上游端点集合（主要用于本地 mock 测试或企业私有化部署）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointOverrides {
    pub web_origin: String,
    pub accounts_origin: String,
    pub frontier_ticket_url: String,
    pub internal_api_origin: String,
    pub file_service_origin: String,
    pub frontier_ws_url: String,
}

impl EndpointOverrides {
    /// 为指定 [`Region`] 构造默认生产环境端点集合。
    #[must_use]
    pub fn from_region(region: Region) -> Self {
        let ep = region.endpoints();
        Self {
            web_origin: ep.web_origin.to_owned(),
            accounts_origin: ep.accounts_origin.to_owned(),
            frontier_ticket_url: ep.frontier_ticket_url.to_owned(),
            internal_api_origin: ep.internal_api_origin.to_owned(),
            file_service_origin: ep.file_service_origin.to_owned(),
            frontier_ws_url: ep.frontier_ws_url.to_owned(),
        }
    }

    /// 便捷构造方法：将所有 HTTP 端点指向 `http_base`（如 `http://127.0.0.1:12345`），
    /// 并将 Frontier WebSocket 端点指向 `ws_url`。
    #[must_use]
    pub fn local_mock(http_base: &str, ws_url: &str) -> Self {
        let base = http_base.trim_end_matches('/');
        Self {
            web_origin: base.to_owned(),
            accounts_origin: base.to_owned(),
            frontier_ticket_url: format!("{base}/suite/passport/frontier_ticket/"),
            internal_api_origin: base.to_owned(),
            file_service_origin: base.to_owned(),
            frontier_ws_url: ws_url.to_owned(),
        }
    }

    #[must_use]
    pub fn qr_login_init_url(&self) -> String {
        format!(
            "{}/accounts/qrlogin/init",
            self.accounts_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn qr_login_poll_url(&self) -> String {
        format!(
            "{}/accounts/qrlogin/polling",
            self.accounts_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn web_user_url(&self) -> String {
        format!(
            "{}/accounts/web/user",
            self.internal_api_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn messenger_page_url(&self) -> String {
        format!("{}/messenger/", self.web_origin.trim_end_matches('/'))
    }

    #[must_use]
    pub fn qr_redirect_uri(&self) -> String {
        format!("{}/next/messenger", self.web_origin.trim_end_matches('/'))
    }

    #[must_use]
    pub fn im_gateway_url(&self) -> String {
        format!(
            "{}/im/gateway/",
            self.internal_api_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_create_url(&self) -> String {
        format!(
            "{}/upload/create",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_part_url(&self) -> String {
        format!(
            "{}/upload/part",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_complete_url(&self) -> String {
        format!(
            "{}/upload/complete",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn image_upload_url(&self) -> String {
        format!(
            "{}/im/image/upload",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn media_download_url(&self, msg_id: &str, media_key: &str) -> String {
        format!(
            "{}/download/messages/{msg_id}/keys/{media_key}",
            self.file_service_origin.trim_end_matches('/')
        )
    }
}

/// 构造不启用共享 Cookie 容器的隔离 `reqwest::Client`（防止跨账号或跨区域 Cookie 串扰），
/// 并按需应用 `proxy_url`（`reqwest::Proxy::all`）。
pub(crate) fn build_isolated_http_client(
    config: &FeishuConfig,
    follow_redirects: bool,
    timeout: Duration,
) -> Result<reqwest::Client> {
    let mut default_headers = HeaderMap::new();
    default_headers.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_USER_AGENT));

    let mut builder = reqwest::Client::builder()
        .default_headers(default_headers)
        .cookie_store(false)
        .timeout(timeout);

    if !follow_redirects {
        builder = builder.redirect(reqwest::redirect::Policy::none());
    }

    if let Some(proxy_raw) = config
        .proxy_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let proxy = reqwest::Proxy::all(proxy_raw).map_err(|err| {
            LarkPortError::InvalidArgument(format!("feishu.proxy_url '{proxy_raw}' 无效：{err}"))
        })?;
        builder = builder.proxy(proxy);
    }

    builder.build().map_err(|err| {
        LarkPortError::Internal(format!("构造飞书 HTTP 客户端失败：{err}"))
    })
}

/// 将 HTTP `Cookie` 请求头字符串解析为有序键值映射。
pub fn parse_cookie_header(raw: &str) -> Result<BTreeMap<String, String>> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("Cookie:")
        .or_else(|| trimmed.strip_prefix("cookie:"))
        .unwrap_or(trimmed)
        .trim();

    if stripped.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "Cookie 字符串不能为空".to_owned(),
        ));
    }

    let mut map = BTreeMap::new();
    for segment in stripped.split(';') {
        let part = segment.trim();
        if part.is_empty() {
            continue;
        }
        let Some((k, v)) = part.split_once('=') else {
            return Err(LarkPortError::InvalidArgument(format!(
                "Cookie 片段 '{part}' 格式错误：应为 'key=value' 形式"
            )));
        };
        let key = k.trim();
        let val = v.trim();
        if key.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "Cookie 键名不能为空".to_owned(),
            ));
        }
        map.insert(key.to_owned(), val.to_owned());
    }

    if map.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "Cookie 字符串中未找到有效的键值对".to_owned(),
        ));
    }

    Ok(map)
}

/// 从 HTTP 响应头 `Set-Cookie` 中提取 `name=value` 键值对并合并到 `cookies`。
pub(crate) fn merge_set_cookie_headers(headers: &HeaderMap, cookies: &mut BTreeMap<String, String>) {
    for value in headers.get_all(reqwest::header::SET_COOKIE) {
        if let Ok(raw) = value.to_str()
            && let Some(first_pair) = raw.split(';').next()
            && let Some((k, v)) = first_pair.split_once('=')
        {
            let key = k.trim();
            let val = v.trim();
            if !key.is_empty() {
                cookies.insert(key.to_owned(), val.to_owned());
            }
        }
    }
}

/// 将 Cookie 映射格式化为标准 HTTP `Cookie` 请求头字符串。
pub(crate) fn format_cookie_map(cookies: &BTreeMap<String, String>) -> String {
    cookies
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("; ")
}
