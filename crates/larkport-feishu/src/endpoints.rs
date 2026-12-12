use std::collections::BTreeMap;
use std::time::Duration;

use larkport_types::{LarkPortError, Region, Result};
use reqwest::StatusCode;
use reqwest::header::{COOKIE, HeaderMap, HeaderValue, LOCATION, ORIGIN, REFERER, USER_AGENT};
use url::Url;

use crate::FeishuConfig;

/// 飞书 / Lark Web 协议请求默认使用的类浏览器 User-Agent。
pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36";

/// 与飞书线上 Messenger Web 前端对齐的协议与客户端版本号。
pub const DEFAULT_WEB_VERSION: &str = "8.9.0";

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
    pub fn upload_file_url(&self) -> String {
        format!(
            "{}/uni_api/upload/file",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_create_url(&self) -> String {
        format!(
            "{}/uni_api/upload/create",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_part_url(&self) -> String {
        format!(
            "{}/uni_api/upload/part",
            self.file_service_origin.trim_end_matches('/')
        )
    }

    #[must_use]
    pub fn upload_complete_url(&self) -> String {
        format!(
            "{}/uni_api/upload/complete",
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

    #[must_use]
    pub fn media_download_uni_url(&self) -> String {
        format!(
            "{}/uni_api/download/file",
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
            LarkPortError::InvalidArgument(format!("feishu.proxy_url 无效：{err}"))
        })?;
        builder = builder.proxy(proxy);
    }

    builder
        .build()
        .map_err(|err| LarkPortError::Internal(format!("构造飞书 HTTP 客户端失败：{err}")))
}

/// 判断目标主机名是否属于指定区域根域名或其本地测试回环地址，用于同根域跨子域重定向时安全透传 Cookie。
pub(crate) fn is_cookie_trusted_host(host: &str, root_domain: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    let root = root_domain.trim().to_ascii_lowercase();
    if h == "127.0.0.1" || h == "localhost" || h == "::1" {
        return true;
    }
    h == root || h.ends_with(&format!(".{root}"))
}

/// 手动跟随同根域重定向（例如 `www.feishu.cn/messenger/` -> `<tenant>.feishu.cn/next/messenger/`），
/// 在每一跳保留受信任域名的 `Cookie` 并吸收响应 `Set-Cookie`，避免 `reqwest` 默认跨子域重定向丢弃 Cookie。
pub(crate) async fn get_following_same_root_redirects(
    http_no_redirect: &reqwest::Client,
    start_url: &str,
    root_domain: &str,
    origin: &str,
    cookies: &mut BTreeMap<String, String>,
    max_hops: usize,
) -> std::result::Result<(Url, StatusCode, String), String> {
    let mut current_url =
        Url::parse(start_url).map_err(|e| format!("无效 URL '{start_url}'：{e}"))?;

    for _hop in 0..=max_hops {
        let mut req = http_no_redirect
            .get(current_url.as_str())
            .header(ORIGIN, origin)
            .header(REFERER, format!("{}/", origin.trim_end_matches('/')));
        if let Some(host) = current_url.host_str()
            && is_cookie_trusted_host(host, root_domain)
            && !cookies.is_empty()
        {
            req = req.header(COOKIE, format_cookie_map(cookies));
        }

        let resp = req
            .send()
            .await
            .map_err(|e| format!("请求 '{}' 失败：{e}", current_url))?;
        merge_set_cookie_headers(resp.headers(), cookies);
        let status = resp.status();

        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) && let Some(loc_val) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok())
            && let Ok(next_url) = current_url.join(loc_val.trim())
        {
            current_url = next_url;
            continue;
        }

        let body = resp.text().await.unwrap_or_default();
        return Ok((current_url, status, body));
    }

    Err(format!(
        "请求 '{}' 超过最大重定向次数（{max_hops}）",
        start_url
    ))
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
pub(crate) fn merge_set_cookie_headers(
    headers: &HeaderMap,
    cookies: &mut BTreeMap<String, String>,
) {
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
