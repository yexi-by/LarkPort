use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use chrono::Utc;
use larkport_types::{
    AccountCredentials, LarkPortError, QrLoginDriver, QrLoginPollOutcome, QrLoginSessionHandle,
    QrLoginStatus, Region, Result, async_trait,
};
use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN, REFERER};
use tracing::debug;
use uuid::Uuid;

use crate::FeishuConfig;
use crate::endpoints::{
    EndpointOverrides, build_isolated_http_client, format_cookie_map,
    get_following_same_root_redirects, merge_set_cookie_headers, parse_cookie_header,
};
use crate::ticket::fetch_frontier_ticket;

const DEFAULT_QR_EXPIRES_IN: u64 = 180;
const HTTP_TIMEOUT: Duration = Duration::from_secs(20);

/// 飞书线上 Messenger Web 页面验证有效的 Frontier `appKey` 默认兜底值。
pub(crate) const REAL_FEISHU_WEB_APP_KEY: &str = "5f45da0e6c7a17dcba80494ef0ab9b21";

/// 面向飞书（`feishu.cn`）与国际版 Lark（`larksuite.com`）的纯 HTTP 扫码登录与 Cookie 导入驱动。
pub struct FeishuQrLoginDriver {
    http_no_redirect: reqwest::Client,
    http_follow: reqwest::Client,
    overrides: HashMap<Region, EndpointOverrides>,
    /// 按 `flow_key` 暂存每次扫码流程中服务端下发的 Cookie（`init` -> `polling` 连续透传）。
    qr_cookies: Mutex<HashMap<String, BTreeMap<String, String>>>,
}

impl FeishuQrLoginDriver {
    /// 使用 `config` 中的代理与传输设置创建扫码登录驱动。
    pub fn new(config: &FeishuConfig) -> Result<Self> {
        let http_no_redirect = build_isolated_http_client(config, false, HTTP_TIMEOUT)?;
        let http_follow = build_isolated_http_client(config, true, HTTP_TIMEOUT)?;
        Ok(Self {
            http_no_redirect,
            http_follow,
            overrides: HashMap::new(),
            qr_cookies: Mutex::new(HashMap::new()),
        })
    }

    /// 覆写指定 [`Region`] 的上游端点（主要用于本地 mock 测试）。
    #[must_use]
    pub fn with_endpoints_override(
        mut self,
        region: Region,
        overrides: EndpointOverrides,
    ) -> Self {
        self.overrides.insert(region, overrides);
        self
    }

    /// 同时覆写 `Feishu` 与 `Lark` 两个区域的上游端点。
    #[must_use]
    pub fn with_all_endpoints_override(mut self, overrides: EndpointOverrides) -> Self {
        self.overrides.insert(Region::Feishu, overrides.clone());
        self.overrides.insert(Region::Lark, overrides);
        self
    }

    fn endpoints_for(&self, region: Region) -> EndpointOverrides {
        self.overrides
            .get(&region)
            .cloned()
            .unwrap_or_else(|| EndpointOverrides::from_region(region))
    }

    async fn finalize_credentials(
        &self,
        region: Region,
        mut cookies: BTreeMap<String, String>,
        hint_user_id: Option<String>,
        hint_user_name: Option<String>,
    ) -> Result<AccountCredentials> {
        let ep = self.endpoints_for(region);
        let cookie_header = format_cookie_map(&cookies);

        // 1. 通过 `frontier_ticket` 校验会话有效性。
        let init_device_id = cookies.get("passport_web_did").cloned();
        let ticket = fetch_frontier_ticket(
            &self.http_no_redirect,
            &ep.frontier_ticket_url,
            &ep.web_origin,
            &cookie_header,
            init_device_id.as_deref(),
            "login",
        )
        .await?;

        // 2. 拉取 Web 用户资料（`user_id`、`user_name`）。
        let (fetched_uid, fetched_uname) = self
            .fetch_web_user_profile(&ep, &cookie_header, &mut cookies)
            .await?;

        let user_id = fetched_uid.or(hint_user_id).ok_or_else(|| {
            LarkPortError::Upstream {
                message: "登录后无法确定飞书 user_id".to_owned(),
                retryable: false,
            }
        })?;
        let user_name = fetched_uname.or(hint_user_name);

        // 3. 手动跟随同根域重定向拉取 Messenger 页面，保留 Cookie 以准确提取 `__frontierConfig.appKey` 与 `teaAppId`。
        let (app_key, tea_app_id) =
            fetch_messenger_metadata_with_client(&self.http_no_redirect, &ep, region, &mut cookies)
                .await;

        let session = cookies
            .get("session")
            .cloned()
            .or_else(|| cookies.get("session_key").cloned())
            .unwrap_or_default();

        if session.is_empty() {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: "login".to_owned(),
                reason: "认证完成后缺少 'session' Cookie".to_owned(),
            });
        }

        let device_id = cookies
            .get("passport_web_did")
            .cloned()
            .or(ticket.device_id)
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
        cookies
            .entry("passport_web_did".to_owned())
            .or_insert_with(|| device_id.clone());

        let csrf_token = cookies
            .get("swp_csrf_token")
            .or_else(|| cookies.get("csrf_token"))
            .cloned();

        Ok(AccountCredentials {
            region,
            user_id,
            user_name,
            session,
            device_id,
            csrf_token,
            app_key: Some(app_key),
            tea_app_id: Some(tea_app_id),
            cookies,
            updated_at: Utc::now(),
        })
    }

    async fn fetch_web_user_profile(
        &self,
        ep: &EndpointOverrides,
        cookie_header: &str,
        cookies: &mut BTreeMap<String, String>,
    ) -> Result<(Option<String>, Option<String>)> {
        let ts_ms = Utc::now().timestamp_millis().to_string();
        let csrf = cookies
            .get("swp_csrf_token")
            .or_else(|| cookies.get("csrf_token"))
            .cloned()
            .unwrap_or_default();
        let resp = self
            .http_follow
            .get(ep.web_user_url())
            .query(&[("app_id", "12"), ("_t", ts_ms.as_str())])
            .header(COOKIE, cookie_header)
            .header("x-app-id", "12")
            .header("x-api-version", "1.0.8")
            .header("x-csrf-token", csrf)
            .header("x-device-info", "platform=websdk")
            .header("x-lgw-os-type", "1")
            .header("x-lgw-terminal-type", "2")
            .header(ORIGIN, &ep.web_origin)
            .header(REFERER, format!("{}/", ep.web_origin.trim_end_matches('/')))
            .send()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("拉取 Web 用户资料失败：{err}"),
                retryable: true,
            })?;

        merge_set_cookie_headers(resp.headers(), cookies);

        if resp.status() == reqwest::StatusCode::UNAUTHORIZED
            || resp.status() == reqwest::StatusCode::FORBIDDEN
        {
            return Err(LarkPortError::AccountAuthExpired {
                account_id: "login".to_owned(),
                reason: format!("Web 用户资料接口拒绝当前会话（HTTP {}）", resp.status()),
            });
        }

        if !resp.status().is_success() {
            return Err(LarkPortError::Upstream {
                message: format!("Web 用户资料接口返回 HTTP {}", resp.status()),
                retryable: resp.status().is_server_error(),
            });
        }

        let json: serde_json::Value = resp.json().await.map_err(|err| LarkPortError::Upstream {
            message: format!("Web 用户资料接口返回的 JSON 无效：{err}"),
            retryable: true,
        })?;

        let user_id = extract_str_paths(
            &json,
            &[
                "/data/user/id",
                "/data/user/user_id",
                "/data/user_id",
                "/data/id",
                "/user/id",
                "/user/user_id",
                "/user_id",
                "/id",
            ],
        );
        let user_name = extract_str_paths(
            &json,
            &[
                "/data/user/name",
                "/data/user/en_name",
                "/data/user_name",
                "/data/name",
                "/user/name",
                "/user_name",
                "/name",
            ],
        );

        Ok((user_id, user_name))
    }
}

/// 通过手动同根域重定向抓取 Messenger 页面 HTML，提取真实 `__frontierConfig.appKey` 与 `teaAppId`。
pub(crate) async fn fetch_messenger_metadata_with_client(
    http_no_redirect: &reqwest::Client,
    ep: &EndpointOverrides,
    region: Region,
    cookies: &mut BTreeMap<String, String>,
) -> (String, String) {
    let default_app_key = default_app_key_for_region(region).to_owned();
    let default_tea_id = default_tea_app_id_for_region(region).to_owned();

    let Ok((final_url, status, html)) = get_following_same_root_redirects(
        http_no_redirect,
        &ep.messenger_page_url(),
        region.root_domain(),
        &ep.web_origin,
        cookies,
        8,
    )
    .await
    else {
        return (default_app_key, default_tea_id);
    };

    if !status.is_success() || html.is_empty() {
        return (default_app_key, default_tea_id);
    }

    let app_key = extract_js_config_value(&html, "appKey")
        .or_else(|| extract_js_config_value(&html, "app_key"))
        .filter(|k| !is_legacy_placeholder_app_key(k))
        .unwrap_or(default_app_key);
    let tea_app_id = extract_meta_content(&html, "tea-app-id")
        .or_else(|| extract_js_config_value(&html, "teaAppId"))
        .or_else(|| extract_js_config_value(&html, "tea_app_id"))
        .unwrap_or(default_tea_id);

    debug!(
        region = %region,
        final_url = %final_url,
        app_key = %app_key,
        tea_app_id = %tea_app_id,
        "已提取 Messenger Web 元数据"
    );
    (app_key, tea_app_id)
}

#[async_trait]
impl QrLoginDriver for FeishuQrLoginDriver {
    async fn start_qr_login(&self, region: Region) -> Result<QrLoginSessionHandle> {
        let ep = self.endpoints_for(region);
        let init_url = ep.qr_login_init_url();

        let resp = self
            .http_no_redirect
            .post(&init_url)
            .header(CONTENT_TYPE, "application/json")
            .header(ORIGIN, &ep.accounts_origin)
            .header(
                REFERER,
                format!(
                    "{}/accounts/page/login?app_id=1",
                    ep.accounts_origin.trim_end_matches('/')
                ),
            )
            .header("x-app-id", "1")
            .header("x-api-version", "1.0.8")
            .header("x-device-info", "platform=websdk")
            .header("x-terminal-type", "2")
            .header("x-locale", region.default_locale())
            .json(&serde_json::json!({ "redirect_uri": ep.qr_redirect_uri() }))
            .send()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("qrlogin/init 请求失败：{err}"),
                retryable: true,
            })?;

        let mut init_cookies = BTreeMap::new();
        merge_set_cookie_headers(resp.headers(), &mut init_cookies);

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(LarkPortError::Upstream {
                message: format!("qrlogin/init 返回 HTTP {status}：{text}"),
                retryable: status.is_server_error(),
            });
        }

        let header_flow_key = resp
            .headers()
            .get("x-flow-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let json: serde_json::Value = resp.json().await.map_err(|err| LarkPortError::Upstream {
            message: format!("qrlogin/init 返回的 JSON 无效：{err}"),
            retryable: true,
        })?;

        let code = json
            .get("code")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        if code != 0 {
            let msg = json
                .get("message")
                .or_else(|| json.get("msg"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("未知错误");
            return Err(LarkPortError::Upstream {
                message: format!("qrlogin/init 拒绝请求（code={code}）：{msg}"),
                retryable: false,
            });
        }

        let flow_key = header_flow_key
            .or_else(|| extract_str_paths(&json, &["/data/flow_key", "/flow_key", "/x_flow_key"]))
            .ok_or_else(|| LarkPortError::Upstream {
                message: "qrlogin/init 响应缺少 x-flow-key".to_owned(),
                retryable: false,
            })?;

        let token = extract_str_paths(
            &json,
            &[
                "/data/step_info/token",
                "/step_info/token",
                "/data/token",
                "/token",
            ],
        )
        .ok_or_else(|| LarkPortError::Upstream {
            message: "qrlogin/init 响应缺少 step_info.token".to_owned(),
            retryable: false,
        })?;

        let expires_in = json
            .pointer("/data/step_info/expires_in")
            .or_else(|| json.pointer("/data/expires_in"))
            .or_else(|| json.get("expires_in"))
            .and_then(serde_json::Value::as_u64)
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_QR_EXPIRES_IN);

        let qr_content = serde_json::json!({
            "qrlogin": {
                "token": token,
            }
        })
        .to_string();

        if let Ok(mut guard) = self.qr_cookies.lock() {
            guard.insert(flow_key.clone(), init_cookies);
        }

        Ok(QrLoginSessionHandle {
            session_id: Uuid::new_v4().to_string(),
            region,
            flow_key,
            token,
            qr_content,
            expires_in,
            created_at: Utc::now(),
        })
    }

    async fn poll_qr_login(&self, session: &QrLoginSessionHandle) -> Result<QrLoginPollOutcome> {
        let ep = self.endpoints_for(session.region);
        let poll_url = ep.qr_login_poll_url();

        let mut cookies = self
            .qr_cookies
            .lock()
            .ok()
            .and_then(|g| g.get(&session.flow_key).cloned())
            .unwrap_or_default();

        let mut req = self
            .http_no_redirect
            .post(&poll_url)
            .header(CONTENT_TYPE, "application/json")
            .header(ORIGIN, &ep.accounts_origin)
            .header(
                REFERER,
                format!(
                    "{}/accounts/page/login?app_id=1",
                    ep.accounts_origin.trim_end_matches('/')
                ),
            )
            .header("x-app-id", "1")
            .header("x-api-version", "1.0.8")
            .header("x-device-info", "platform=websdk")
            .header("x-terminal-type", "2")
            .header("x-flow-key", &session.flow_key)
            .header("x-locale", session.region.default_locale())
            .body("{}");
        if !cookies.is_empty() {
            req = req.header(COOKIE, format_cookie_map(&cookies));
        }

        let resp = req
            .send()
            .await
            .map_err(|err| LarkPortError::Upstream {
                message: format!("qrlogin/polling 请求失败：{err}"),
                retryable: true,
            })?;

        merge_set_cookie_headers(resp.headers(), &mut cookies);
        if let Ok(mut guard) = self.qr_cookies.lock() {
            guard.insert(session.flow_key.clone(), cookies.clone());
        }

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(LarkPortError::Upstream {
                message: format!("qrlogin/polling 返回 HTTP {status}：{text}"),
                retryable: status.is_server_error(),
            });
        }

        let json: serde_json::Value = resp.json().await.map_err(|err| LarkPortError::Upstream {
            message: format!("qrlogin/polling 返回的 JSON 无效：{err}"),
            retryable: true,
        })?;

        let status = parse_qr_poll_status(&json, &cookies);
        if status.is_terminal()
            && let Ok(mut guard) = self.qr_cookies.lock()
        {
            guard.remove(&session.flow_key);
        }
        match status {
            QrLoginStatus::Confirmed => {
                // 若上游返回用于补全租户域名 Cookie 的 redirect_url，则沿同根域重定向链完整吸收 Cookie。
                if let Some(redirect_url) = extract_str_paths(
                    &json,
                    &[
                        "/data/redirect_url",
                        "/data/step_info/redirect_url",
                        "/redirect_url",
                    ],
                ) {
                    let _ = get_following_same_root_redirects(
                        &self.http_no_redirect,
                        &redirect_url,
                        session.region.root_domain(),
                        &ep.web_origin,
                        &mut cookies,
                        6,
                    )
                    .await;
                }

                // 同时吸收显式嵌入在 JSON 中的 Cookie（兼容 mock 与无头流程）。
                if let Some(obj) = json
                    .pointer("/data/cookies")
                    .or_else(|| json.get("cookies"))
                    .and_then(serde_json::Value::as_object)
                {
                    for (k, v) in obj {
                        if let Some(s) = v.as_str() {
                            cookies.insert(k.clone(), s.to_owned());
                        }
                    }
                }

                let hint_uid = extract_str_paths(
                    &json,
                    &["/data/user_id", "/data/user/id", "/user_id"],
                );
                let hint_uname = extract_str_paths(
                    &json,
                    &["/data/user_name", "/data/user/name", "/user_name"],
                );

                let creds = self
                    .finalize_credentials(session.region, cookies, hint_uid, hint_uname)
                    .await?;
                Ok(QrLoginPollOutcome::Confirmed(Box::new(creds)))
            }
            other => Ok(QrLoginPollOutcome::Pending(other)),
        }
    }

    async fn import_cookie(&self, region: Region, cookie: &str) -> Result<AccountCredentials> {
        let cookies = parse_cookie_header(cookie)?;
        if !cookies.contains_key("session") && !cookies.contains_key("session_key") {
            return Err(LarkPortError::InvalidArgument(
                "导入的 Cookie 字符串必须包含 'session' Cookie".to_owned(),
            ));
        }
        self.finalize_credentials(region, cookies, None, None).await
    }
}

fn parse_qr_poll_status(
    json: &serde_json::Value,
    cookies: &BTreeMap<String, String>,
) -> QrLoginStatus {
    // 若响应已下发 session Cookie，说明登录已确认完成。
    if cookies.contains_key("session") {
        return QrLoginStatus::Confirmed;
    }

    // 优先检查字符串形式的 step_info.status / status 字段。
    if let Some(status_str) = extract_str_paths(
        json,
        &[
            "/data/step_info/status",
            "/step_info/status",
            "/data/status",
            "/status",
        ],
    ) {
        match status_str.to_ascii_lowercase().as_str() {
            "waiting" | "pending" | "init" | "new" | "qrlogin" => return QrLoginStatus::Waiting,
            "scanned" | "scan" | "confirming" => return QrLoginStatus::Scanned,
            "confirmed" | "success" | "finish" | "finished" | "done" | "ok" => {
                return QrLoginStatus::Confirmed;
            }
            "expired" | "timeout" => return QrLoginStatus::Expired,
            "canceled" | "cancelled" | "rejected" | "refused" => return QrLoginStatus::Canceled,
            _ => {}
        }
    }

    // 检查飞书真实数值步骤状态约定：0=成功确认，1=等待扫码，2=已扫码待确认，3=已取消，4=错误，5=已过期。
    if let Some(num) = json
        .pointer("/data/step_info/status")
        .or_else(|| json.pointer("/step_info/status"))
        .or_else(|| json.pointer("/data/status"))
        .or_else(|| json.get("status"))
        .and_then(serde_json::Value::as_i64)
    {
        match num {
            0 => return QrLoginStatus::Confirmed,
            1 => return QrLoginStatus::Waiting,
            2 => return QrLoginStatus::Scanned,
            3 => return QrLoginStatus::Canceled,
            -1 | 4 | 5 => return QrLoginStatus::Expired,
            _ => {}
        }
    }

    // 检查 next_step：飞书扫码等待期间为 "qr_login_polling"，跳出该步骤表示进入确认完成态。
    if let Some(next_step) = extract_str_paths(json, &["/data/next_step", "/next_step"])
        && next_step != "qr_login_polling"
    {
        return QrLoginStatus::Confirmed;
    }

    // 检查代表过期或取消的错误码。
    if let Some(code) = json.get("code").and_then(serde_json::Value::as_i64) {
        match code {
            4004 | 4205 | 10004 => return QrLoginStatus::Expired,
            4005 | 4206 => return QrLoginStatus::Canceled,
            _ => {}
        }
    }

    QrLoginStatus::Waiting
}

fn extract_str_paths(json: &serde_json::Value, pointers: &[&str]) -> Option<String> {
    for ptr in pointers {
        if let Some(val) = json.pointer(ptr) {
            match val {
                serde_json::Value::String(s) if !s.trim().is_empty() => {
                    return Some(s.trim().to_owned());
                }
                serde_json::Value::Number(n) => return Some(n.to_string()),
                _ => {}
            }
        }
    }
    None
}

/// 从 Messenger HTML `<meta name="..." content="...">` 标签提取配置值（如 `tea-app-id`）。
pub(crate) fn extract_meta_content(html: &str, meta_name: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let needle = format!("name=\"{}\"", meta_name.to_ascii_lowercase());
    let alt_needle = format!("name='{}'", meta_name.to_ascii_lowercase());
    let idx = lower.find(&needle).or_else(|| lower.find(&alt_needle))?;
    let tag_start = lower[..idx].rfind('<')?;
    let tag_end = html[idx..].find('>')? + idx;
    let tag_slice = &html[tag_start..=tag_end];
    let tag_lower = tag_slice.to_ascii_lowercase();
    let content_pos = tag_lower.find("content=")?;
    let after = &tag_slice[content_pos + "content=".len()..];
    if let Some(rest) = after.strip_prefix('"') {
        let end = rest.find('"')?;
        let val = rest[..end].trim();
        return (!val.is_empty()).then(|| val.to_owned());
    }
    if let Some(rest) = after.strip_prefix('\'') {
        let end = rest.find('\'')?;
        let val = rest[..end].trim();
        return (!val.is_empty()).then(|| val.to_owned());
    }
    None
}

/// 从 Messenger HTML 中提取形如 `"appKey":"xxx"`、`appKey: 'xxx'` 或 `"teaAppId":1161`
/// 的 JS/JSON 配置值，避免引入重型正则依赖。
pub(crate) fn extract_js_config_value(html: &str, key: &str) -> Option<String> {
    let mut search_from = 0;
    while let Some(rel_idx) = html[search_from..].find(key) {
        let key_start = search_from + rel_idx;
        let after_key = key_start + key.len();
        search_from = after_key;

        // 检查键名前边界，避免命中更长标识符的片段。
        if key_start > 0 {
            let prev = html.as_bytes()[key_start - 1];
            if prev.is_ascii_alphanumeric() || prev == b'_' {
                continue;
            }
        }

        let rest = &html[after_key..];
        let rest = rest
            .strip_prefix('"')
            .or_else(|| rest.strip_prefix('\''))
            .unwrap_or(rest);
        let rest = rest.trim_start();
        let Some(rest) = rest.strip_prefix(':').or_else(|| rest.strip_prefix('=')) else {
            continue;
        };
        let rest = rest.trim_start();

        if let Some(after_quote) = rest.strip_prefix('"') {
            if let Some(end) = after_quote.find('"') {
                let candidate = after_quote[..end].trim();
                if !candidate.is_empty() {
                    return Some(candidate.to_owned());
                }
            }
        } else if let Some(after_quote) = rest.strip_prefix('\'') {
            if let Some(end) = after_quote.find('\'') {
                let candidate = after_quote[..end].trim();
                if !candidate.is_empty() {
                    return Some(candidate.to_owned());
                }
            }
        } else {
            let end = rest
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
                .unwrap_or(rest.len());
            let candidate = rest[..end].trim();
            if !candidate.is_empty() && candidate != "null" && candidate != "undefined" {
                return Some(candidate.to_owned());
            }
        }
    }
    None
}

/// 判断已存储的 `app_key` 是否为历史旧版占位符（需要自动刷新或回退到真实线上 `appKey`）。
pub(crate) fn is_legacy_placeholder_app_key(key: &str) -> bool {
    let trimmed = key.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("feishu_web")
        || trimmed.eq_ignore_ascii_case("lark_web")
}

pub(crate) const fn default_app_key_for_region(_region: Region) -> &'static str {
    REAL_FEISHU_WEB_APP_KEY
}

pub(crate) const fn default_tea_app_id_for_region(region: Region) -> &'static str {
    match region {
        Region::Feishu | Region::Lark => "161471",
    }
}
