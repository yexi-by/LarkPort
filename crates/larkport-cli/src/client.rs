use std::time::Duration;

use larkport_types::{
    AccountScopeQuery, AccountSummary, AccountsResponse, ChatListQuery, ChatListResponse,
    ContactsQuery, ContactsResponse, CookieImportRequest, CreateP2pRequest, CreateP2pResponse,
    DeleteAccountQuery, DeleteReactionQuery, EventReplayQuery, EventStreamQuery, ForwardRequest,
    ForwardResponse, HealthResponse, HistoryQuery, HistoryResponse, MarkReadRequest,
    MediaDownloadQuery, MediaUploadKind, MediaUploadResponse, NormalizedMessage, OkResponse,
    QrLoginPollQuery, QrLoginPollResponse, QrLoginStartRequest, QrLoginStartResponse,
    RawRpcRequest, RawRpcResponse, ReactionRequest, RecallRequest, SearchQuery, SearchResponse,
    SendMessageRequest, SendMessageResponse, StatusResponse, UpdateUserAliasRequest,
    UpdateUserAliasResponse, UserProfileResponse,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE};
use reqwest::multipart::{Form, Part};
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;
use uuid::Uuid;

use crate::error::{CliError, CliResult};

/// 写操作幂等键使用的请求头名称。
pub const HEADER_IDEMPOTENCY_KEY: &str = "Idempotency-Key";
/// 标准 SSE 断点续传请求头名称。
pub const HEADER_LAST_EVENT_ID: &str = "Last-Event-ID";

/// 通过 API v1 与 `larkport serve` 通信的轻量 HTTP / SSE 客户端。
#[derive(Debug, Clone)]
pub struct LarkPortClient {
    base_url: Url,
    token: String,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    timeout: Duration,
}

impl LarkPortClient {
    /// 创建一个指向 `base_url`、携带可选 Bearer `token` 与超时设置的客户端。
    pub fn new(base_url: &str, token: impl Into<String>, timeout_sec: u64) -> CliResult<Self> {
        let trimmed = base_url.trim();
        if trimmed.is_empty() {
            return Err(CliError::invalid_arg("服务端 URL 不能为空"));
        }
        let parsed = Url::parse(trimmed)
            .map_err(|err| CliError::invalid_arg(format!("无效的服务端 URL '{trimmed}'：{err}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(CliError::invalid_arg(format!(
                "不支持的服务端 URL 协议 '{}'（仅支持 http 或 https）",
                parsed.scheme()
            )));
        }

        let timeout = Duration::from_secs(timeout_sec.max(1));
        let connect_timeout = Duration::from_secs(timeout_sec.clamp(1, 15));

        let http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .timeout(timeout)
            .build()
            .map_err(|err| {
                CliError::business(
                    "INTERNAL_ERROR",
                    format!("构建 HTTP 客户端失败：{err}"),
                    false,
                )
            })?;

        // 流式客户端不设置总请求超时，以便 SSE 长连接与大文件下载可持续运行；
        // 连接存活性由分块读取阶段的心跳停滞看门狗负责保障。
        let stream_http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .map_err(|err| {
                CliError::business(
                    "INTERNAL_ERROR",
                    format!("构建 SSE HTTP 客户端失败：{err}"),
                    false,
                )
            })?;

        Ok(Self {
            base_url: parsed,
            token: token.into(),
            http,
            stream_http,
            timeout,
        })
    }

    /// 构造带百分号转义路径段的 API v1 接口 URL。
    pub fn endpoint(&self, segments: &[&str]) -> CliResult<Url> {
        let mut url = self.base_url.clone();
        {
            let mut segs = url.path_segments_mut().map_err(|()| {
                CliError::invalid_arg(format!(
                    "服务端 URL '{}' 不能作为基础地址使用",
                    self.base_url
                ))
            })?;
            segs.pop_if_empty();
            segs.push("api");
            segs.push("v1");
            for seg in segments {
                segs.push(seg);
            }
        }
        Ok(url)
    }

    fn apply_auth(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.token.trim().is_empty() {
            builder
        } else {
            builder.header(AUTHORIZATION, format!("Bearer {}", self.token.trim()))
        }
    }

    async fn parse_json_response<T: DeserializeOwned>(
        &self,
        resp: reqwest::Response,
    ) -> CliResult<T> {
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;

        if !status.is_success() {
            return Err(CliError::from_http_response(status, &body));
        }

        serde_json::from_str(&body).map_err(|err| {
            CliError::business(
                "UPSTREAM_ERROR",
                format!("解析服务端 JSON 响应失败：{err}"),
                false,
            )
        })
    }

    async fn ensure_success_response(
        &self,
        resp: reqwest::Response,
    ) -> CliResult<reqwest::Response> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let body = resp
            .text()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        Err(CliError::from_http_response(status, &body))
    }

    async fn get_json<Q, T>(&self, segments: &[&str], query: Option<&Q>, auth: bool) -> CliResult<T>
    where
        Q: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        let url = self.endpoint(segments)?;
        let mut req = self.http.get(url);
        if auth {
            req = self.apply_auth(req);
        }
        if let Some(q) = query {
            req = req.query(q);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    async fn post_json<B, T>(
        &self,
        segments: &[&str],
        body: &B,
        idempotency_key: Option<&str>,
    ) -> CliResult<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        let url = self.endpoint(segments)?;
        let mut req = self.apply_auth(self.http.post(url)).json(body);
        if let Some(key) = idempotency_key {
            req = req.header(HEADER_IDEMPOTENCY_KEY, key);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    async fn put_json<B, T>(&self, segments: &[&str], body: &B) -> CliResult<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        let url = self.endpoint(segments)?;
        let resp = self
            .apply_auth(self.http.put(url))
            .json(body)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 公开健康检查接口 `GET /api/v1/health`（不携带 Bearer 令牌）。
    pub async fn health(&self) -> CliResult<HealthResponse> {
        self.get_json::<(), _>(&["health"], None, false).await
    }

    /// 调用 `GET /api/v1/status` 获取服务端运行状态与账号摘要。
    pub async fn status(&self) -> CliResult<StatusResponse> {
        self.get_json::<(), _>(&["status"], None, true).await
    }

    /// 调用 `GET /api/v1/accounts` 列出全部已注册账号。
    pub async fn list_accounts(&self) -> CliResult<AccountsResponse> {
        self.get_json::<(), _>(&["accounts"], None, true).await
    }

    /// 调用 `POST /api/v1/accounts/{account_id}/qr-login/start` 发起二维码登录。
    pub async fn start_qr_login(
        &self,
        account_id: &str,
        req: &QrLoginStartRequest,
    ) -> CliResult<QrLoginStartResponse> {
        self.post_json(&["accounts", account_id, "qr-login", "start"], req, None)
            .await
    }

    /// 调用 `GET /api/v1/accounts/{account_id}/qr-login/{session_id}?wait_sec=...` 长轮询扫码状态。
    pub async fn poll_qr_login(
        &self,
        account_id: &str,
        session_id: &str,
        wait_sec: u64,
    ) -> CliResult<QrLoginPollResponse> {
        let url = self.endpoint(&["accounts", account_id, "qr-login", session_id])?;
        let query = QrLoginPollQuery {
            wait_sec: Some(wait_sec),
        };
        let poll_timeout = self
            .timeout
            .max(Duration::from_secs(wait_sec.saturating_add(15)));

        let resp = self
            .apply_auth(self.stream_http.get(url))
            .query(&query)
            .timeout(poll_timeout)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 调用 `POST /api/v1/accounts/{account_id}/cookie-import` 导入浏览器 Cookie 登录。
    pub async fn import_cookie(
        &self,
        account_id: &str,
        req: &CookieImportRequest,
    ) -> CliResult<AccountSummary> {
        self.post_json(&["accounts", account_id, "cookie-import"], req, None)
            .await
    }

    /// 调用 `POST /api/v1/accounts/{account_id}/reconnect` 触发指定账号重连。
    pub async fn reconnect_account(&self, account_id: &str) -> CliResult<serde_json::Value> {
        let url = self.endpoint(&["accounts", account_id, "reconnect"])?;
        let resp = self
            .apply_auth(self.http.post(url))
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 调用 `DELETE /api/v1/accounts/{account_id}?purge_data=...` 移除指定账号。
    pub async fn delete_account(
        &self,
        account_id: &str,
        purge_data: bool,
    ) -> CliResult<OkResponse> {
        let url = self.endpoint(&["accounts", account_id])?;
        let query = DeleteAccountQuery { purge_data };
        let resp = self
            .apply_auth(self.http.delete(url))
            .query(&query)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 打开 SSE 实时事件流接口 `GET /api/v1/events/stream`。
    pub async fn open_event_stream(
        &self,
        query: &EventStreamQuery,
        last_event_id: Option<u64>,
    ) -> CliResult<reqwest::Response> {
        let url = self.endpoint(&["events", "stream"])?;
        let mut req = self
            .apply_auth(self.stream_http.get(url))
            .header(ACCEPT, "text/event-stream")
            .header(CACHE_CONTROL, "no-cache")
            .query(query);
        if let Some(seq) = last_event_id {
            req = req.header(HEADER_LAST_EVENT_ID, seq.to_string());
        }
        let resp = req
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.ensure_success_response(resp).await
    }

    /// 打开历史事件回放接口 `GET /api/v1/events/replay`（支持流式 NDJSON 或 JSON）。
    pub async fn open_replay(&self, query: &EventReplayQuery) -> CliResult<reqwest::Response> {
        let url = self.endpoint(&["events", "replay"])?;
        let resp = self
            .apply_auth(self.stream_http.get(url))
            .query(query)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.ensure_success_response(resp).await
    }

    /// 调用 `GET /api/v1/chats` 获取会话列表。
    pub async fn list_chats(&self, query: &ChatListQuery) -> CliResult<ChatListResponse> {
        self.get_json(&["chats"], Some(query), true).await
    }

    /// 调用 `GET /api/v1/chats/{chat_id}/messages` 拉取会话历史消息。
    pub async fn history(&self, chat_id: &str, query: &HistoryQuery) -> CliResult<HistoryResponse> {
        self.get_json(&["chats", chat_id, "messages"], Some(query), true)
            .await
    }

    /// 调用 `GET /api/v1/messages/{msg_id}` 查询单条消息详情。
    pub async fn get_message(
        &self,
        msg_id: &str,
        account: Option<String>,
    ) -> CliResult<NormalizedMessage> {
        let query = AccountScopeQuery { account };
        self.get_json(&["messages", msg_id], Some(&query), true)
            .await
    }

    /// 调用 `GET /api/v1/search` 搜索用户、会话与消息。
    pub async fn search(&self, query: &SearchQuery) -> CliResult<SearchResponse> {
        self.get_json(&["search"], Some(query), true).await
    }

    /// 调用 `POST /api/v1/chats/p2p` 创建或打开单聊会话。
    pub async fn create_p2p(&self, req: &CreateP2pRequest) -> CliResult<CreateP2pResponse> {
        self.post_json(&["chats", "p2p"], req, None).await
    }

    /// 调用 `POST /api/v1/messages/send` 并自动生成 UUID `Idempotency-Key` 请求头。
    pub async fn send_message(&self, req: &SendMessageRequest) -> CliResult<SendMessageResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", "send"], req, Some(&key)).await
    }

    /// 调用 `POST /api/v1/messages/{msg_id}/recall` 撤回指定消息。
    pub async fn recall_message(&self, msg_id: &str, req: &RecallRequest) -> CliResult<OkResponse> {
        self.post_json(&["messages", msg_id, "recall"], req, None)
            .await
    }

    /// 调用 `POST /api/v1/messages/{msg_id}/reactions` 为消息添加表情回应。
    pub async fn add_reaction(&self, msg_id: &str, req: &ReactionRequest) -> CliResult<OkResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", msg_id, "reactions"], req, Some(&key))
            .await
    }

    /// 调用 `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}?account_id=...` 移除表情回应。
    pub async fn remove_reaction(
        &self,
        msg_id: &str,
        reaction: &str,
        account_id: &str,
    ) -> CliResult<OkResponse> {
        let url = self.endpoint(&["messages", msg_id, "reactions", reaction])?;
        let query = DeleteReactionQuery {
            account_id: account_id.to_owned(),
        };
        let resp = self
            .apply_auth(self.http.delete(url))
            .query(&query)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 调用 `POST /api/v1/messages/forward` 并自动生成 UUID `Idempotency-Key` 请求头。
    pub async fn forward_messages(&self, req: &ForwardRequest) -> CliResult<ForwardResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", "forward"], req, Some(&key))
            .await
    }

    /// 调用 `POST /api/v1/chats/{chat_id}/read` 标记会话消息为已读。
    pub async fn mark_read(&self, chat_id: &str, req: &MarkReadRequest) -> CliResult<OkResponse> {
        self.post_json(&["chats", chat_id, "read"], req, None).await
    }

    /// 调用 `POST /api/v1/media/upload` 上传图片或文件（`multipart/form-data`：`account_id`、`kind`、`file`）。
    pub async fn upload_media(
        &self,
        account_id: &str,
        kind: MediaUploadKind,
        filename: String,
        mime: &str,
        bytes: Vec<u8>,
    ) -> CliResult<MediaUploadResponse> {
        let url = self.endpoint(&["media", "upload"])?;
        let kind_str = match kind {
            MediaUploadKind::Image => "image",
            MediaUploadKind::File => "file",
        };
        let part = Part::bytes(bytes)
            .file_name(filename)
            .mime_str(mime)
            .map_err(|err| CliError::invalid_arg(format!("无效的 MIME 类型 '{mime}'：{err}")))?;
        let form = Form::new()
            .text("account_id", account_id.to_owned())
            .text("kind", kind_str.to_owned())
            .part("file", part);

        let resp = self
            .apply_auth(self.stream_http.post(url))
            .multipart(form)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// 打开 `GET /api/v1/media/download`，返回已校验成功状态的流式响应及媒体元数据。
    pub async fn open_media_download(
        &self,
        query: &MediaDownloadQuery,
    ) -> CliResult<(reqwest::Response, String, Option<String>)> {
        let url = self.endpoint(&["media", "download"])?;
        let resp = self
            .apply_auth(self.stream_http.get(url))
            .query(query)
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        let resp = self.ensure_success_response(resp).await?;

        let mime = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(';').next().unwrap_or(s).trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "application/octet-stream".to_owned());

        let filename = resp
            .headers()
            .get(CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_disposition_filename);

        Ok((resp, mime, filename))
    }

    /// 调用 `GET /api/v1/contacts` 拉取当前账号的外部联系人列表。
    pub async fn list_contacts(&self, query: &ContactsQuery) -> CliResult<ContactsResponse> {
        self.get_json(&["contacts"], Some(query), true).await
    }

    /// 调用 `GET /api/v1/users/{user_id}/profile` 拉取指定用户的完整资料页。
    pub async fn get_user_profile(
        &self,
        user_id: &str,
        account: Option<String>,
    ) -> CliResult<UserProfileResponse> {
        let query = AccountScopeQuery { account };
        self.get_json(&["users", user_id, "profile"], Some(&query), true)
            .await
    }

    /// 调用 `PUT /api/v1/users/{user_id}/alias` 设置或清空联系人备注名。
    pub async fn set_user_alias(
        &self,
        user_id: &str,
        req: &UpdateUserAliasRequest,
    ) -> CliResult<UpdateUserAliasResponse> {
        self.put_json(&["users", user_id, "alias"], req).await
    }

    /// 调用 `POST /api/v1/raw/rpc` 透传执行原始网关命令。
    pub async fn raw_rpc(&self, req: &RawRpcRequest) -> CliResult<RawRpcResponse> {
        self.post_json(&["raw", "rpc"], req, None).await
    }
}

fn parse_content_disposition_filename(header: &str) -> Option<String> {
    let mut fallback_filename: Option<String> = None;
    let mut ext_filename: Option<String> = None;

    for part in header.split(';') {
        let trimmed = part.trim();
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        let key = raw_key.trim().to_ascii_lowercase();
        let val = raw_val.trim();

        if key == "filename*" {
            let unquoted = val.trim_matches('"');
            if let Some(decoded) = decode_rfc5987_value(unquoted)
                && !decoded.is_empty()
            {
                ext_filename = Some(decoded);
            }
        } else if key == "filename" {
            let unquoted = val.trim_matches('"');
            if !unquoted.is_empty() {
                fallback_filename = Some(unquoted.to_owned());
            }
        }
    }

    ext_filename.or(fallback_filename)
}

/// 解析 RFC 5987 扩展参数值（`charset'lang'percent-encoded-bytes`），
/// 支持 UTF-8 字符集（例如 `UTF-8''%E6%B5%8B%E8%AF%95.pdf`）。
fn decode_rfc5987_value(raw: &str) -> Option<String> {
    let (charset, rest) = raw.split_once('\'')?;
    if !charset.eq_ignore_ascii_case("utf-8") && !charset.eq_ignore_ascii_case("utf8") {
        return None;
    }
    let (_lang, encoded) = rest.split_once('\'')?;
    let bytes = percent_decode(encoded)?;
    String::from_utf8(bytes).ok()
}

fn percent_decode(input: &str) -> Option<Vec<u8>> {
    let raw = input.as_bytes();
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' {
            if i + 2 >= raw.len() {
                return None;
            }
            let hi = hex_nibble(raw[i + 1])?;
            let lo = hex_nibble(raw[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    Some(out)
}

const fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_builds_clean_percent_encoded_urls() {
        let c1 = LarkPortClient::new("http://127.0.0.1:8787", "tok", 30).unwrap();
        assert_eq!(
            c1.endpoint(&["health"]).unwrap().as_str(),
            "http://127.0.0.1:8787/api/v1/health"
        );
        assert_eq!(
            c1.endpoint(&["messages", "m1", "reactions", "THUMBS UP/1"])
                .unwrap()
                .as_str(),
            "http://127.0.0.1:8787/api/v1/messages/m1/reactions/THUMBS%20UP%2F1"
        );

        let c2 = LarkPortClient::new("https://lark.example.com/subpath/", "tok", 30).unwrap();
        assert_eq!(
            c2.endpoint(&["events", "stream"]).unwrap().as_str(),
            "https://lark.example.com/subpath/api/v1/events/stream"
        );
    }

    #[test]
    fn parses_content_disposition_filename() {
        assert_eq!(
            parse_content_disposition_filename(r#"attachment; filename="report.pdf""#).as_deref(),
            Some("report.pdf")
        );
        assert_eq!(
            parse_content_disposition_filename("inline; filename=pic.png").as_deref(),
            Some("pic.png")
        );
        assert_eq!(
            parse_content_disposition_filename(
                r#"attachment; filename="____.pdf"; filename*=UTF-8''%E6%B5%8B%E8%AF%95%E6%8A%A5%E5%91%8A.pdf"#
            )
            .as_deref(),
            Some("测试报告.pdf")
        );
        assert_eq!(
            parse_content_disposition_filename(
                r#"attachment; filename*=utf-8'zh-CN'%E6%8A%A5%E5%91%8A%201.pdf; filename="fallback.pdf""#
            )
            .as_deref(),
            Some("报告 1.pdf")
        );
        // 当 filename*= 格式无效时，回退使用 ASCII 的 filename= 参数。
        assert_eq!(
            parse_content_disposition_filename(
                r#"attachment; filename="safe.pdf"; filename*=UTF-8''%ZZ"#
            )
            .as_deref(),
            Some("safe.pdf")
        );
    }
}
