use std::time::Duration;

use larkport_types::{
    AccountScopeQuery, AccountSummary, AccountsResponse, ChatListQuery, ChatListResponse,
    CookieImportRequest, CreateP2pRequest, CreateP2pResponse, DeleteAccountQuery,
    DeleteReactionQuery, EventReplayQuery, EventStreamQuery, ForwardRequest, ForwardResponse,
    HealthResponse, HistoryQuery, HistoryResponse, MarkReadRequest, MediaDownloadQuery,
    MediaUploadKind, MediaUploadResponse, NormalizedMessage, OkResponse, QrLoginPollQuery,
    QrLoginPollResponse, QrLoginStartRequest, QrLoginStartResponse, RawRpcRequest, RawRpcResponse,
    ReactionRequest, RecallRequest, SearchQuery, SearchResponse, SendMessageRequest,
    SendMessageResponse, StatusResponse,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE};
use reqwest::multipart::{Form, Part};
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;
use uuid::Uuid;

use crate::error::{CliError, CliResult};

/// Header name for write operation idempotency keys.
pub const HEADER_IDEMPOTENCY_KEY: &str = "Idempotency-Key";
/// Standard SSE resume header name.
pub const HEADER_LAST_EVENT_ID: &str = "Last-Event-ID";

/// Thin HTTP/SSE client communicating with `larkport serve` over API v1.
#[derive(Debug, Clone)]
pub struct LarkPortClient {
    base_url: Url,
    token: String,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    timeout: Duration,
}

impl LarkPortClient {
    /// Creates a new client targeting `base_url` with optional Bearer `token` and request timeout.
    pub fn new(base_url: &str, token: impl Into<String>, timeout_sec: u64) -> CliResult<Self> {
        let trimmed = base_url.trim();
        if trimmed.is_empty() {
            return Err(CliError::invalid_arg("server URL must not be empty"));
        }
        let parsed = Url::parse(trimmed).map_err(|err| {
            CliError::invalid_arg(format!("invalid server URL '{trimmed}': {err}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(CliError::invalid_arg(format!(
                "unsupported server URL scheme '{}' (expected http or https)",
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
                CliError::business("INTERNAL_ERROR", format!("failed to build HTTP client: {err}"), false)
            })?;

        // Streaming client intentionally omits a total request timeout so SSE streams and large
        // downloads can run indefinitely while per-chunk stall watchdogs enforce liveness.
        let stream_http = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .map_err(|err| {
                CliError::business("INTERNAL_ERROR", format!("failed to build SSE HTTP client: {err}"), false)
            })?;

        Ok(Self {
            base_url: parsed,
            token: token.into(),
            http,
            stream_http,
            timeout,
        })
    }

    /// Builds an API v1 endpoint URL with percent-encoded path segments.
    pub fn endpoint(&self, segments: &[&str]) -> CliResult<Url> {
        let mut url = self.base_url.clone();
        {
            let mut segs = url.path_segments_mut().map_err(|()| {
                CliError::invalid_arg(format!("server URL '{}' cannot be a base URL", self.base_url))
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

    async fn parse_json_response<T: DeserializeOwned>(&self, resp: reqwest::Response) -> CliResult<T> {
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
                format!("failed to decode server JSON response: {err}"),
                false,
            )
        })
    }

    async fn ensure_success_response(&self, resp: reqwest::Response) -> CliResult<reqwest::Response> {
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

    /// Public `GET /api/v1/health` (never sends Bearer token).
    pub async fn health(&self) -> CliResult<HealthResponse> {
        self.get_json::<(), _>(&["health"], None, false).await
    }

    /// `GET /api/v1/status`
    pub async fn status(&self) -> CliResult<StatusResponse> {
        self.get_json::<(), _>(&["status"], None, true).await
    }

    /// `GET /api/v1/accounts`
    pub async fn list_accounts(&self) -> CliResult<AccountsResponse> {
        self.get_json::<(), _>(&["accounts"], None, true).await
    }

    /// `POST /api/v1/accounts/{account_id}/qr-login/start`
    pub async fn start_qr_login(
        &self,
        account_id: &str,
        req: &QrLoginStartRequest,
    ) -> CliResult<QrLoginStartResponse> {
        self.post_json(&["accounts", account_id, "qr-login", "start"], req, None)
            .await
    }

    /// `GET /api/v1/accounts/{account_id}/qr-login/{session_id}?wait_sec=...`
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

    /// `POST /api/v1/accounts/{account_id}/cookie-import`
    pub async fn import_cookie(
        &self,
        account_id: &str,
        req: &CookieImportRequest,
    ) -> CliResult<AccountSummary> {
        self.post_json(&["accounts", account_id, "cookie-import"], req, None)
            .await
    }

    /// `POST /api/v1/accounts/{account_id}/reconnect`
    pub async fn reconnect_account(&self, account_id: &str) -> CliResult<serde_json::Value> {
        let url = self.endpoint(&["accounts", account_id, "reconnect"])?;
        let resp = self
            .apply_auth(self.http.post(url))
            .send()
            .await
            .map_err(|err| CliError::from_reqwest(&err))?;
        self.parse_json_response(resp).await
    }

    /// `DELETE /api/v1/accounts/{account_id}?purge_data=...`
    pub async fn delete_account(&self, account_id: &str, purge_data: bool) -> CliResult<OkResponse> {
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

    /// Opens the SSE event stream at `GET /api/v1/events/stream`.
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

    /// Opens the replay endpoint at `GET /api/v1/events/replay` for streaming NDJSON or JSON.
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

    /// `GET /api/v1/chats`
    pub async fn list_chats(&self, query: &ChatListQuery) -> CliResult<ChatListResponse> {
        self.get_json(&["chats"], Some(query), true).await
    }

    /// `GET /api/v1/chats/{chat_id}/messages`
    pub async fn history(&self, chat_id: &str, query: &HistoryQuery) -> CliResult<HistoryResponse> {
        self.get_json(&["chats", chat_id, "messages"], Some(query), true)
            .await
    }

    /// `GET /api/v1/messages/{msg_id}`
    pub async fn get_message(
        &self,
        msg_id: &str,
        account: Option<String>,
    ) -> CliResult<NormalizedMessage> {
        let query = AccountScopeQuery { account };
        self.get_json(&["messages", msg_id], Some(&query), true)
            .await
    }

    /// `GET /api/v1/search`
    pub async fn search(&self, query: &SearchQuery) -> CliResult<SearchResponse> {
        self.get_json(&["search"], Some(query), true).await
    }

    /// `POST /api/v1/chats/p2p`
    pub async fn create_p2p(&self, req: &CreateP2pRequest) -> CliResult<CreateP2pResponse> {
        self.post_json(&["chats", "p2p"], req, None).await
    }

    /// `POST /api/v1/messages/send` with generated UUID `Idempotency-Key`.
    pub async fn send_message(&self, req: &SendMessageRequest) -> CliResult<SendMessageResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", "send"], req, Some(&key)).await
    }

    /// `POST /api/v1/messages/{msg_id}/recall`
    pub async fn recall_message(&self, msg_id: &str, req: &RecallRequest) -> CliResult<OkResponse> {
        self.post_json(&["messages", msg_id, "recall"], req, None)
            .await
    }

    /// `POST /api/v1/messages/{msg_id}/reactions`
    pub async fn add_reaction(&self, msg_id: &str, req: &ReactionRequest) -> CliResult<OkResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", msg_id, "reactions"], req, Some(&key))
            .await
    }

    /// `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}?account_id=...`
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

    /// `POST /api/v1/messages/forward` with generated UUID `Idempotency-Key`.
    pub async fn forward_messages(&self, req: &ForwardRequest) -> CliResult<ForwardResponse> {
        let key = Uuid::new_v4().to_string();
        self.post_json(&["messages", "forward"], req, Some(&key))
            .await
    }

    /// `POST /api/v1/chats/{chat_id}/read`
    pub async fn mark_read(&self, chat_id: &str, req: &MarkReadRequest) -> CliResult<OkResponse> {
        self.post_json(&["chats", chat_id, "read"], req, None).await
    }

    /// `POST /api/v1/media/upload` (`multipart/form-data`: `account_id`, `kind`, `file`).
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
            .map_err(|err| CliError::invalid_arg(format!("invalid MIME type '{mime}': {err}")))?;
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

    /// Opens `GET /api/v1/media/download` and returns the validated streaming response + metadata.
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

    /// `POST /api/v1/raw/rpc`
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

/// Decodes an RFC 5987 extended parameter value (`charset'lang'percent-encoded-bytes`),
/// supporting UTF-8 charsets (e.g. `UTF-8''%E6%B5%8B%E8%AF%95.pdf`).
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
        // Falls back to ASCII filename= if filename*= is malformed.
        assert_eq!(
            parse_content_disposition_filename(
                r#"attachment; filename="safe.pdf"; filename*=UTF-8''%ZZ"#
            )
            .as_deref(),
            Some("safe.pdf")
        );
    }
}
