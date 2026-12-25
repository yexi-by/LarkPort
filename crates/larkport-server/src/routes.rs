use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::extract::multipart::{Multipart, MultipartRejection};
use axum::http::header::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE, HeaderName, SET_COOKIE,
};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use chrono::Utc;
use larkport_types::{
    AccountScopeQuery, AccountSummary, AccountsResponse, ChatDetail, ChatListQuery,
    ChatListResponse, ContactsQuery, ContactsResponse, CookieImportRequest, CreateP2pRequest,
    CreateP2pResponse, DeleteAccountQuery, DeleteReactionQuery, EventReplayQuery, ForwardRequest,
    ForwardResponse, HealthResponse, HistoryQuery, HistoryResponse, LarkPortError, MarkReadRequest,
    MediaDownloadQuery, MediaUploadKind, MediaUploadResponse, NormalizedMessage, OkResponse,
    QrLoginPollQuery, QrLoginPollResponse, QrLoginStartRequest, QrLoginStartResponse,
    RawRpcRequest, RawRpcResponse, ReactionRequest, RecallRequest, ReplayFormat, SearchQuery,
    SearchResponse, SendMessageRequest, SendMessageResponse, StatusResponse,
    UpdateUserAliasRequest, UpdateUserAliasResponse, UserProfileResponse, VERSION,
    WebSessionLoginRequest, WebSessionResponse,
};
use serde::Deserialize;

use crate::AppState;
use crate::auth::{
    WEB_SESSION_TTL_SECS, build_set_cookie_header, constant_time_eq, inspect_request_auth,
    is_https_request, issue_session_cookie_value,
};
use crate::error::{ApiJson, ApiPath, ApiQuery, ApiResult, AppError, map_multipart_rejection};

static X_LARKPORT_LATEST_SEQ_ID: HeaderName = HeaderName::from_static("x-larkport-latest-seq-id");

// ---------------------------------------------------------------------------
// A. 健康检查与系统状态
// ---------------------------------------------------------------------------

/// `GET /api/v1/health`（公开接口，无需鉴权）。
pub(crate) async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        ok: true,
        version: VERSION.to_owned(),
    })
}

/// `GET /api/v1/web/session`（查询当前浏览器 Web 会话认证状态）。
pub(crate) async fn web_session_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let auth = inspect_request_auth(&headers, &state.auth_token, Utc::now());
    let body = WebSessionResponse {
        authenticated: auth.is_some(),
        version: VERSION.to_owned(),
        expires_at: auth.flatten(),
    };
    let mut resp = Json(body).into_response();
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// `POST /api/v1/web/session`（校验单密钥并签发 `HttpOnly` 会话 Cookie）。
pub(crate) async fn web_session_login(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    ApiJson(req): ApiJson<WebSessionLoginRequest>,
) -> ApiResult<Response> {
    let expected = state.auth_token.as_bytes();
    let provided = req.token.trim();
    if expected.is_empty()
        || provided.is_empty()
        || !constant_time_eq(provided.as_bytes(), expected)
    {
        return Err(AppError::new(LarkPortError::Unauthorized(
            "访问令牌无效，请检查 LARKPORT_TOKEN 配置".to_owned(),
        )));
    }

    let now = Utc::now();
    let (cookie_val, expires_at) =
        issue_session_cookie_value(&state.auth_token, now).ok_or_else(|| {
            AppError::new(LarkPortError::Internal("签发 Web 会话令牌失败".to_owned()))
        })?;
    let secure = is_https_request(&headers, uri.scheme_str());
    let set_cookie = build_set_cookie_header(&cookie_val, WEB_SESSION_TTL_SECS, secure)
        .ok_or_else(|| {
            AppError::new(LarkPortError::Internal(
                "构造 Web 会话 Cookie 响应头失败".to_owned(),
            ))
        })?;

    let mut resp = Json(WebSessionResponse {
        authenticated: true,
        version: VERSION.to_owned(),
        expires_at: Some(expires_at),
    })
    .into_response();
    resp.headers_mut().insert(SET_COOKIE, set_cookie);
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// `DELETE /api/v1/web/session`（登出并清除 Web 会话 Cookie）。
pub(crate) async fn web_session_logout(headers: HeaderMap, uri: Uri) -> Response {
    let secure = is_https_request(&headers, uri.scheme_str());
    let mut resp = Json(OkResponse::ok()).into_response();
    if let Some(clear_cookie) = build_set_cookie_header("", 0, secure) {
        resp.headers_mut().insert(SET_COOKIE, clear_cookie);
    }
    resp.headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// `GET /api/v1/status`.
pub(crate) async fn status(State(state): State<AppState>) -> ApiResult<Json<StatusResponse>> {
    let resp = state.engine.status().await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// B. 账号管理与远程扫码登录
// ---------------------------------------------------------------------------

/// `GET /api/v1/accounts`.
pub(crate) async fn list_accounts(
    State(state): State<AppState>,
) -> ApiResult<Json<AccountsResponse>> {
    let accounts = state.engine.list_accounts().await?;
    Ok(Json(AccountsResponse { accounts }))
}

/// `POST /api/v1/accounts/{account_id}/qr-login/start`.
pub(crate) async fn start_qr_login(
    State(state): State<AppState>,
    ApiPath(account_id): ApiPath<String>,
    ApiJson(req): ApiJson<QrLoginStartRequest>,
) -> ApiResult<Json<QrLoginStartResponse>> {
    let resp = state.engine.start_qr_login(&account_id, req).await?;
    Ok(Json(resp))
}

/// `GET /api/v1/accounts/{account_id}/qr-login/{session_id}`.
pub(crate) async fn poll_qr_login(
    State(state): State<AppState>,
    ApiPath((account_id, session_id)): ApiPath<(String, String)>,
    ApiQuery(query): ApiQuery<QrLoginPollQuery>,
) -> ApiResult<Json<QrLoginPollResponse>> {
    let resp = state
        .engine
        .poll_qr_login(&account_id, &session_id, query.wait_sec)
        .await?;
    Ok(Json(resp))
}

/// `POST /api/v1/accounts/{account_id}/cookie-import`.
pub(crate) async fn import_cookie(
    State(state): State<AppState>,
    ApiPath(account_id): ApiPath<String>,
    ApiJson(req): ApiJson<CookieImportRequest>,
) -> ApiResult<Json<AccountSummary>> {
    let summary = state.engine.import_cookie(&account_id, req).await?;
    Ok(Json(summary))
}

/// `POST /api/v1/accounts/{account_id}/reconnect`.
pub(crate) async fn reconnect_account(
    State(state): State<AppState>,
    ApiPath(account_id): ApiPath<String>,
) -> ApiResult<Json<OkResponse>> {
    let _summary = state.engine.reconnect_account(&account_id).await?;
    Ok(Json(OkResponse::ok()))
}

/// `DELETE /api/v1/accounts/{account_id}`.
pub(crate) async fn delete_account(
    State(state): State<AppState>,
    ApiPath(account_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<DeleteAccountQuery>,
) -> ApiResult<Json<OkResponse>> {
    state
        .engine
        .delete_account(&account_id, query.purge_data)
        .await?;
    Ok(Json(OkResponse::ok()))
}

// ---------------------------------------------------------------------------
// C. 历史事件回放（JSON 与 NDJSON）
// ---------------------------------------------------------------------------

/// `GET /api/v1/events/replay`.
pub(crate) async fn replay_events(
    State(state): State<AppState>,
    ApiQuery(query): ApiQuery<EventReplayQuery>,
) -> ApiResult<Response> {
    let format = query.format.unwrap_or(ReplayFormat::Json);
    let resp = state.engine.replay_events(query).await?;

    match format {
        ReplayFormat::Json => Ok(Json(resp).into_response()),
        ReplayFormat::Ndjson => {
            let mut body = String::new();
            for event in &resp.events {
                let line = serde_json::to_string(event).map_err(|err| {
                    AppError::new(LarkPortError::Internal(format!(
                        "序列化回放事件失败: {err}"
                    )))
                })?;
                body.push_str(&line);
                body.push('\n');
            }

            let mut response = (StatusCode::OK, body).into_response();
            response.headers_mut().insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/x-ndjson"),
            );
            if let Ok(seq_header) = HeaderValue::from_str(&resp.latest_seq_id.to_string()) {
                response
                    .headers_mut()
                    .insert(X_LARKPORT_LATEST_SEQ_ID.clone(), seq_header);
            }
            Ok(response)
        }
    }
}

// ---------------------------------------------------------------------------
// D. 会话、历史消息、单条消息查询、搜索与单聊
// ---------------------------------------------------------------------------

/// `GET /api/v1/chats`.
pub(crate) async fn list_chats(
    State(state): State<AppState>,
    ApiQuery(query): ApiQuery<ChatListQuery>,
) -> ApiResult<Json<ChatListResponse>> {
    let resp = state.engine.list_chats(query).await?;
    Ok(Json(resp))
}

/// `GET /api/v1/chats/{chat_id}`.
pub(crate) async fn get_chat(
    State(state): State<AppState>,
    ApiPath(chat_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<AccountScopeQuery>,
) -> ApiResult<Json<ChatDetail>> {
    let detail = state
        .engine
        .get_chat(query.account.as_deref(), &chat_id)
        .await?;
    Ok(Json(detail))
}

/// `GET /api/v1/chats/{chat_id}/messages`.
pub(crate) async fn get_chat_messages(
    State(state): State<AppState>,
    ApiPath(chat_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<HistoryQuery>,
) -> ApiResult<Json<HistoryResponse>> {
    let resp = state.engine.get_chat_messages(&chat_id, query).await?;
    Ok(Json(resp))
}

/// `GET /api/v1/messages/{msg_id}`.
pub(crate) async fn get_message(
    State(state): State<AppState>,
    ApiPath(msg_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<AccountScopeQuery>,
) -> ApiResult<Json<NormalizedMessage>> {
    let msg = state
        .engine
        .get_message(query.account.as_deref(), &msg_id)
        .await?;
    Ok(Json(msg))
}

/// `GET /api/v1/search`.
pub(crate) async fn search(
    State(state): State<AppState>,
    ApiQuery(query): ApiQuery<SearchQuery>,
) -> ApiResult<Json<SearchResponse>> {
    if query.q.trim().is_empty() {
        return Err(AppError::new(LarkPortError::InvalidArgument(
            "搜索查询参数 'q' 不能为空".to_owned(),
        )));
    }
    let resp = state.engine.search(query).await?;
    Ok(Json(resp))
}

/// `POST /api/v1/chats/p2p`.
pub(crate) async fn create_p2p(
    State(state): State<AppState>,
    ApiJson(req): ApiJson<CreateP2pRequest>,
) -> ApiResult<Json<CreateP2pResponse>> {
    let resp = state.engine.create_p2p(req).await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// E. 出站消息操作
// ---------------------------------------------------------------------------

/// `POST /api/v1/messages/send`.
pub(crate) async fn send_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    ApiJson(req): ApiJson<SendMessageRequest>,
) -> ApiResult<Json<SendMessageResponse>> {
    let idempotency_key = extract_idempotency_key(&headers)?;
    let resp = state
        .engine
        .send_message(req, idempotency_key.as_deref())
        .await?;
    Ok(Json(resp))
}

fn extract_idempotency_key(headers: &HeaderMap) -> ApiResult<Option<String>> {
    let Some(raw) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let text = raw.to_str().map_err(|_| {
        AppError::new(LarkPortError::InvalidArgument(
            "Idempotency-Key 请求头必须是有效的 UTF-8 编码".to_owned(),
        ))
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

/// `POST /api/v1/messages/{msg_id}/recall`.
pub(crate) async fn recall_message(
    State(state): State<AppState>,
    ApiPath(msg_id): ApiPath<String>,
    ApiJson(req): ApiJson<RecallRequest>,
) -> ApiResult<Json<OkResponse>> {
    state.engine.recall_message(&msg_id, req).await?;
    Ok(Json(OkResponse::ok()))
}

/// `POST /api/v1/messages/{msg_id}/reactions`.
pub(crate) async fn add_reaction(
    State(state): State<AppState>,
    ApiPath(msg_id): ApiPath<String>,
    ApiJson(req): ApiJson<ReactionRequest>,
) -> ApiResult<Json<OkResponse>> {
    state.engine.add_reaction(&msg_id, req).await?;
    Ok(Json(OkResponse::ok()))
}

/// `DELETE /api/v1/messages/{msg_id}/reactions/{reaction}`.
pub(crate) async fn remove_reaction(
    State(state): State<AppState>,
    ApiPath((msg_id, reaction)): ApiPath<(String, String)>,
    ApiQuery(query): ApiQuery<DeleteReactionQuery>,
) -> ApiResult<Json<OkResponse>> {
    state
        .engine
        .remove_reaction(&msg_id, &query.account_id, &reaction)
        .await?;
    Ok(Json(OkResponse::ok()))
}

/// `POST /api/v1/messages/forward`.
pub(crate) async fn forward_messages(
    State(state): State<AppState>,
    ApiJson(req): ApiJson<ForwardRequest>,
) -> ApiResult<Json<ForwardResponse>> {
    let resp = state.engine.forward_messages(req).await?;
    Ok(Json(resp))
}

/// `POST /api/v1/chats/{chat_id}/read`.
pub(crate) async fn mark_read(
    State(state): State<AppState>,
    ApiPath(chat_id): ApiPath<String>,
    ApiJson(req): ApiJson<MarkReadRequest>,
) -> ApiResult<Json<OkResponse>> {
    state.engine.mark_read(&chat_id, req).await?;
    Ok(Json(OkResponse::ok()))
}

// ---------------------------------------------------------------------------
// F. 媒体上传与下载
// ---------------------------------------------------------------------------

/// `POST /api/v1/media/upload` (`multipart/form-data`: `account_id`, `kind`, `file`).
pub(crate) async fn upload_media(
    State(state): State<AppState>,
    multipart: Result<Multipart, MultipartRejection>,
) -> ApiResult<Json<MediaUploadResponse>> {
    let mut multipart = multipart.map_err(map_multipart_rejection)?;

    let mut account_id: Option<String> = None;
    let mut kind: Option<MediaUploadKind> = None;
    let mut explicit_filename: Option<String> = None;
    let mut file_name: Option<String> = None;
    let mut file_mime: Option<String> = None;
    let mut file_bytes: Option<Bytes> = None;

    while let Some(field) = multipart.next_field().await.map_err(map_multipart_error)? {
        let field_name = field.name().unwrap_or_default().to_owned();
        match field_name.as_str() {
            "account_id" => {
                let text = field.text().await.map_err(map_multipart_error)?;
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    account_id = Some(trimmed.to_owned());
                }
            }
            "kind" => {
                let text = field.text().await.map_err(map_multipart_error)?;
                kind = Some(parse_upload_kind(&text)?);
            }
            "filename" => {
                let text = field.text().await.map_err(map_multipart_error)?;
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    explicit_filename = Some(trimmed.to_owned());
                }
            }
            "file" => {
                file_name = field
                    .file_name()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                file_mime = field
                    .content_type()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let data = field.bytes().await.map_err(map_multipart_error)?;
                if data.len() > state.options.max_upload_bytes {
                    return Err(AppError::payload_too_large(format!(
                        "上传文件大小超过上限（{} 字节）",
                        state.options.max_upload_bytes
                    )));
                }
                file_bytes = Some(data);
            }
            _ => {
                // 静默消耗未知字段，确保 multipart 解析流程平稳继续。
                let _ = field.bytes().await.map_err(map_multipart_error)?;
            }
        }
    }

    let account_id = account_id.ok_or_else(|| {
        AppError::new(LarkPortError::InvalidArgument(
            "缺少必填的 multipart 字段 'account_id'".to_owned(),
        ))
    })?;
    let kind = kind.ok_or_else(|| {
        AppError::new(LarkPortError::InvalidArgument(
            "缺少必填的 multipart 字段 'kind'".to_owned(),
        ))
    })?;
    let data = file_bytes.ok_or_else(|| {
        AppError::new(LarkPortError::InvalidArgument(
            "缺少必填的 multipart 字段 'file'".to_owned(),
        ))
    })?;

    let filename = file_name
        .or(explicit_filename)
        .unwrap_or_else(|| "upload.bin".to_owned());
    let mime = file_mime.unwrap_or_else(|| "application/octet-stream".to_owned());

    let resp = state
        .engine
        .upload_media(&account_id, kind, &filename, &mime, data)
        .await?;
    Ok(Json(resp))
}

fn parse_upload_kind(raw: &str) -> ApiResult<MediaUploadKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "image" => Ok(MediaUploadKind::Image),
        "file" => Ok(MediaUploadKind::File),
        other => Err(AppError::new(LarkPortError::InvalidArgument(format!(
            "无效的上传类型 '{other}'：仅支持 'image' 或 'file'"
        )))),
    }
}

fn map_multipart_error(err: axum::extract::multipart::MultipartError) -> AppError {
    if err.status() == StatusCode::PAYLOAD_TOO_LARGE {
        AppError::payload_too_large(err.body_text())
    } else {
        AppError::new(LarkPortError::InvalidArgument(err.body_text()))
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct DownloadMediaHttpQuery {
    #[serde(flatten)]
    base: MediaDownloadQuery,
    #[serde(default)]
    inline: bool,
}

/// `GET /api/v1/media/download`.
pub(crate) async fn download_media(
    State(state): State<AppState>,
    ApiQuery(query): ApiQuery<DownloadMediaHttpQuery>,
) -> ApiResult<Response> {
    let inline = query.inline;
    let media = state.engine.download_media(query.base).await?;
    let byte_len = media.bytes.len();

    let mut response = Response::new(Body::from(media.bytes));
    *response.status_mut() = StatusCode::OK;

    let content_type = HeaderValue::from_str(media.mime.trim())
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    response.headers_mut().insert(CONTENT_TYPE, content_type);

    if let Ok(len_val) = HeaderValue::from_str(&byte_len.to_string()) {
        response.headers_mut().insert(CONTENT_LENGTH, len_val);
    }

    if let Some(raw_filename) = media.filename.as_deref()
        && let Some(disposition) = format_content_disposition_with_mode(raw_filename, inline)
        && let Ok(val) = HeaderValue::from_str(&disposition)
    {
        response.headers_mut().insert(CONTENT_DISPOSITION, val);
    }

    Ok(response)
}

/// 构造符合 RFC 6266 / RFC 5987 规范的安全 `Content-Disposition` 响应头。
///
/// 去除路径分隔成分与控制字符，防止响应头注入。
#[cfg(test)]
pub(crate) fn format_content_disposition(raw_filename: &str) -> Option<String> {
    format_content_disposition_with_mode(raw_filename, false)
}

pub(crate) fn format_content_disposition_with_mode(
    raw_filename: &str,
    inline: bool,
) -> Option<String> {
    let disposition = if inline { "inline" } else { "attachment" };
    let basename = raw_filename
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw_filename);
    let clean: String = basename
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_owned();

    if clean.is_empty() {
        return None;
    }

    let is_simple_ascii = clean
        .chars()
        .all(|c| c.is_ascii() && !matches!(c, '"' | '\\'));

    if is_simple_ascii {
        return Some(format!("{disposition}; filename=\"{clean}\""));
    }

    let ascii_fallback: String = clean
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_ascii_control() && !matches!(c, '"' | '\\') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let fallback = if ascii_fallback.trim_matches('_').is_empty() {
        "download"
    } else {
        ascii_fallback.as_str()
    };

    let encoded = percent_encode_rfc5987(&clean);
    Some(format!(
        "{disposition}; filename=\"{fallback}\"; filename*=UTF-8''{encoded}"
    ))
}

fn percent_encode_rfc5987(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len() * 3);
    for &byte in input.as_bytes() {
        let is_attr_char = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            );
        if is_attr_char {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// G. 联系人、用户资料与备注管理
// ---------------------------------------------------------------------------

/// `GET /api/v1/contacts`.
pub(crate) async fn list_contacts(
    State(state): State<AppState>,
    ApiQuery(query): ApiQuery<ContactsQuery>,
) -> ApiResult<Json<ContactsResponse>> {
    let resp = state.engine.list_contacts(query).await?;
    Ok(Json(resp))
}

/// `GET /api/v1/users/{user_id}/profile`.
pub(crate) async fn get_user_profile(
    State(state): State<AppState>,
    ApiPath(user_id): ApiPath<String>,
    ApiQuery(query): ApiQuery<AccountScopeQuery>,
) -> ApiResult<Json<UserProfileResponse>> {
    let resp = state
        .engine
        .get_user_profile(query.account.as_deref(), &user_id)
        .await?;
    Ok(Json(resp))
}

/// `PUT /api/v1/users/{user_id}/alias`.
pub(crate) async fn set_user_alias(
    State(state): State<AppState>,
    ApiPath(user_id): ApiPath<String>,
    ApiJson(req): ApiJson<UpdateUserAliasRequest>,
) -> ApiResult<Json<UpdateUserAliasResponse>> {
    if req.account_id.trim().is_empty() {
        return Err(AppError::new(LarkPortError::InvalidArgument(
            "account_id 不能为空".to_owned(),
        )));
    }
    let resp = state.engine.set_user_alias(&user_id, req).await?;
    Ok(Json(resp))
}

// ---------------------------------------------------------------------------
// H. 动态原始 RPC 逃生通道
// ---------------------------------------------------------------------------

/// `POST /api/v1/raw/rpc`.
pub(crate) async fn raw_rpc(
    State(state): State<AppState>,
    ApiJson(req): ApiJson<RawRpcRequest>,
) -> ApiResult<Json<RawRpcResponse>> {
    if req.account_id.trim().is_empty() {
        return Err(AppError::new(LarkPortError::InvalidArgument(
            "account_id 不能为空".to_owned(),
        )));
    }
    if req.command.trim().is_empty() {
        return Err(AppError::new(LarkPortError::InvalidArgument(
            "command 不能为空".to_owned(),
        )));
    }
    let resp = state.engine.raw_rpc(req).await?;
    Ok(Json(resp))
}

#[cfg(test)]
mod tests {
    use super::format_content_disposition;

    #[test]
    fn content_disposition_ascii_and_utf8_escaping() {
        assert_eq!(
            format_content_disposition("report-2026.pdf").as_deref(),
            Some("attachment; filename=\"report-2026.pdf\"")
        );
        assert_eq!(
            format_content_disposition("/tmp/dir/../../secret.log").as_deref(),
            Some("attachment; filename=\"secret.log\"")
        );
        assert_eq!(
            format_content_disposition("evil\r\nX-Injected: yes.txt").as_deref(),
            Some("attachment; filename=\"evilX-Injected: yes.txt\"")
        );

        let zh = format_content_disposition("测试报告.pdf").unwrap();
        assert!(zh.starts_with("attachment; filename=\""));
        assert!(zh.contains("filename*=UTF-8''"));
        assert!(zh.ends_with(".pdf"));
        assert!(format_content_disposition("   \r\n ").is_none());
    }
}
