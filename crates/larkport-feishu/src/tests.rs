use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use futures::{SinkExt as _, StreamExt as _};
use larkport_proto::{
    DynamicRegistry, UnwrappedWsFrame, frontier, im, unwrap_ws_frame,
    wrap_packet_frame_with_options,
};
use larkport_types::{
    AccountCredentials, AccountStatus, DeliveryMode, ErrorCode, FeishuAccountClient,
    FeishuClientFactory, InboundFeishuEvent, MediaUploadKind, QrLoginDriver, QrLoginPollOutcome,
    QrLoginStatus, Region, SearchScope, SendContent, SendMention, SendMessageRequest,
};
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::handshake::server::{Request as WsReq, Response as WsResp};

use crate::gateway::format_gateway_error_body;
use crate::ws::parse_handshake_ping_interval;
use crate::ws_proxy::{
    WsProxyKind, connect_ws_with_proxy, parse_ws_proxy_config, read_http_connect_response,
    resolve_env_ws_proxy_with,
};
use crate::{
    EndpointOverrides, FeishuConfig, FeishuGatewayFactory, FeishuQrLoginDriver, FeishuWebClient,
    SendRateLimiter, build_frontier_ws_url, compute_frontier_access_key, parse_cookie_header,
};

// ---------------------------------------------------------------------------
// 极简本地 HTTP/1.1 Mock 服务辅助工具（零额外依赖）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct MockHttpRequest {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

#[derive(Debug, Clone)]
struct MockHttpResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockHttpResponse {
    fn json(status: u16, val: &serde_json::Value) -> Self {
        Self {
            status,
            reason: status_reason(status),
            headers: vec![("Content-Type".to_owned(), "application/json".to_owned())],
            body: serde_json::to_vec(val).unwrap(),
        }
    }

    fn text(status: u16, content_type: &str, body: &str) -> Self {
        Self {
            status,
            reason: status_reason(status),
            headers: vec![("Content-Type".to_owned(), content_type.to_owned())],
            body: body.as_bytes().to_vec(),
        }
    }

    fn bytes(status: u16, content_type: &str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason: status_reason(status),
            headers: vec![("Content-Type".to_owned(), content_type.to_owned())],
            body,
        }
    }

    fn with_header(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.headers.push((k.into(), v.into()));
        self
    }
}

const fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        302 => "Found",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

async fn spawn_mock_http<F>(handler: F) -> String
where
    F: Fn(MockHttpRequest) -> MockHttpResponse + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let _ = handle_http_conn(stream, h).await;
            });
        }
    });

    format!("http://{addr}")
}

async fn handle_http_conn<F>(mut stream: TcpStream, handler: Arc<F>) -> std::io::Result<()>
where
    F: Fn(MockHttpRequest) -> MockHttpResponse + Send + Sync + 'static,
{
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut rl_parts = request_line.split_whitespace();
    let method = rl_parts.next().unwrap_or("GET").to_owned();
    let target = rl_parts.next().unwrap_or("/");
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_owned(), q.to_owned()),
        None => (target.to_owned(), String::new()),
    };

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    let mut body = buf[body_start..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);

    let req = MockHttpRequest {
        method,
        path,
        query,
        headers,
        body,
    };
    let resp = handler(req);

    let mut wire = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.reason,
        resp.body.len()
    );
    for (k, v) in resp.headers {
        wire.push_str(&format!("{k}: {v}\r\n"));
    }
    wire.push_str("\r\n");
    stream.write_all(wire.as_bytes()).await?;
    stream.write_all(&resp.body).await?;
    stream.flush().await?;
    Ok(())
}

fn sample_credentials(region: Region, session: &str) -> AccountCredentials {
    let mut cookies = BTreeMap::new();
    cookies.insert("session".to_owned(), session.to_owned());
    cookies.insert("passport_web_did".to_owned(), "dev-001".to_owned());
    cookies.insert("swp_csrf_token".to_owned(), "csrf-xyz".to_owned());
    AccountCredentials {
        region,
        user_id: "u_self".to_owned(),
        user_name: Some("Self User".to_owned()),
        session: session.to_owned(),
        device_id: "dev-001".to_owned(),
        csrf_token: Some("csrf-xyz".to_owned()),
        app_key: Some("app_k_test".to_owned()),
        tea_app_id: Some("161471".to_owned()),
        cookies,
        updated_at: Utc::now(),
    }
}

fn fast_feishu_config() -> FeishuConfig {
    FeishuConfig {
        backfill_interval_sec: 120,
        send_rate_limit_per_min: 0,
        send_jitter_ms: [0, 0],
        proxy_url: None,
        descriptor_path: None,
        cmd_map_path: None,
    }
}

/// 从 multipart/form-data 请求体中提取名为 `file` 的原始字节内容（供本地 mock 验证）。
fn extract_multipart_field(body: &[u8], content_type: &str, field_name: &str) -> Option<Vec<u8>> {
    let boundary = content_type
        .split(';')
        .find_map(|part| part.trim().strip_prefix("boundary="))?
        .trim_matches('"');
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();
    let mut start = 0;
    while let Some(pos) = body[start..]
        .windows(delim_bytes.len())
        .position(|w| w == delim_bytes)
    {
        let part_start = start + pos + delim_bytes.len();
        if body[part_start..].starts_with(b"--") {
            break;
        }
        let next_pos = body[part_start..]
            .windows(delim_bytes.len())
            .position(|w| w == delim_bytes)
            .map(|p| part_start + p)
            .unwrap_or(body.len());
        let part = &body[part_start..next_pos];
        if let Some(hdr_end) = part.windows(4).position(|w| w == b"\r\n\r\n") {
            let hdr_str = String::from_utf8_lossy(&part[..hdr_end]);
            let needle = format!("name=\"{field_name}\"");
            if hdr_str.contains(&needle) {
                let mut val = &part[hdr_end + 4..];
                if let Some(stripped) = val.strip_suffix(b"\r\n") {
                    val = stripped;
                }
                return Some(val.to_vec());
            }
        }
        start = next_pos;
    }
    None
}

// ---------------------------------------------------------------------------
// 1. Access key、Handshake-Options、LarkError 与 Cookie 解析器单元测试
// ---------------------------------------------------------------------------

#[test]
fn frontier_access_key_matches_base_socket_formula_and_helpers() {
    // MD5("2" + "app_k_test" + "dev-001" + "f8a69f1719916z")
    let key = compute_frontier_access_key("app_k_test", "dev-001");
    assert_eq!(key.len(), 32);

    let url = build_frontier_ws_url(
        "wss://msg-frontier.feishu.cn/ws/v2",
        "tkt-999",
        "app_k_test",
        "dev-001",
        "161471",
    )
    .unwrap();
    let pairs: HashMap<String, String> = url.query_pairs().into_owned().collect();
    assert_eq!(pairs.get("fpid").map(String::as_str), Some("2"));
    assert_eq!(pairs.get("aid").map(String::as_str), Some("1"));
    assert_eq!(pairs.get("device_id").map(String::as_str), Some("dev-001"));
    assert_eq!(pairs.get("access_key"), Some(&key));
    assert_eq!(pairs.get("ticket").map(String::as_str), Some("tkt-999"));
    assert_eq!(
        pairs.get("accept_encoding").map(String::as_str),
        Some("gzip")
    );
    assert_eq!(pairs.get("sdk_version").map(String::as_str), Some("8.9.0"));
    // 不应附带导致 400 的多余参数
    assert!(!pairs.contains_key("type"));

    assert_eq!(
        parse_handshake_ping_interval("ping-interval=25;"),
        Some(Duration::from_secs(25))
    );
    assert_eq!(parse_handshake_ping_interval("ping-interval=1;"), None);

    // 验证 errors.LarkError 解码
    let lark_err = frontier::LarkError {
        message: "command: 41 not found".to_owned(),
        code: 10003,
        request_id: "req-xyz".to_owned(),
        ..Default::default()
    };
    let formatted = format_gateway_error_body(&lark_err.encode_to_vec());
    assert!(formatted.contains("code=10003"));
    assert!(formatted.contains("command: 41 not found"));
    assert!(formatted.contains("req-xyz"));
}

#[test]
fn cookie_header_parsing_handles_prefixes_and_rejects_malformed() {
    let parsed =
        parse_cookie_header("Cookie: session=abc123; passport_web_did=did9; swp_csrf_token=tok")
            .unwrap();
    assert_eq!(parsed.get("session").map(String::as_str), Some("abc123"));
    assert_eq!(
        parsed.get("passport_web_did").map(String::as_str),
        Some("did9")
    );
    assert!(parse_cookie_header("").is_err());
    assert!(parse_cookie_header("invalid_no_equals").is_err());
}

// ---------------------------------------------------------------------------
// 2. 基于 Mock HTTP 服务的扫码登录状态机、跨跳重定向保 Cookie 与 Cookie 导入测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn qr_login_state_machine_redirect_cookie_preservation_and_cookie_import() {
    let poll_calls = Arc::new(AtomicUsize::new(0));
    let poll_calls_srv = Arc::clone(&poll_calls);

    let base_url = spawn_mock_http(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/accounts/qrlogin/init") => {
            assert_eq!(
                req.headers.get("x-device-info").map(String::as_str),
                Some("platform=websdk")
            );
            MockHttpResponse::json(
                200,
                &serde_json::json!({
                    "code": 0,
                    "data": {
                        "step_info": {
                            "token": "qr-tok-777",
                            "expires_in": 120
                        }
                    }
                }),
            )
            .with_header("x-flow-key", "flow-key-abc")
            .with_header("Set-Cookie", "qr_init=ok; Path=/")
        }

        ("POST", "/accounts/qrlogin/polling") => {
            let n = poll_calls_srv.fetch_add(1, Ordering::SeqCst);
            match n {
                0 => {
                    assert!(
                        req.headers
                            .get("cookie")
                            .is_some_and(|c| c.contains("qr_init=ok"))
                    );
                    MockHttpResponse::json(
                        200,
                        &serde_json::json!({"code": 0, "data": {"next_step": "qr_login_polling", "step_info": {"status": 1}}}),
                    )
                }
                1 => MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 0, "data": {"next_step": "qr_login_polling", "step_info": {"status": 2}}}),
                ),
                2 => MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 0, "data": {"next_step": "finish", "step_info": {"status": 0}}}),
                )
                .with_header("Set-Cookie", "session=sess-live-1; Path=/; HttpOnly")
                .with_header("Set-Cookie", "passport_web_did=did-live-9; Path=/")
                .with_header("Set-Cookie", "swp_csrf_token=csrf-live-8; Path=/"),
                3 => MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 0, "data": {"next_step": "qr_login_polling", "step_info": {"status": 5}}}),
                ),
                _ => MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 0, "data": {"next_step": "qr_login_polling", "step_info": {"status": 3}}}),
                ),
            }
        }

        ("GET", "/suite/passport/frontier_ticket/") => {
            let cookie = req.headers.get("cookie").cloned().unwrap_or_default();
            if cookie.contains("session=sess-live-1") || cookie.contains("session=imported-sess") {
                MockHttpResponse::json(200, &serde_json::json!({"ticket": "ticket-ok-1"}))
            } else {
                MockHttpResponse::json(401, &serde_json::json!({"code": 401, "msg": "unauthorized"}))
            }
        }

        ("GET", "/accounts/web/user") => MockHttpResponse::json(
            200,
            &serde_json::json!({
                "code": 0,
                "data": {
                    "user": {
                        "id": "701122334455",
                        "name": "测试用户"
                    }
                }
            }),
        ),

        // 模拟 www.feishu.cn/messenger/ -> /next/messenger/ 重定向，并校验重定向后仍携带 Cookie
        ("GET", "/messenger/") => MockHttpResponse::text(302, "text/plain", "")
            .with_header("Location", "/next/messenger/"),
        ("GET", "/next/messenger/") => {
            let cookie = req.headers.get("cookie").cloned().unwrap_or_default();
            assert!(
                cookie.contains("session="),
                "重定向后的 Messenger 请求必须保留 Cookie"
            );
            MockHttpResponse::text(
                200,
                "text/html",
                r#"<html><head><meta name="tea-app-id" content="161471"></head><script>window.__frontierConfig = {"appKey":"5f45da0e6c7a17dcba80494ef0ab9b21"};</script></html>"#,
            )
        }

        (m, other) => MockHttpResponse::text(404, "text/plain", &format!("unknown {m} {other}")),
    })
    .await;

    let driver = FeishuQrLoginDriver::new(&fast_feishu_config())
        .unwrap()
        .with_endpoints_override(
            Region::Feishu,
            EndpointOverrides::local_mock(&base_url, "ws://127.0.0.1:1/ws"),
        );

    let session = driver.start_qr_login(Region::Feishu).await.unwrap();
    assert_eq!(session.flow_key, "flow-key-abc");
    assert_eq!(session.token, "qr-tok-777");
    assert_eq!(session.expires_in, 120);

    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Waiting)
    );
    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Scanned)
    );

    let QrLoginPollOutcome::Confirmed(creds) = driver.poll_qr_login(&session).await.unwrap() else {
        panic!("预期返回 Confirmed 登录结果");
    };
    assert_eq!(creds.region, Region::Feishu);
    assert_eq!(creds.user_id, "701122334455");
    assert_eq!(creds.user_name.as_deref(), Some("测试用户"));
    assert_eq!(creds.session, "sess-live-1");
    assert_eq!(creds.device_id, "did-live-9");
    assert_eq!(creds.csrf_token.as_deref(), Some("csrf-live-8"));
    assert_eq!(
        creds.app_key.as_deref(),
        Some("5f45da0e6c7a17dcba80494ef0ab9b21")
    );
    assert_eq!(creds.tea_app_id.as_deref(), Some("161471"));

    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Expired)
    );
    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Canceled)
    );

    let imported = driver
        .import_cookie(
            Region::Feishu,
            "session=imported-sess; passport_web_did=did-imp; swp_csrf_token=csrf-imp",
        )
        .await
        .unwrap();
    assert_eq!(imported.user_id, "701122334455");
    assert_eq!(imported.session, "imported-sess");

    let missing_sess = driver.import_cookie(Region::Feishu, "foo=bar").await;
    assert_eq!(missing_sess.unwrap_err().code(), ErrorCode::InvalidArgument);

    let bad_sess = driver
        .import_cookie(Region::Feishu, "session=expired-sess")
        .await;
    assert_eq!(bad_sess.unwrap_err().code(), ErrorCode::AccountAuthExpired);
}

// ---------------------------------------------------------------------------
// 3. 登录态失效与瞬时上游异常的分类区分测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn frontier_ticket_distinguishes_auth_expired_vs_transient_errors() {
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_srv = Arc::clone(&mode);

    let base_url = spawn_mock_http(move |_req| match mode_srv.load(Ordering::SeqCst) {
        0 => MockHttpResponse::json(401, &serde_json::json!({"msg": "unauthorized"})),
        1 => MockHttpResponse::text(302, "text/plain", "")
            .with_header("Location", "https://accounts.feishu.cn/accounts/page/login"),
        2 => MockHttpResponse::json(
            200,
            &serde_json::json!({"code": 20001, "msg": "session expired"}),
        ),
        3 => MockHttpResponse::text(503, "text/plain", "service unavailable"),
        _ => MockHttpResponse::json(200, &serde_json::json!({"ticket": "ok-ticket"})),
    })
    .await;

    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "sess-1"),
        fast_feishu_config(),
        registry,
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &base_url,
        "ws://127.0.0.1:1/ws",
    ));

    mode.store(0, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    mode.store(1, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    mode.store(2, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    mode.store(3, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(err.is_retryable());

    mode.store(4, Ordering::SeqCst);
    let tkt = client.probe_ticket().await.unwrap();
    assert_eq!(tkt.ticket, "ok-ticket");
}

// ---------------------------------------------------------------------------
// 4. Frontier WebSocket 实时集成测试（旧 app_key 自愈、ticket.device_id 优先、
//    Gzip cmd=6、cmd=6000->12001、cmd=134->8、ACK、心跳与优雅退出）
// ---------------------------------------------------------------------------

#[tokio::test]
async fn frontier_ws_self_heals_app_key_prefers_ticket_did_and_dispatches_6_6000_134() {
    let http_base = spawn_mock_http(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/suite/passport/frontier_ticket/") => MockHttpResponse::json(
            200,
            &serde_json::json!({
                "ticket": "ws-tkt-42",
                "device_id": "ticket-did-777"
            }),
        ),
        ("GET", "/messenger/") => MockHttpResponse::text(
            200,
            "text/html",
            r#"<html><script>window.__frontierConfig = {"appKey":"healed_live_app_key"};</script></html>"#,
        ),
        ("POST", "/im/gateway/") => {
            let pkt = frontier::Packet::decode(req.body.as_slice()).unwrap();
            match pkt.cmd {
                // 由 cmd=6000 触发的 PullPacketsBySids（真实 cmd 12001）
                12001 => {
                    let pull_req =
                        im::PullPacketsBySidsRequest::decode(pkt.payload.as_slice()).unwrap();
                    assert_eq!(pull_req.sids, vec!["5001", "5002"]);

                    let mut messages = HashMap::new();
                    messages.insert(
                        "msg-deferred".to_owned(),
                        im::Message {
                            id: "msg-deferred".to_owned(),
                            message_type: im::MessageType::Text as i32,
                            from_id: "u_bob".to_owned(),
                            create_time_ms: 1_700_000_002_000,
                            content: im::TextContent {
                                text: "deferred card payload".to_owned(),
                                rich_text: None,
                            }
                            .encode_to_vec(),
                            channel_id: "chat-1".to_owned(),
                            position: 2,
                            ..Default::default()
                        },
                    );
                    let inner_push = im::PushMessagesRequest {
                        messages,
                        ..Default::default()
                    };
                    let inner_pkt = frontier::Packet {
                        sid: "5001".to_owned(),
                        cmd: 6,
                        payload: inner_push.encode_to_vec(),
                        ..Default::default()
                    };
                    let mut packets = HashMap::new();
                    packets.insert("5001".to_owned(), inner_pkt);
                    let resp_body = im::PullPacketsBySidsResponse { packets };
                    let resp_pkt = frontier::Packet {
                        cmd: 12001,
                        status: 200,
                        payload: resp_body.encode_to_vec(),
                        ..Default::default()
                    };
                    MockHttpResponse::bytes(
                        200,
                        "application/x-protobuf",
                        resp_pkt.encode_to_vec(),
                    )
                }
                // 由 cmd=134 缺失消息 ID 触发的 PullMessagesByIds（真实 cmd 8）
                8 => {
                    let pull_req =
                        im::PullMessagesByIdsRequest::decode(pkt.payload.as_slice()).unwrap();
                    assert_eq!(pull_req.message_ids, vec!["9001"]);
                    let mut messages = HashMap::new();
                    messages.insert(
                        "9001".to_owned(),
                        im::Message {
                            id: "9001".to_owned(),
                            message_type: im::MessageType::Text as i32,
                            from_id: "u_alice".to_owned(),
                            create_time_ms: 1_700_000_003_000,
                            content: im::TextContent {
                                text: "pulled missing forward #1".to_owned(),
                                rich_text: None,
                            }
                            .encode_to_vec(),
                            channel_id: "chat-1".to_owned(),
                            position: 3,
                            ..Default::default()
                        },
                    );
                    let resp_body = im::PullMessagesByIdsResponse { messages };
                    let resp_pkt = frontier::Packet {
                        cmd: 8,
                        status: 200,
                        payload: resp_body.encode_to_vec(),
                        ..Default::default()
                    };
                    MockHttpResponse::bytes(
                        200,
                        "application/x-protobuf",
                        resp_pkt.encode_to_vec(),
                    )
                }
                other => MockHttpResponse::text(400, "text/plain", &format!("unexpected cmd {other}")),
            }
        }
        (m, other) => MockHttpResponse::text(404, "text/plain", &format!("{m} {other}")),
    })
    .await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_url = format!("ws://{ws_addr}/ws/v2");

    let observed_acks = Arc::new(Mutex::new(Vec::<String>::new()));
    let observed_heartbeats = Arc::new(AtomicUsize::new(0));
    let observed_query = Arc::new(Mutex::new(String::new()));

    let acks_srv = Arc::clone(&observed_acks);
    let hb_srv = Arc::clone(&observed_heartbeats);
    let query_srv = Arc::clone(&observed_query);

    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_hdr_async(stream, |req: &WsReq, resp: WsResp| {
            let q = req.uri().query().unwrap_or("").to_owned();
            if let Ok(mut guard) = query_srv.try_lock() {
                *guard = q;
            }
            Ok(resp)
        })
        .await
        .unwrap();

        let (mut sink, mut rx) = ws.split();

        // 1. 下发带 sid="sid-push-1" 的 Gzip 压缩 cmd=6 PushMessages 帧
        let mut msgs = HashMap::new();
        msgs.insert(
            "msg-rt-1".to_owned(),
            im::Message {
                id: "msg-rt-1".to_owned(),
                message_type: im::MessageType::Text as i32,
                from_id: "u_alice".to_owned(),
                create_time_ms: 1_700_000_001_000,
                content: im::TextContent {
                    text: "hello realtime gzip".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                channel_id: "chat-1".to_owned(),
                position: 1,
                ..Default::default()
            },
        );
        let mut at_me_map = HashMap::new();
        at_me_map.insert("msg-rt-1".to_owned(), true);
        let push_pkt = frontier::Packet {
            sid: "sid-push-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6,
            payload: im::PushMessagesRequest {
                messages: msgs,
                messages_at_me: at_me_map,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let gz_frame = wrap_packet_frame_with_options(&push_pkt, 1, 0, 1, 1, true).unwrap();
        sink.send(WsMessage::Binary(Bytes::from(gz_frame.encode_to_vec())))
            .await
            .unwrap();

        // 2. 下发 cmd=6000 延迟 SID 推送（sid="5001" + compacted_sids=[5002]）
        let sid_pkt = frontier::Packet {
            sid: "5001".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6000,
            compacted_sids: vec![5002],
            ..Default::default()
        };
        let sid_frame = wrap_packet_frame_with_options(&sid_pkt, 2, 0, 1, 1, false).unwrap();
        sink.send(WsMessage::Binary(Bytes::from(sid_frame.encode_to_vec())))
            .await
            .unwrap();

        // 3. 下发 cmd=134 批量转发推送（9001 需补拉，9002 已内联）
        let fwd_req = im::PushBatchCopyMessages {
            message_ids: vec![9001, 9002],
            feed_card: Some(im::FeedCard {
                id: "chat-1".to_owned(),
                entity_type: 1,
                ..Default::default()
            }),
            last_message: Some(im::Message {
                id: "9002".to_owned(),
                message_type: im::MessageType::Text as i32,
                from_id: "u_alice".to_owned(),
                create_time_ms: 1_700_000_004_000,
                content: im::TextContent {
                    text: "inline forward #2".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                channel_id: "chat-1".to_owned(),
                position: 4,
                ..Default::default()
            }),
        };
        let fwd_pkt = frontier::Packet {
            sid: "sid-fwd-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 134,
            payload: fwd_req.encode_to_vec(),
            ..Default::default()
        };
        let fwd_frame = wrap_packet_frame_with_options(&fwd_pkt, 3, 0, 1, 1, true).unwrap();
        sink.send(WsMessage::Binary(Bytes::from(fwd_frame.encode_to_vec())))
            .await
            .unwrap();

        while let Some(Ok(msg)) = rx.next().await {
            if let WsMessage::Binary(bytes) = msg
                && let Ok(UnwrappedWsFrame::Packet { packet, .. }) = unwrap_ws_frame(&bytes)
            {
                if packet.cmd == 1 {
                    acks_srv.lock().await.push(packet.sid);
                } else if packet.cmd == 4 {
                    hb_srv.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    });

    // 故意使用旧版占位 app_key="feishu_web"，验证自愈逻辑与 ticket.device_id 优先级
    let mut legacy_creds = sample_credentials(Region::Feishu, "s1");
    legacy_creds.app_key = Some("feishu_web".to_owned());

    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let factory = FeishuGatewayFactory::new(fast_feishu_config(), registry)
        .unwrap()
        .with_endpoints_override(
            Region::Feishu,
            EndpointOverrides::local_mock(&http_base, &ws_url),
        )
        .with_heartbeat_interval(Duration::from_millis(50));

    let client = factory
        .create_client("work".to_owned(), legacy_creds)
        .unwrap();

    let (tx, mut rx) = mpsc::channel(32);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let run_handle = tokio::spawn(async move { client.connect_and_run(tx, shutdown_rx).await });

    let mut received_msg_ids = Vec::new();
    let mut saw_running = false;
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    while received_msg_ids.len() < 4 {
        tokio::select! {
            _ = &mut deadline => panic!("等待 WebSocket 消息超时，已收到：{received_msg_ids:?}"),
            evt = rx.recv() => {
                match evt.expect("事件通道提前关闭") {
                    InboundFeishuEvent::StatusChanged { status: AccountStatus::Running, .. } => {
                        saw_running = true;
                    }
                    InboundFeishuEvent::Messages { messages, mode } => {
                        assert_eq!(mode, DeliveryMode::Realtime);
                        for m in messages {
                            received_msg_ids.push((m.msg_id, m.content.text, m.flags.at_me));
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    tokio::time::sleep(Duration::from_millis(90)).await;
    shutdown_tx.send(true).unwrap();
    run_handle.await.unwrap().unwrap();

    assert!(saw_running);
    assert_eq!(received_msg_ids[0].0, "msg-rt-1");
    assert_eq!(received_msg_ids[0].1, "hello realtime gzip");
    assert!(received_msg_ids[0].2);
    assert_eq!(received_msg_ids[1].0, "msg-deferred");
    assert_eq!(received_msg_ids[1].1, "deferred card payload");
    assert_eq!(received_msg_ids[2].0, "9001");
    assert_eq!(received_msg_ids[3].0, "9002");

    // 校验握手查询参数：必须使用自愈后的 app_key 与 ticket 返回的 device_id="ticket-did-777"
    let q = observed_query.lock().await.clone();
    let expected_ak = compute_frontier_access_key("healed_live_app_key", "ticket-did-777");
    assert!(q.contains(&format!("access_key={expected_ak}")));
    assert!(q.contains("device_id=ticket-did-777"));
    assert!(q.contains("ticket=ws-tkt-42"));
    assert!(q.contains("accept_encoding=gzip"));

    let acks = observed_acks.lock().await.clone();
    assert!(acks.contains(&"sid-push-1".to_owned()));
    assert!(acks.contains(&"5001".to_owned()));
    assert!(acks.contains(&"sid-fwd-1".to_owned()));
    assert!(observed_heartbeats.load(Ordering::SeqCst) >= 1);
}

// ---------------------------------------------------------------------------
// 5. 全量 IM 网关真实命令号 RPC、P2P 名称解析、UniversalSearch、动态 Raw RPC 与 Cookie 隔离测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn im_gateway_rpcs_and_dual_region_cookie_isolation() {
    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let seen_cookies = Arc::new(Mutex::new(Vec::<String>::new()));
    let cookies_srv = Arc::clone(&seen_cookies);

    let base_url = spawn_mock_http(move |req| {
        assert_eq!(req.path, "/im/gateway/");
        if let Some(c) = req.headers.get("cookie") {
            cookies_srv.try_lock().unwrap().push(c.clone());
        }
        let pkt = frontier::Packet::decode(req.body.as_slice()).unwrap();

        let resp_payload = match pkt.cmd {
            // PullFeedCards (真实 cmd 1000)，含折叠消息盒（BOX=5）、P2P 匿名单聊与自聊
            1000 => {
                let feed_req = im::PullFeedCardsRequest::decode(pkt.payload.as_slice()).unwrap();
                if feed_req.parent_card_id == 888 {
                    let mut chats = HashMap::new();
                    chats.insert(
                        "chat-folded".to_owned(),
                        im::Chat {
                            id: "chat-folded".to_owned(),
                            chat_type: im::ChatType::Group as i32,
                            name: "折叠群".to_owned(),
                            last_message_position: 15,
                            ..Default::default()
                        },
                    );
                    im::PullFeedCardsResponse {
                        chats,
                        cards: vec![im::FeedCard {
                            id: "chat-folded".to_owned(),
                            entity_type: 1,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    let mut chats = HashMap::new();
                    chats.insert(
                        "p2p-bob".to_owned(),
                        im::Chat {
                            id: "p2p-bob".to_owned(),
                            chat_type: im::ChatType::P2p as i32,
                            name: String::new(),
                            member_count: 2,
                            last_message_id: "m-bob-last".to_owned(),
                            last_message_position: 5,
                            ..Default::default()
                        },
                    );
                    chats.insert(
                        "p2p-owner-hint".to_owned(),
                        im::Chat {
                            id: "p2p-owner-hint".to_owned(),
                            chat_type: im::ChatType::P2p as i32,
                            name: String::new(),
                            owner_id: "u_bot".to_owned(),
                            member_count: 2,
                            last_message_position: 3,
                            ..Default::default()
                        },
                    );
                    chats.insert(
                        "p2p-self".to_owned(),
                        im::Chat {
                            id: "p2p-self".to_owned(),
                            chat_type: im::ChatType::P2p as i32,
                            name: String::new(),
                            member_count: 1,
                            last_message_position: 2,
                            ..Default::default()
                        },
                    );
                    let mut messages = HashMap::new();
                    messages.insert(
                        "m-bob-last".to_owned(),
                        im::Message {
                            id: "m-bob-last".to_owned(),
                            from_id: "u_bob".to_owned(),
                            channel_id: "p2p-bob".to_owned(),
                            ..Default::default()
                        },
                    );
                    im::PullFeedCardsResponse {
                        chats,
                        messages,
                        cards: vec![
                            im::FeedCard {
                                id: "p2p-bob".to_owned(),
                                entity_type: 1,
                                ..Default::default()
                            },
                            im::FeedCard {
                                id: "p2p-owner-hint".to_owned(),
                                entity_type: 1,
                                ..Default::default()
                            },
                            im::FeedCard {
                                id: "p2p-self".to_owned(),
                                entity_type: 1,
                                ..Default::default()
                            },
                            im::FeedCard {
                                id: "888".to_owned(),
                                entity_type: 5, // BOX
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
            }
            // PullChatsByIds (真实 cmd 64)
            64 => {
                let mut chats = HashMap::new();
                chats.insert(
                    "chat-1".to_owned(),
                    im::Chat {
                        id: "chat-1".to_owned(),
                        chat_type: im::ChatType::Group as i32,
                        chat_mode: im::ChatMode::ThreadV2 as i32,
                        name: "话题研发群".to_owned(),
                        last_message_position: 20,
                        member_count: 8,
                        ..Default::default()
                    },
                );
                im::PullChatsByIdsResponse { chats }.encode_to_vec()
            }
            // PullChattersByIds (真实 cmd 46)
            46 => {
                let mut chatters = HashMap::new();
                chatters.insert(
                    "u_bot".to_owned(),
                    im::Chatter {
                        id: "u_bot".to_owned(),
                        name: "告警机器人".to_owned(),
                        chatter_type: im::ChatterType::Bot as i32,
                        ..Default::default()
                    },
                );
                chatters.insert(
                    "u_bob".to_owned(),
                    im::Chatter {
                        id: "u_bob".to_owned(),
                        name: "Bob".to_owned(),
                        chatter_type: im::ChatterType::User as i32,
                        ..Default::default()
                    },
                );
                im::PullChattersByIdsResponse { chatters }.encode_to_vec()
            }
            // PullMessagesByPositions (真实 cmd 43，map<int32, Message>)
            43 => {
                let mut messages = HashMap::new();
                messages.insert(
                    10,
                    im::Message {
                        id: "m-10".to_owned(),
                        message_type: im::MessageType::Text as i32,
                        from_id: "u_bot".to_owned(),
                        create_time_ms: 1_700_000_010_000,
                        content: im::TextContent {
                            text: "pos 10".to_owned(),
                            rich_text: None,
                        }
                        .encode_to_vec(),
                        channel_id: "chat-1".to_owned(),
                        position: 10,
                        ..Default::default()
                    },
                );
                im::PullMessagesByPositionsResponse {
                    messages,
                    channel_id: "chat-1".to_owned(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            // UniversalSearch (真实 cmd 11021)
            11021 => im::UniversalSearchResponse {
                header: Some(im::SearchCommonResponseHeader {
                    total: 2,
                    has_more: false,
                    ..Default::default()
                }),
                results: vec![
                    im::SearchResultItem {
                        id: "u_alice".to_owned(),
                        entity_type: 1, // USER
                        title_highlighted: "<h>Alice</h>".to_owned(),
                        ..Default::default()
                    },
                    im::SearchResultItem {
                        id: "chat-1".to_owned(),
                        entity_type: 3, // GROUP_CHAT
                        title_highlighted: "研发<h>群</h>".to_owned(),
                        result_meta: Some(im::SearchResultMeta {
                            group_chat_meta: Some(im::SearchGroupChatMeta {
                                id: "chat-1".to_owned(),
                                mode: im::ChatMode::Default as i32,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ],
            }
            .encode_to_vec(),
            // PutP2PChats (真实 cmd 50)
            50 => {
                let mut chats = HashMap::new();
                chats.insert(
                    "u_alice".to_owned(),
                    im::Chat {
                        id: "p2p-99".to_owned(),
                        chat_type: im::ChatType::P2p as i32,
                        member_count: 2,
                        ..Default::default()
                    },
                );
                im::PutP2pChatsResponse {
                    chats,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            // PutMessage (cmd 5)
            5 => {
                let put = im::PutMessageRequest::decode(pkt.payload.as_slice()).unwrap();
                assert_eq!(put.chat_id, "chat-1");
                assert_eq!(put.cid, "cid-send-1");
                assert!(put.content.is_some());
                im::PutMessageResponse {
                    message: Some(im::Message {
                        id: "msg-sent-99".to_owned(),
                        cid: put.cid,
                        create_time_ms: 1_700_000_099_000,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            // 撤回(9) / 已读(40) / 表情回应(25, 26)
            9 => im::DeleteMessageResponse {
                message: "ok".to_owned(),
            }
            .encode_to_vec(),
            25 | 26 | 40 => Vec::new(),
            // 合并转发 (cmd 1201) 与逐条转发 (cmd 51)
            1201 => {
                let mut messages = HashMap::new();
                messages.insert(
                    "chat-2".to_owned(),
                    im::Message {
                        id: "fwd-merge-1".to_owned(),
                        ..Default::default()
                    },
                );
                im::PutMergeForwardMessageResponse {
                    messages,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            51 => {
                let mut messages = HashMap::new();
                messages.insert(
                    "chat-2".to_owned(),
                    im::Message {
                        id: "fwd-single-1".to_owned(),
                        ..Default::default()
                    },
                );
                im::PutTransmitMessageResponse { messages }.encode_to_vec()
            }
            // 动态 Raw RPC：PullChatChatters（真实 cmd 44）
            44 => {
                let mut chatters = HashMap::new();
                chatters.insert(
                    "u1".to_owned(),
                    im::Chatter {
                        id: "u1".to_owned(),
                        name: "成员一".to_owned(),
                        chatter_type: im::ChatterType::User as i32,
                        ..Default::default()
                    },
                );
                im::PullChatChattersResponse {
                    chatters,
                    next_cursor: 0,
                    next_offset: String::new(),
                }
                .encode_to_vec()
            }
            // PullContacts（cmd 5008）：验证游标分页与过滤 is_deleted
            5008 => {
                let req = im::PullContactsRequest::decode(pkt.payload.as_slice()).unwrap();
                if req.cursor == 0 {
                    im::PullContactsResponse {
                        contacts: vec![
                            im::Contact {
                                id: 101,
                                is_deleted: false,
                                chatter: Some(im::Chatter {
                                    id: "70001".to_owned(),
                                    name: "夕夕-lindongdong".to_owned(),
                                    en_us_name: "林冬冬".to_owned(),
                                    chatter_type: im::ChatterType::User as i32,
                                    ..Default::default()
                                }),
                            },
                            im::Contact {
                                id: 102,
                                is_deleted: true,
                                chatter: Some(im::Chatter {
                                    id: "70002".to_owned(),
                                    name: "已删除联系人".to_owned(),
                                    chatter_type: im::ChatterType::User as i32,
                                    ..Default::default()
                                }),
                            },
                        ],
                        has_more: true,
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    assert_eq!(req.cursor, 102);
                    im::PullContactsResponse {
                        contacts: vec![im::Contact {
                            id: 103,
                            is_deleted: false,
                            chatter: Some(im::Chatter {
                                id: "70003".to_owned(),
                                name: "pass".to_owned(),
                                en_us_name: "邹冰鑫".to_owned(),
                                chatter_type: im::ChatterType::User as i32,
                                ..Default::default()
                            }),
                        }],
                        has_more: false,
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
            }
            // PullUserProfile（cmd 5017）
            5017 => {
                let req = im::PullUserProfileRequest::decode(pkt.payload.as_slice()).unwrap();
                assert_eq!(req.target_user_id, 70001);
                im::PullUserProfileResponse {
                    target_user_id: 70001,
                    name: "夕夕-lindongdong".to_owned(),
                    en_name: "林冬冬".to_owned(),
                    tenant_name: "苏州信大卓宸".to_owned(),
                    is_friend: true,
                    contact_token: "tok_70001".to_owned(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            // PatchUserMemo（cmd 5036）
            5036 => {
                let req = im::PatchUserMemoRequest::decode(pkt.payload.as_slice()).unwrap();
                assert_eq!(req.target_user_id, "70001");
                assert_eq!(req.alias.as_deref(), Some("夕夕（林冬冬）"));
                assert_eq!(req.memo_text.as_deref(), Some("运营主管"));
                im::PatchUserMemoResponse {}.encode_to_vec()
            }
            // PutUserAlias（cmd 5400）
            5400 => {
                let req = im::PutUserAliasRequest::decode(pkt.payload.as_slice()).unwrap();
                assert_eq!(req.target_id, 70001);
                assert_eq!(req.name.as_deref(), Some("夕夕（林冬冬）"));
                assert_eq!(req.target_token, "tok_70001");
                im::PutUserAliasResponse {}.encode_to_vec()
            }
            other => panic!("收到非预期命令 {other}"),
        };

        let resp_pkt = frontier::Packet {
            cmd: pkt.cmd,
            status: 200,
            payload: resp_payload,
            ..Default::default()
        };
        MockHttpResponse::bytes(200, "application/x-protobuf", resp_pkt.encode_to_vec())
    })
    .await;

    let factory = FeishuGatewayFactory::new(fast_feishu_config(), registry)
        .unwrap()
        .with_endpoints_override(
            Region::Feishu,
            EndpointOverrides::local_mock(&base_url, "ws://127.0.0.1:1/ws"),
        )
        .with_endpoints_override(
            Region::Lark,
            EndpointOverrides::local_mock(&base_url, "ws://127.0.0.1:1/ws"),
        );

    let feishu_client = factory
        .create_client(
            "cn".to_owned(),
            sample_credentials(Region::Feishu, "cn-session-secret"),
        )
        .unwrap();
    let lark_client = factory
        .create_client(
            "intl".to_owned(),
            sample_credentials(Region::Lark, "intl-session-secret"),
        )
        .unwrap();

    // 验证 PullFeedCards 展开折叠盒 + 通过末条消息与 owner_id 批量解析 P2P 名称 + 识别自聊
    let recent = feishu_client.pull_recent_chats(20).await.unwrap();
    assert_eq!(recent.len(), 4);
    assert_eq!(recent[0].summary.chat_id, "p2p-bob");
    assert_eq!(recent[0].summary.name.as_deref(), Some("Bob"));
    assert_eq!(recent[1].summary.chat_id, "p2p-owner-hint");
    assert_eq!(recent[1].summary.name.as_deref(), Some("告警机器人"));
    assert_eq!(recent[2].summary.chat_id, "p2p-self");
    assert!(recent[2].summary.is_self_chat);
    assert_eq!(recent[2].summary.name.as_deref(), Some("Self User"));
    assert_eq!(recent[3].summary.chat_id, "chat-folded");
    assert_eq!(recent[3].summary.name.as_deref(), Some("折叠群"));

    let chats = feishu_client
        .pull_chats_by_ids(&["chat-1".to_owned()])
        .await
        .unwrap();
    assert!(chats[0].summary.is_thread_chat);

    let chatters = feishu_client
        .pull_chatters_by_ids(&["u_bot".to_owned()])
        .await
        .unwrap();
    assert_eq!(chatters[0].chatter_type, larkport_types::ChatterType::Bot);

    let hist = feishu_client
        .pull_messages_by_positions("chat-1", 10, 10)
        .await
        .unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].content.text, "pos 10");

    let search = feishu_client
        .search("Alice", SearchScope::All, 10)
        .await
        .unwrap();
    assert_eq!(search.users.len(), 1);
    assert_eq!(search.users[0].name, "Alice");
    assert_eq!(search.chats.len(), 1);
    assert_eq!(search.chats[0].summary.name.as_deref(), Some("研发群"));

    let p2p = feishu_client.create_p2p_chat("u_alice").await.unwrap();
    assert_eq!(p2p.summary.chat_id, "p2p-99");

    let sent = feishu_client
        .send_message(
            &SendMessageRequest {
                account_id: "cn".to_owned(),
                chat_id: "chat-1".to_owned(),
                content: SendContent::Text {
                    text: "hello @Alice".to_owned(),
                    mentions: vec![SendMention {
                        user_id: "u_alice".to_owned(),
                        name: "Alice".to_owned(),
                    }],
                },
                reply: None,
            },
            "cid-send-1",
            None,
            None,
            false,
        )
        .await
        .unwrap();
    assert_eq!(sent.msg_id, "msg-sent-99");

    feishu_client.recall_message("msg-sent-99").await.unwrap();
    feishu_client
        .add_reaction("msg-sent-99", "OK")
        .await
        .unwrap();
    feishu_client
        .remove_reaction("msg-sent-99", "OK")
        .await
        .unwrap();
    let fwd_merge = feishu_client
        .forward_messages(&["m-10".to_owned()], "chat-2", true, "test-cid")
        .await
        .unwrap();
    assert_eq!(fwd_merge.msg_ids, vec!["fwd-merge-1"]);
    let fwd_single = feishu_client
        .forward_messages(&["m-10".to_owned()], "chat-2", false, "test-cid")
        .await
        .unwrap();
    assert_eq!(fwd_single.msg_ids, vec!["fwd-single-1"]);
    feishu_client
        .mark_read("chat-1", Some(10), &["m-10".to_owned()])
        .await
        .unwrap();

    // 验证联系人分页拉取、用户资料页查询与备注名/备忘更新
    let contacts = feishu_client.pull_contacts(50).await.unwrap();
    assert!(!contacts.has_more);
    assert_eq!(contacts.contacts.len(), 2);
    assert_eq!(contacts.contacts[0].user_id, "70001");
    assert_eq!(contacts.contacts[0].en_name.as_deref(), Some("林冬冬"));
    assert_eq!(contacts.contacts[1].user_id, "70003");
    assert_eq!(contacts.contacts[1].en_name.as_deref(), Some("邹冰鑫"));

    let profile = feishu_client.pull_user_profile("70001").await.unwrap();
    assert_eq!(profile.en_name.as_deref(), Some("林冬冬"));
    assert_eq!(profile.contact_token.as_deref(), Some("tok_70001"));

    feishu_client
        .set_user_alias("70001", "夕夕（林冬冬）", None, Some("tok_70001"))
        .await
        .unwrap();
    feishu_client
        .set_user_alias("70001", "夕夕（林冬冬）", Some("运营主管"), None)
        .await
        .unwrap();

    // 在 lark_client 上调用动态 Raw RPC（同时验证跨区域 Cookie 严格隔离）
    let raw = lark_client
        .raw_rpc(
            "chats.PullChatChattersRequest",
            serde_json::json!({"chatId": "chat-1", "needChatters": true, "limit": 10}),
        )
        .await
        .unwrap();
    assert_eq!(raw.payload["chatters"]["u1"]["name"], "成员一");

    let cookies = seen_cookies.lock().await;
    assert!(cookies.iter().any(|c| c.contains("cn-session-secret")));
    assert!(cookies.iter().any(|c| c.contains("intl-session-secret")));
    assert!(
        !cookies
            .iter()
            .any(|c| c.contains("cn-session-secret") && c.contains("intl-session-secret")),
        "不同账号与区域的 Cookie 必须严格隔离"
    );
}

// ---------------------------------------------------------------------------
// 6. uni_api 单次上传、CRC32 分片上传与流式下载（含 uni_api 回退）测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn uni_api_single_and_chunked_upload_and_streaming_download() {
    let reassembled = Arc::new(Mutex::new(Vec::<u8>::new()));
    let reassembled_srv = Arc::clone(&reassembled);
    let part_count = Arc::new(AtomicUsize::new(0));
    let part_count_srv = Arc::clone(&part_count);
    let tamper_crc = Arc::new(AtomicUsize::new(0));
    let tamper_srv = Arc::clone(&tamper_crc);

    let base_url = spawn_mock_http(move |req| match req.path.as_str() {
        "/uni_api/upload/create" => {
            if tamper_srv.load(Ordering::SeqCst) == 2 {
                return MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 1002, "message": "create rejected"}),
                );
            }
            let body_json: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body_json["mount_point"], "im_file");
            assert_eq!(body_json["file_type"], 1);
            MockHttpResponse::json(
                200,
                &serde_json::json!({
                    "upload_id": "up-100",
                    "chunk_size": 16
                }),
            )
        }
        "/uni_api/upload/part" => {
            if tamper_srv.load(Ordering::SeqCst) == 3 {
                return MockHttpResponse::json(
                    200,
                    &serde_json::json!({"code": 2, "message": "part crc failed"}),
                );
            }
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            let file_bytes = extract_multipart_field(&req.body, &ct, "file").unwrap();
            let client_crc: u32 = req.headers.get("x-crc32").unwrap().parse().unwrap();
            let actual_crc = crc32fast::hash(&file_bytes);
            assert_eq!(client_crc, actual_crc, "分片 CRC32 必须与分片字节一致");
            part_count_srv.fetch_add(1, Ordering::SeqCst);
            reassembled_srv
                .try_lock()
                .unwrap()
                .extend_from_slice(&file_bytes);

            let reported_crc = if tamper_srv.load(Ordering::SeqCst) == 1 {
                actual_crc.wrapping_add(1)
            } else {
                actual_crc
            };
            MockHttpResponse::json(200, &serde_json::json!({"crc32": reported_crc}))
        }
        "/uni_api/upload/complete" => {
            let body_json: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body_json["upload_id"], "up-100");
            assert_eq!(body_json["file_type"], 1);
            assert_eq!(body_json["part_to_crc32"].as_object().unwrap().len(), 3);
            MockHttpResponse::json(
                200,
                &serde_json::json!({"code": 0, "file": {"file_token": "file_v3_done"}}),
            )
        }
        "/uni_api/upload/file" => {
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            let meta_bytes = extract_multipart_field(&req.body, &ct, "data").unwrap();
            let meta: serde_json::Value = serde_json::from_slice(&meta_bytes).unwrap();
            assert_eq!(meta["mount_point"], "im_file");
            assert_eq!(meta["file_type"], 2); // IMAGE
            MockHttpResponse::json(
                200,
                &serde_json::json!({"code": 0, "file": {"file_key": "img_v3_done"}}),
            )
        }
        "/download/messages/msg-1/keys/img_v3_done" => {
            assert!(req.query.contains("chat_id=chat-1"));
            MockHttpResponse::bytes(200, "image/png", b"streamed-img-42".to_vec())
                .with_header("Content-Disposition", "attachment; filename=\"demo.png\"")
        }
        "/download/messages/msg-2/keys/file_v3_uni" => {
            MockHttpResponse::text(404, "text/plain", "use uni_api")
        }
        "/uni_api/download/file" => {
            assert!(req.query.contains("file_v3_uni"));
            MockHttpResponse::bytes(200, "application/octet-stream", b"uni-file-bytes".to_vec())
                .with_header("Content-Disposition", "attachment; filename=\"doc.bin\"")
        }
        other => MockHttpResponse::text(404, "text/plain", other),
    })
    .await;

    let client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "s1"),
        fast_feishu_config(),
        Arc::new(DynamicRegistry::load_embedded().unwrap()),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &base_url,
        "ws://127.0.0.1:1/ws",
    ))
    .with_upload_chunk_size(16);

    // 40 字节 > 16 -> 三阶段分片上传（16 + 16 + 8）
    let payload = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyzABCD");
    let uploaded = client
        .upload_media(
            MediaUploadKind::File,
            "data.bin",
            "application/octet-stream",
            payload.clone(),
        )
        .await
        .unwrap();
    assert_eq!(uploaded.media_key, "file_v3_done");
    assert_eq!(uploaded.size, 40);
    assert_eq!(part_count.load(Ordering::SeqCst), 3);
    assert_eq!(reassembled.lock().await.as_slice(), payload.as_ref());

    // 服务端返回篡改后的 CRC32 时应触发可重试的 UpstreamError。
    tamper_crc.store(1, Ordering::SeqCst);
    let err = client
        .upload_media(
            MediaUploadKind::File,
            "bad.bin",
            "application/octet-stream",
            Bytes::from_static(b"0123456789abcdef0123"),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(err.is_retryable());

    // create / part 在 HTTP 200 中返回非 0 业务错误码时应立即失败。
    tamper_crc.store(2, Ordering::SeqCst);
    let create_err = client
        .upload_media(
            MediaUploadKind::File,
            "bad-create.bin",
            "application/octet-stream",
            Bytes::from_static(b"0123456789abcdef0123"),
        )
        .await
        .unwrap_err();
    assert_eq!(create_err.code(), ErrorCode::UpstreamError);
    assert!(!create_err.is_retryable());

    tamper_crc.store(3, Ordering::SeqCst);
    let part_err = client
        .upload_media(
            MediaUploadKind::File,
            "bad-part.bin",
            "application/octet-stream",
            Bytes::from_static(b"0123456789abcdef0123"),
        )
        .await
        .unwrap_err();
    assert_eq!(part_err.code(), ErrorCode::UpstreamError);
    assert!(part_err.is_retryable());
    tamper_crc.store(0, Ordering::SeqCst);

    // 小图片（<= 16 字节）走单次 /uni_api/upload/file
    let img_res = client
        .upload_media(
            MediaUploadKind::Image,
            "pic.png",
            "image/png",
            Bytes::from_static(b"\x89PNG\r\n\x1a\nfake"),
        )
        .await
        .unwrap();
    assert_eq!(img_res.media_key, "img_v3_done");

    // 常规流式下载
    let dl = client
        .download_media("chat-1", "msg-1", "img_v3_done")
        .await
        .unwrap();
    assert_eq!(dl.bytes.as_ref(), b"streamed-img-42");
    assert_eq!(dl.filename.as_deref(), Some("demo.png"));

    // 当 /download/messages/... 返回 404 时自动回退到 /uni_api/download/file
    let dl_uni = client
        .download_media("chat-1", "msg-2", "file_v3_uni")
        .await
        .unwrap();
    assert_eq!(dl_uni.bytes.as_ref(), b"uni-file-bytes");
    assert_eq!(dl_uni.filename.as_deref(), Some("doc.bin"));
}

// ---------------------------------------------------------------------------
// 7. 令牌桶限流器与随机发送抖动测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn send_rate_limiter_enforces_token_refill_and_jitter() {
    let limiter = SendRateLimiter::with_burst(1200, 1, [15, 25]);

    let t0 = Instant::now();
    limiter.acquire().await;
    let first_elapsed = t0.elapsed();
    assert!(
        first_elapsed >= Duration::from_millis(10),
        "预期存在随机抖动延迟，实际耗时 {first_elapsed:?}"
    );

    let t1 = Instant::now();
    limiter.acquire().await;
    let second_elapsed = t1.elapsed();
    assert!(
        second_elapsed >= Duration::from_millis(45),
        "预期存在令牌补充与抖动延迟，实际耗时 {second_elapsed:?}"
    );
}

#[tokio::test]
async fn connect_and_run_emits_auth_required_on_expired_ticket_and_handles_recalled_push() {
    let expired_base = spawn_mock_http(|_req| {
        MockHttpResponse::json(401, &serde_json::json!({"msg": "session expired"}))
    })
    .await;

    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let expired_client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "dead-session"),
        fast_feishu_config(),
        Arc::clone(&registry),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &expired_base,
        "ws://127.0.0.1:1/ws",
    ));

    let (tx, mut rx) = mpsc::channel(8);
    let (_sh_tx, sh_rx) = watch::channel(false);
    let err = expired_client.connect_and_run(tx, sh_rx).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());
    match rx.recv().await.unwrap() {
        InboundFeishuEvent::StatusChanged {
            status: AccountStatus::AuthRequired,
            ..
        } => {}
        other => panic!("预期收到 AuthRequired 事件，实际收到 {other:?}"),
    }

    // 第二部分：通过 WebSocket 收到撤回消息推送（真实字段 is_removed + remover_id + channel_id）
    let ok_http = spawn_mock_http(|_req| {
        MockHttpResponse::json(200, &serde_json::json!({"ticket": "tkt-recall"}))
    })
    .await;
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}/ws/v2", ws_listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut messages = HashMap::new();
        messages.insert(
            "msg-rec-1".to_owned(),
            im::Message {
                id: "msg-rec-1".to_owned(),
                channel_id: "chat-1".to_owned(),
                is_removed: true,
                remover_id: 998877,
                update_time_ms: 1_700_000_050_000,
                ..Default::default()
            },
        );
        let pkt = frontier::Packet {
            sid: "sid-rec-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6,
            payload: im::PushMessagesRequest {
                messages,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let frame = wrap_packet_frame_with_options(&pkt, 1, 0, 1, 1, false).unwrap();
        ws.send(WsMessage::Binary(Bytes::from(frame.encode_to_vec())))
            .await
            .unwrap();
        let _ = ws.next().await;
    });

    let ws_client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "live-session"),
        fast_feishu_config(),
        registry,
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(&ok_http, &ws_url));

    let (tx2, mut rx2) = mpsc::channel(8);
    let (sh_tx2, sh_rx2) = watch::channel(false);
    let task = tokio::spawn(async move { ws_client.connect_and_run(tx2, sh_rx2).await });

    let mut saw_recall = false;
    for _ in 0..4 {
        if let Some(evt) = tokio::time::timeout(Duration::from_secs(3), rx2.recv())
            .await
            .unwrap()
            && let InboundFeishuEvent::MessageRecalled {
                chat_id,
                msg_id,
                operator_id,
                ..
            } = evt
        {
            assert_eq!(chat_id, "chat-1");
            assert_eq!(msg_id, "msg-rec-1");
            assert_eq!(operator_id.as_deref(), Some("998877"));
            saw_recall = true;
            break;
        }
    }
    sh_tx2.send(true).unwrap();
    task.await.unwrap().unwrap();
    assert!(saw_recall);
}

#[test]
fn proxy_url_validation_works_for_valid_and_invalid_urls() {
    let mut cfg = fast_feishu_config();
    cfg.proxy_url = Some("socks5://127.0.0.1:1080".to_owned());
    assert!(FeishuQrLoginDriver::new(&cfg).is_ok());

    let reg = Arc::new(DynamicRegistry::load_embedded().unwrap());
    assert!(FeishuGatewayFactory::new(cfg.clone(), Arc::clone(&reg)).is_ok());

    cfg.proxy_url = Some("socks5h://alice:p%40ss@127.0.0.1:1080".to_owned());
    assert!(FeishuGatewayFactory::new(cfg.clone(), Arc::clone(&reg)).is_ok());

    cfg.proxy_url = Some("http://user%40corp:p%40ss%3A1@[::1]:8080".to_owned());
    assert!(FeishuGatewayFactory::new(cfg.clone(), Arc::clone(&reg)).is_ok());
    let parsed = parse_ws_proxy_config(cfg.proxy_url.as_deref())
        .unwrap()
        .unwrap();
    assert_eq!(parsed.kind, WsProxyKind::HttpConnect);
    assert_eq!(parsed.port, 8080);
    assert_eq!(parsed.endpoint_display(), "http://[::1]:8080");
    let auth = parsed.auth.as_ref().unwrap();
    assert_eq!(auth.username, "user@corp");
    assert_eq!(auth.password, "p@ss:1");
    assert!(!format!("{parsed:?}").contains("p@ss:1"));

    // 不被 Frontier WS 代理支持的协议（如 https://）应清晰返回 InvalidArgument
    cfg.proxy_url = Some("https://127.0.0.1:8443".to_owned());
    let err = FeishuGatewayFactory::new(cfg.clone(), Arc::clone(&reg))
        .err()
        .unwrap();
    assert_eq!(err.code(), ErrorCode::InvalidArgument);
    assert!(err.to_string().contains("暂不支持"));

    // SOCKS5 凭据超长（>255 字节）应直接拦截
    let long_user = "u".repeat(256);
    assert_eq!(
        parse_ws_proxy_config(Some(&format!("socks5://{long_user}:pw@127.0.0.1:1080")))
            .unwrap_err()
            .code(),
        ErrorCode::InvalidArgument
    );

    cfg.proxy_url = Some("http://alice:SuperSecretPw@bad host:8080".to_owned());
    let qr_err = FeishuQrLoginDriver::new(&cfg).err().unwrap();
    assert_eq!(qr_err.code(), ErrorCode::InvalidArgument);
    assert!(!qr_err.to_string().contains("SuperSecretPw"));

    cfg.proxy_url = Some("://not-a-valid-proxy-url".to_owned());
    assert_eq!(
        FeishuQrLoginDriver::new(&cfg).err().unwrap().code(),
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        FeishuGatewayFactory::new(cfg, reg).err().unwrap().code(),
        ErrorCode::InvalidArgument
    );
}

#[test]
fn env_ws_proxy_resolution_and_no_proxy_matching() {
    let wss_url = url::Url::parse("wss://msg-frontier.feishu.cn/ws/v2").unwrap();
    let ws_local = url::Url::parse("ws://127.0.0.1:8787/ws/v2").unwrap();
    let ws_v6 = url::Url::parse("ws://[::1]:8787/ws/v2").unwrap();

    // 1. wss 优先读取 HTTPS_PROXY，支持无协议头 host:port 默认补全 http://
    let env_wss = HashMap::from([
        ("HTTPS_PROXY", "127.0.0.1:7890"),
        ("HTTP_PROXY", "http://127.0.0.1:8080"),
        ("NO_PROXY", "localhost,127.0.0.0/8,[::1]"),
    ]);
    let resolved_wss =
        resolve_env_ws_proxy_with(&wss_url, |k| env_wss.get(k).map(|s| (*s).to_owned()))
            .unwrap()
            .unwrap();
    assert_eq!(resolved_wss.kind, WsProxyKind::HttpConnect);
    assert_eq!(resolved_wss.port, 7890);

    // 2. 命中 NO_PROXY（CIDR 127.0.0.0/8 与 IPv6 [::1]）返回 None 直连
    assert!(
        resolve_env_ws_proxy_with(&ws_local, |k| env_wss.get(k).map(|s| (*s).to_owned()))
            .unwrap()
            .is_none()
    );
    assert!(
        resolve_env_ws_proxy_with(&ws_v6, |k| env_wss.get(k).map(|s| (*s).to_owned()))
            .unwrap()
            .is_none()
    );

    // 3. 域名后缀与通配符命中 NO_PROXY
    let env_domain_bypass = HashMap::from([
        ("ALL_PROXY", "socks5h://127.0.0.1:1080"),
        ("NO_PROXY", ".feishu.cn"),
    ]);
    assert!(
        resolve_env_ws_proxy_with(&wss_url, |k| {
            env_domain_bypass.get(k).map(|s| (*s).to_owned())
        })
        .unwrap()
        .is_none()
    );

    // 4. ALL_PROXY 回退与端口限定 NO_PROXY（端口不匹配时不跳过代理）
    let env_all = HashMap::from([
        ("ALL_PROXY", "socks5h://127.0.0.1:1080"),
        ("NO_PROXY", "msg-frontier.feishu.cn:8443"),
    ]);
    let resolved_all =
        resolve_env_ws_proxy_with(&wss_url, |k| env_all.get(k).map(|s| (*s).to_owned()))
            .unwrap()
            .unwrap();
    assert_eq!(resolved_all.kind, WsProxyKind::Socks5 { remote_dns: true });
    assert_eq!(resolved_all.port, 1080);
}

#[tokio::test]
async fn frontier_ws_connects_via_http_connect_proxy_with_auth() {
    let expected_auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("user@corp:p@ss:1")
    );

    // 1. 真实目标 HTTP（frontier_ticket）与目标 Frontier WS 服务
    let http_base = spawn_mock_http(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/suite/passport/frontier_ticket/") => {
            MockHttpResponse::json(200, &serde_json::json!({"ticket": "tkt-via-http-proxy"}))
        }
        (m, p) => MockHttpResponse::text(404, "text/plain", &format!("{m} {p}")),
    })
    .await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_url = format!("ws://{ws_addr}/ws/v2");

    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut messages = HashMap::new();
        messages.insert(
            "msg-via-http-proxy".to_owned(),
            im::Message {
                id: "msg-via-http-proxy".to_owned(),
                message_type: im::MessageType::Text as i32,
                from_id: "u_bob".to_owned(),
                create_time_ms: 1_700_000_200_000,
                content: im::TextContent {
                    text: "delivered over http connect proxy".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                channel_id: "chat-proxy".to_owned(),
                position: 1,
                ..Default::default()
            },
        );
        let pkt = frontier::Packet {
            sid: "sid-proxy-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6,
            payload: im::PushMessagesRequest {
                messages,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let frame = wrap_packet_frame_with_options(&pkt, 1, 0, 1, 1, false).unwrap();
        ws.send(WsMessage::Binary(Bytes::from(frame.encode_to_vec())))
            .await
            .unwrap();
        let _ = ws.next().await;
    });

    // 2. 本地 Mock HTTP 代理（同时支持普通 HTTP 转发与 CONNECT 隧道，并校验 Proxy-Authorization）
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let observed_http_targets = Arc::new(Mutex::new(Vec::<String>::new()));
    let observed_connect_targets = Arc::new(Mutex::new(Vec::<String>::new()));

    let http_targets_srv = Arc::clone(&observed_http_targets);
    let connect_targets_srv = Arc::clone(&observed_connect_targets);
    let expected_auth_srv = expected_auth.clone();

    tokio::spawn(async move {
        while let Ok((mut client_stream, _)) = proxy_listener.accept().await {
            let http_targets = Arc::clone(&http_targets_srv);
            let connect_targets = Arc::clone(&connect_targets_srv);
            let expected_auth = expected_auth_srv.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(2048);
                let mut tmp = [0u8; 2048];
                let hdr_end = loop {
                    let Ok(n) = client_stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let hdr_text = String::from_utf8_lossy(&buf[..hdr_end]).to_string();
                let mut lines = hdr_text.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let target = parts.next().unwrap_or("");

                let mut proxy_auth = None;
                let mut forwarded_headers = Vec::new();
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("proxy-authorization") {
                            proxy_auth = Some(v.trim().to_owned());
                        } else if !k.trim().eq_ignore_ascii_case("proxy-connection") {
                            forwarded_headers.push(line.to_owned());
                        }
                    }
                }

                if proxy_auth.as_deref() != Some(expected_auth.as_str()) {
                    let _ = client_stream
                        .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    return;
                }

                if method.eq_ignore_ascii_case("CONNECT") {
                    connect_targets.lock().await.push(target.to_owned());
                    let Ok(mut upstream) = TcpStream::connect(target).await else {
                        let _ = client_stream
                            .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        return;
                    };
                    let _ = client_stream
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await;
                    let leftover = &buf[hdr_end + 4..];
                    if !leftover.is_empty() {
                        let _ = upstream.write_all(leftover).await;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                } else {
                    http_targets.lock().await.push(target.to_owned());
                    let Ok(parsed_url) = url::Url::parse(target) else {
                        return;
                    };
                    let host = parsed_url.host_str().unwrap_or("127.0.0.1");
                    let port = parsed_url.port_or_known_default().unwrap_or(80);
                    let path_and_query = match parsed_url.query() {
                        Some(q) => format!("{}?{q}", parsed_url.path()),
                        None => parsed_url.path().to_owned(),
                    };
                    let Ok(mut upstream) = TcpStream::connect((host, port)).await else {
                        return;
                    };
                    let mut req_out = format!("{method} {path_and_query} HTTP/1.1\r\n");
                    for h in forwarded_headers {
                        req_out.push_str(&h);
                        req_out.push_str("\r\n");
                    }
                    req_out.push_str("\r\n");
                    let _ = upstream.write_all(req_out.as_bytes()).await;
                    let leftover = &buf[hdr_end + 4..];
                    if !leftover.is_empty() {
                        let _ = upstream.write_all(leftover).await;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut client_stream, &mut upstream).await;
                }
            });
        }
    });

    let mut cfg = fast_feishu_config();
    cfg.proxy_url = Some(format!("http://user%40corp:p%40ss%3A1@{proxy_addr}"));
    let client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "s-proxy"),
        cfg,
        Arc::new(DynamicRegistry::load_embedded().unwrap()),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(&http_base, &ws_url));

    let (tx, mut rx) = mpsc::channel(16);
    let (sh_tx, sh_rx) = watch::channel(false);
    let run_handle = tokio::spawn(async move { client.connect_and_run(tx, sh_rx).await });

    let mut saw_running = false;
    let mut got_text = None;
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    while got_text.is_none() {
        tokio::select! {
            _ = &mut deadline => panic!("经 HTTP CONNECT 代理等待消息超时"),
            evt = rx.recv() => match evt.expect("事件通道意外关闭") {
                InboundFeishuEvent::StatusChanged { status: AccountStatus::Running, .. } => {
                    saw_running = true;
                }
                InboundFeishuEvent::Messages { messages, .. } => {
                    got_text = messages.into_iter().next().map(|m| (m.msg_id, m.content.text));
                }
                _ => {}
            }
        }
    }

    sh_tx.send(true).unwrap();
    run_handle.await.unwrap().unwrap();

    assert!(saw_running);
    assert_eq!(
        got_text,
        Some((
            "msg-via-http-proxy".to_owned(),
            "delivered over http connect proxy".to_owned()
        ))
    );
    assert!(
        observed_http_targets
            .lock()
            .await
            .iter()
            .any(|t| t.contains("/suite/passport/frontier_ticket/")),
        "frontier_ticket HTTP 请求必须经过同一 HTTP 代理"
    );
    assert_eq!(
        observed_connect_targets.lock().await.as_slice(),
        &[ws_addr.to_string()],
        "Frontier WebSocket 必须经 HTTP CONNECT 隧道连接目标地址"
    );
}

#[tokio::test]
async fn frontier_ws_http_connect_handles_fragmented_headers_pipelined_bytes_and_rejections() {
    // 1. 验证响应头跨分片拆分且紧随隧道数据时不丢字节、不误吞后续字节
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut srv, _) = listener.accept().await.unwrap();
        srv.write_all(b"HTTP/1.1 200 Connection Established\r\nX-Proxy: test\r\n\r")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        srv.write_all(b"\nTUNNEL_BYTES_INTACT").await.unwrap();
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    let raw_hdr = read_http_connect_response(&mut client).await.unwrap();
    assert_eq!(
        raw_hdr,
        b"HTTP/1.1 200 Connection Established\r\nX-Proxy: test\r\n\r\n"
    );
    let mut tail = [0u8; 19];
    client.read_exact(&mut tail).await.unwrap();
    assert_eq!(&tail, b"TUNNEL_BYTES_INTACT");

    // 2. 验证 407 代理认证失败（非重试）与 502 上游拒绝（可重试）
    for (status_line, expect_retryable) in [
        ("HTTP/1.1 407 Proxy Authentication Required", false),
        ("HTTP/1.1 502 Bad Gateway", true),
    ] {
        let reject_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reject_addr = reject_listener.local_addr().unwrap();
        let line_owned = status_line.to_owned();
        tokio::spawn(async move {
            let (mut srv, _) = reject_listener.accept().await.unwrap();
            let mut tmp = [0u8; 1024];
            let _ = srv.read(&mut tmp).await;
            let resp = format!("{line_owned}\r\nContent-Length: 0\r\n\r\n");
            let _ = srv.write_all(resp.as_bytes()).await;
        });

        let proxy_cfg = parse_ws_proxy_config(Some(&format!("http://{reject_addr}")))
            .unwrap()
            .unwrap();
        let ws_url = url::Url::parse("ws://127.0.0.1:9999/ws/v2").unwrap();
        let ws_req = ws_url.as_str().into_client_request().unwrap();
        let err = connect_ws_with_proxy(ws_req, &ws_url, Some(&proxy_cfg))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::UpstreamError);
        assert_eq!(err.is_retryable(), expect_retryable);
        assert!(err.to_string().contains(status_line));
    }

    // 3. 若宿主支持 IPv6 回环，验证 http://[::1]:<port> 代理真实 TCP 拨号与 CONNECT 隧道建立
    if let Ok(v6_proxy) = TcpListener::bind("[::1]:0").await {
        let v6_proxy_addr = v6_proxy.local_addr().unwrap();
        let ws_v4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_v4_addr = ws_v4.local_addr().unwrap();

        tokio::spawn(async move {
            let (stream, _) = ws_v4.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.send(WsMessage::Text("ipv6-proxy-ok".into()))
                .await
                .unwrap();
            let _ = ws.next().await;
        });

        tokio::spawn(async move {
            let (mut s, _) = v6_proxy.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            let hdr_end = loop {
                let n = s.read(&mut tmp).await.unwrap();
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
            };
            let req_line = String::from_utf8_lossy(&buf[..hdr_end]);
            let target = req_line
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap()
                .to_owned();
            let mut upstream = TcpStream::connect(target).await.unwrap();
            s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let leftover = &buf[hdr_end + 4..];
            if !leftover.is_empty() {
                upstream.write_all(leftover).await.unwrap();
            }
            let _ = tokio::io::copy_bidirectional(&mut s, &mut upstream).await;
        });

        let v6_cfg = parse_ws_proxy_config(Some(&format!("http://{v6_proxy_addr}")))
            .unwrap()
            .unwrap();
        let ws_url = url::Url::parse(&format!("ws://{ws_v4_addr}/ws/v2")).unwrap();
        let (mut ws, _) = connect_ws_with_proxy(
            ws_url.as_str().into_client_request().unwrap(),
            &ws_url,
            Some(&v6_cfg),
        )
        .await
        .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        assert_eq!(msg.into_text().unwrap().as_str(), "ipv6-proxy-ok");
        let _ = ws.close(None).await;
    }
}

#[tokio::test]
async fn frontier_ws_connects_via_socks5_and_socks5h_proxy() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();

    // 接受三次 WS 连接：1) connect_ws_with_proxy socks5:// 2) socks5h:// 3) FeishuWebClient 全链路 socks5://
    let http_base = spawn_mock_http(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/suite/passport/frontier_ticket/") => {
            MockHttpResponse::json(200, &serde_json::json!({"ticket": "tkt-via-socks5"}))
        }
        (m, p) => MockHttpResponse::text(404, "text/plain", &format!("{m} {p}")),
    })
    .await;

    tokio::spawn(async move {
        for idx in 0..2 {
            let (stream, _) = ws_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.send(WsMessage::Text(format!("socks-ok-{idx}").into()))
                .await
                .unwrap();
            let _ = ws.next().await;
        }
        let (stream, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut messages = HashMap::new();
        messages.insert(
            "msg-via-socks5".to_owned(),
            im::Message {
                id: "msg-via-socks5".to_owned(),
                message_type: im::MessageType::Text as i32,
                from_id: "u_bob".to_owned(),
                create_time_ms: 1_700_000_210_000,
                content: im::TextContent {
                    text: "delivered over socks5 proxy".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                channel_id: "chat-socks".to_owned(),
                position: 1,
                ..Default::default()
            },
        );
        let pkt = frontier::Packet {
            sid: "sid-socks-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6,
            payload: im::PushMessagesRequest {
                messages,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let frame = wrap_packet_frame_with_options(&pkt, 1, 0, 1, 1, false).unwrap();
        ws.send(WsMessage::Binary(Bytes::from(frame.encode_to_vec())))
            .await
            .unwrap();
        let _ = ws.next().await;
    });

    let observed_targets = Arc::new(Mutex::new(Vec::<(u8, String, u16)>::new()));
    let targets_srv = Arc::clone(&observed_targets);
    let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((mut s, _)) = socks_listener.accept().await {
            let targets = Arc::clone(&targets_srv);
            tokio::spawn(async move {
                // 1. Greeting
                let mut hdr = [0u8; 2];
                if s.read_exact(&mut hdr).await.is_err() || hdr[0] != 0x05 {
                    return;
                }
                let mut methods = vec![0u8; usize::from(hdr[1])];
                if s.read_exact(&mut methods).await.is_err() {
                    return;
                }
                if !methods.contains(&0x02) {
                    let _ = s.write_all(&[0x05, 0xFF]).await;
                    return;
                }
                let _ = s.write_all(&[0x05, 0x02]).await;

                // 2. RFC 1929 Username/Password Auth
                let mut auth_hdr = [0u8; 2];
                if s.read_exact(&mut auth_hdr).await.is_err() || auth_hdr[0] != 0x01 {
                    return;
                }
                let mut u_buf = vec![0u8; usize::from(auth_hdr[1])];
                if s.read_exact(&mut u_buf).await.is_err() {
                    return;
                }
                let mut p_len = [0u8; 1];
                if s.read_exact(&mut p_len).await.is_err() {
                    return;
                }
                let mut p_buf = vec![0u8; usize::from(p_len[0])];
                if s.read_exact(&mut p_buf).await.is_err() {
                    return;
                }
                if u_buf != b"alice" || p_buf != b"s3cr3t!" {
                    let _ = s.write_all(&[0x01, 0x01]).await;
                    return;
                }
                let _ = s.write_all(&[0x01, 0x00]).await;

                // 3. CONNECT request
                let mut req_hdr = [0u8; 4];
                if s.read_exact(&mut req_hdr).await.is_err() || req_hdr[1] != 0x01 {
                    return;
                }
                let atyp = req_hdr[3];
                let dst_host = match atyp {
                    0x01 => {
                        let mut ip = [0u8; 4];
                        if s.read_exact(&mut ip).await.is_err() {
                            return;
                        }
                        std::net::Ipv4Addr::from(ip).to_string()
                    }
                    0x03 => {
                        let mut len = [0u8; 1];
                        if s.read_exact(&mut len).await.is_err() {
                            return;
                        }
                        let mut domain = vec![0u8; usize::from(len[0])];
                        if s.read_exact(&mut domain).await.is_err() {
                            return;
                        }
                        String::from_utf8_lossy(&domain).into_owned()
                    }
                    _ => return,
                };
                let mut port_buf = [0u8; 2];
                if s.read_exact(&mut port_buf).await.is_err() {
                    return;
                }
                let dst_port = u16::from_be_bytes(port_buf);
                targets
                    .lock()
                    .await
                    .push((atyp, dst_host.clone(), dst_port));

                // 若为 socks5h 的虚拟域名 frontier.proxy.internal，代理解析并转发到本地 mock WS
                let dial_addr = if dst_host == "frontier.proxy.internal" {
                    format!("127.0.0.1:{dst_port}")
                } else {
                    format!("{dst_host}:{dst_port}")
                };
                let Ok(mut upstream) = TcpStream::connect(dial_addr).await else {
                    let _ = s
                        .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await;
                    return;
                };
                let _ = s
                    .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
                    .await;
                let _ = tokio::io::copy_bidirectional(&mut s, &mut upstream).await;
            });
        }
    });

    // 1. socks5:// 连接 IPv4 WS 端点（ATYP=0x01）
    let socks5_cfg = parse_ws_proxy_config(Some(&format!("socks5://alice:s3cr3t%21@{socks_addr}")))
        .unwrap()
        .unwrap();
    let ws_ipv4_url = url::Url::parse(&format!("ws://{ws_addr}/ws/v2")).unwrap();
    let (mut ws1, _) = connect_ws_with_proxy(
        ws_ipv4_url.as_str().into_client_request().unwrap(),
        &ws_ipv4_url,
        Some(&socks5_cfg),
    )
    .await
    .unwrap();
    let msg1 = ws1.next().await.unwrap().unwrap();
    assert_eq!(msg1.into_text().unwrap().as_str(), "socks-ok-0");
    let _ = ws1.close(None).await;

    // 2. socks5h:// 连接本地不可解析域名（验证远端 DNS ATYP=0x03）
    let socks5h_cfg =
        parse_ws_proxy_config(Some(&format!("socks5h://alice:s3cr3t%21@{socks_addr}")))
            .unwrap()
            .unwrap();
    let ws_domain_url = url::Url::parse(&format!(
        "ws://frontier.proxy.internal:{}/ws/v2",
        ws_addr.port()
    ))
    .unwrap();
    let (mut ws2, _) = connect_ws_with_proxy(
        ws_domain_url.as_str().into_client_request().unwrap(),
        &ws_domain_url,
        Some(&socks5h_cfg),
    )
    .await
    .unwrap();
    let msg2 = ws2.next().await.unwrap().unwrap();
    assert_eq!(msg2.into_text().unwrap().as_str(), "socks-ok-1");
    let _ = ws2.close(None).await;

    // 3. FeishuWebClient::connect_and_run 全链路走同一 socks5:// 代理（HTTP ticket + Frontier WS）
    let mut socks_client_cfg = fast_feishu_config();
    socks_client_cfg.proxy_url = Some(format!("socks5://alice:s3cr3t%21@{socks_addr}"));
    let client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "s-socks5"),
        socks_client_cfg,
        Arc::new(DynamicRegistry::load_embedded().unwrap()),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &http_base,
        ws_ipv4_url.as_str(),
    ));

    let (tx, mut rx) = mpsc::channel(16);
    let (sh_tx, sh_rx) = watch::channel(false);
    let run_handle = tokio::spawn(async move { client.connect_and_run(tx, sh_rx).await });

    let mut got_socks_msg = None;
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);
    while got_socks_msg.is_none() {
        tokio::select! {
            _ = &mut deadline => panic!("经 SOCKS5 代理等待消息超时"),
            evt = rx.recv() => {
                if let InboundFeishuEvent::Messages { messages, .. } = evt.expect("事件通道意外关闭") {
                    got_socks_msg = messages.into_iter().next().map(|m| (m.msg_id, m.content.text));
                }
            }
        }
    }
    sh_tx.send(true).unwrap();
    run_handle.await.unwrap().unwrap();
    assert_eq!(
        got_socks_msg,
        Some((
            "msg-via-socks5".to_owned(),
            "delivered over socks5 proxy".to_owned()
        ))
    );

    // 4. 验证 SOCKS5 密码错误时返回非重试认证失败错误
    let bad_cfg = parse_ws_proxy_config(Some(&format!("socks5://alice:wrong@{socks_addr}")))
        .unwrap()
        .unwrap();
    let err = connect_ws_with_proxy(
        ws_ipv4_url.as_str().into_client_request().unwrap(),
        &ws_ipv4_url,
        Some(&bad_cfg),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(!err.is_retryable());
    assert!(err.to_string().contains("认证失败"));

    let http_port = url::Url::parse(&http_base).unwrap().port().unwrap();
    let recorded = observed_targets.lock().await.clone();
    assert_eq!(
        recorded,
        vec![
            (0x01, "127.0.0.1".to_owned(), ws_addr.port()),
            (0x03, "frontier.proxy.internal".to_owned(), ws_addr.port()),
            (0x01, "127.0.0.1".to_owned(), http_port),
            (0x01, "127.0.0.1".to_owned(), ws_addr.port()),
        ]
    );
}

#[tokio::test]
async fn frontier_ws_socks5_local_dns_dual_stack_fallback_and_bnd_atyp_variants() {
    // 目标 WS 仅监听 IPv4 127.0.0.1，用于验证 `socks5://` 本地解析 `localhost` 在返回 [::1] 优先时
    // 自动回退到 127.0.0.1，并同时验证 BND.ATYP=0x03（域名）与 BND.ATYP=0x04（IPv6）响应对齐。
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();

    tokio::spawn(async move {
        for idx in 0..2 {
            let (stream, _) = ws_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            ws.send(WsMessage::Text(format!("dual-stack-ok-{idx}").into()))
                .await
                .unwrap();
            let _ = ws.next().await;
        }
    });

    let bnd_mode = Arc::new(AtomicUsize::new(0));
    let bnd_mode_srv = Arc::clone(&bnd_mode);
    let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((mut s, _)) = socks_listener.accept().await {
            let mode_ref = Arc::clone(&bnd_mode_srv);
            tokio::spawn(async move {
                let mut hdr = [0u8; 2];
                if s.read_exact(&mut hdr).await.is_err() || hdr[0] != 0x05 {
                    return;
                }
                let mut methods = vec![0u8; usize::from(hdr[1])];
                if s.read_exact(&mut methods).await.is_err() {
                    return;
                }
                let _ = s.write_all(&[0x05, 0x00]).await;

                let mut req_hdr = [0u8; 4];
                if s.read_exact(&mut req_hdr).await.is_err() || req_hdr[1] != 0x01 {
                    return;
                }
                let dial_addr = match req_hdr[3] {
                    0x01 => {
                        let mut ip = [0u8; 4];
                        if s.read_exact(&mut ip).await.is_err() {
                            return;
                        }
                        let mut port_buf = [0u8; 2];
                        if s.read_exact(&mut port_buf).await.is_err() {
                            return;
                        }
                        std::net::SocketAddr::from((
                            std::net::Ipv4Addr::from(ip),
                            u16::from_be_bytes(port_buf),
                        ))
                    }
                    0x04 => {
                        let mut ip = [0u8; 16];
                        if s.read_exact(&mut ip).await.is_err() {
                            return;
                        }
                        let mut port_buf = [0u8; 2];
                        if s.read_exact(&mut port_buf).await.is_err() {
                            return;
                        }
                        // 模拟仅支持 IPv4 出口的 SOCKS5 代理，立即拒绝 IPv6 候选地址以验证自动回退。
                        let _ = s
                            .write_all(&[0x05, 0x03, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                            .await;
                        return;
                    }
                    _ => return,
                };

                let Ok(mut upstream) = TcpStream::connect(dial_addr).await else {
                    let _ = s
                        .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await;
                    return;
                };

                let seq = mode_ref.fetch_add(1, Ordering::SeqCst);
                if seq == 0 {
                    // 返回 BND.ATYP=0x03（域名）
                    let mut rep = vec![0x05, 0x00, 0x00, 0x03, 9];
                    rep.extend_from_slice(b"proxy.lan");
                    rep.extend_from_slice(&[0x04, 0x38]);
                    let _ = s.write_all(&rep).await;
                } else {
                    // 返回 BND.ATYP=0x04（IPv6 ::1）
                    let mut rep = vec![0x05, 0x00, 0x00, 0x04];
                    rep.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
                    rep.extend_from_slice(&[0x04, 0x38]);
                    let _ = s.write_all(&rep).await;
                }
                let _ = tokio::io::copy_bidirectional(&mut s, &mut upstream).await;
            });
        }
    });

    let proxy_cfg = parse_ws_proxy_config(Some(&format!("socks5://{socks_addr}")))
        .unwrap()
        .unwrap();

    // 两次通过 `ws://localhost:<port>/ws/v2` 连接，覆盖双栈回退 + BND.ATYP=0x03 + BND.ATYP=0x04
    for idx in 0..2 {
        let ws_url = url::Url::parse(&format!("ws://localhost:{}/ws/v2", ws_addr.port())).unwrap();
        let (mut ws, _) = connect_ws_with_proxy(
            ws_url.as_str().into_client_request().unwrap(),
            &ws_url,
            Some(&proxy_cfg),
        )
        .await
        .unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        assert_eq!(
            msg.into_text().unwrap().as_str(),
            format!("dual-stack-ok-{idx}")
        );
        let _ = ws.close(None).await;
    }
}

#[tokio::test]
async fn frontier_wss_over_http_connect_and_socks5h_initiates_tls_client_hello_with_sni() {
    // 1. 验证 wss:// 经 HTTP CONNECT 代理默认使用 443 端口并在隧道内发送携带正确 SNI 的 TLS ClientHello
    let http_proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_proxy_addr = http_proxy_listener.local_addr().unwrap();
    let observed_connect = Arc::new(Mutex::new(String::new()));
    let observed_tls_bytes = Arc::new(Mutex::new(Vec::<u8>::new()));

    let connect_srv = Arc::clone(&observed_connect);
    let tls_srv = Arc::clone(&observed_tls_bytes);
    tokio::spawn(async move {
        let (mut s, _) = http_proxy_listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        let hdr_end = loop {
            let n = s.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let req_line = String::from_utf8_lossy(&buf[..hdr_end])
            .lines()
            .next()
            .unwrap_or("")
            .to_owned();
        *connect_srv.lock().await = req_line;
        s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();

        let mut tls_buf = [0u8; 2048];
        if let Ok(n) = s.read(&mut tls_buf).await {
            tls_srv.lock().await.extend_from_slice(&tls_buf[..n]);
        }
        // 主动关闭，触发 TLS 握手失败（仅验证隧道建立与 ClientHello + SNI）
    });

    let http_proxy_cfg = parse_ws_proxy_config(Some(&format!("http://{http_proxy_addr}")))
        .unwrap()
        .unwrap();
    let wss_url = url::Url::parse("wss://msg-frontier.feishu.cn/ws/v2?aid=1").unwrap();
    let _ = connect_ws_with_proxy(
        wss_url.as_str().into_client_request().unwrap(),
        &wss_url,
        Some(&http_proxy_cfg),
    )
    .await
    .unwrap_err();

    assert_eq!(
        observed_connect.lock().await.as_str(),
        "CONNECT msg-frontier.feishu.cn:443 HTTP/1.1"
    );
    let client_hello = observed_tls_bytes.lock().await.clone();
    assert!(
        client_hello.len() > 40
            && client_hello[0] == 0x16
            && client_hello[1] == 0x03
            && client_hello[5] == 0x01,
        "HTTP CONNECT 隧道内必须立即发起标准 TLS ClientHello，实际首字节：{:?}",
        &client_hello[..client_hello.len().min(8)]
    );
    assert!(
        client_hello
            .windows(b"msg-frontier.feishu.cn".len())
            .any(|w| w == b"msg-frontier.feishu.cn"),
        "TLS ClientHello 必须携带目标域名 SNI"
    );

    // 2. 验证 wss:// 经 SOCKS5H 代理发送 ATYP=0x03 远端域名 + 443 端口并发起带 SNI 的 TLS ClientHello
    let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();
    let socks_target = Arc::new(Mutex::new((0u8, String::new(), 0u16)));
    let socks_tls = Arc::new(Mutex::new(Vec::<u8>::new()));

    let st_srv = Arc::clone(&socks_target);
    let stls_srv = Arc::clone(&socks_tls);
    tokio::spawn(async move {
        let (mut s, _) = socks_listener.accept().await.unwrap();
        let mut g = [0u8; 3];
        s.read_exact(&mut g).await.unwrap();
        s.write_all(&[0x05, 0x00]).await.unwrap();

        let mut req_hdr = [0u8; 4];
        s.read_exact(&mut req_hdr).await.unwrap();
        let atyp = req_hdr[3];
        let mut dlen = [0u8; 1];
        s.read_exact(&mut dlen).await.unwrap();
        let mut domain = vec![0u8; usize::from(dlen[0])];
        s.read_exact(&mut domain).await.unwrap();
        let mut pbuf = [0u8; 2];
        s.read_exact(&mut pbuf).await.unwrap();
        *st_srv.lock().await = (
            atyp,
            String::from_utf8_lossy(&domain).into_owned(),
            u16::from_be_bytes(pbuf),
        );
        s.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .unwrap();

        let mut tls_buf = [0u8; 2048];
        if let Ok(n) = s.read(&mut tls_buf).await {
            stls_srv.lock().await.extend_from_slice(&tls_buf[..n]);
        }
    });

    let socks5h_cfg = parse_ws_proxy_config(Some(&format!("socks5h://{socks_addr}")))
        .unwrap()
        .unwrap();
    let _ = connect_ws_with_proxy(
        wss_url.as_str().into_client_request().unwrap(),
        &wss_url,
        Some(&socks5h_cfg),
    )
    .await
    .unwrap_err();

    assert_eq!(
        *socks_target.lock().await,
        (0x03, "msg-frontier.feishu.cn".to_owned(), 443)
    );
    let socks_hello = socks_tls.lock().await.clone();
    assert!(
        socks_hello.len() > 40
            && socks_hello[0] == 0x16
            && socks_hello[1] == 0x03
            && socks_hello[5] == 0x01
    );
    assert!(
        socks_hello
            .windows(b"msg-frontier.feishu.cn".len())
            .any(|w| w == b"msg-frontier.feishu.cn")
    );
}

#[tokio::test]
async fn send_message_sets_reply_in_thread_for_thread_reply_and_false_for_quote() {
    let captured = Arc::new(Mutex::new(Vec::<im::PutMessageRequest>::new()));
    let captured_srv = Arc::clone(&captured);

    let base_url = spawn_mock_http(move |req| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/im/gateway/");
        let pkt = frontier::Packet::decode(req.body.as_slice()).unwrap();
        assert_eq!(pkt.cmd, 5);
        let put = im::PutMessageRequest::decode(pkt.payload.as_slice()).unwrap();
        let cid = put.cid.clone();
        captured_srv.try_lock().unwrap().push(put);

        let resp_body = im::PutMessageResponse {
            message: Some(im::Message {
                id: format!("msg-{cid}"),
                cid,
                create_time_ms: 1_700_000_123_000,
                ..Default::default()
            }),
            ..Default::default()
        };
        let resp_pkt = frontier::Packet {
            cmd: 5,
            status: 200,
            payload: resp_body.encode_to_vec(),
            ..Default::default()
        };
        MockHttpResponse::bytes(200, "application/x-protobuf", resp_pkt.encode_to_vec())
    })
    .await;

    let client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "s1"),
        fast_feishu_config(),
        Arc::new(DynamicRegistry::load_embedded().unwrap()),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &base_url,
        "ws://127.0.0.1:1/ws",
    ));

    // 1. 普通会话话题回复：ReplyMode::Thread + (Some("root-1"), Some("parent-1")), is_thread_chat=false
    //    -> root_id/parent_id 保留且 is_reply_in_thread == true
    client
        .send_message(
            &SendMessageRequest {
                account_id: "work".to_owned(),
                chat_id: "chat-1".to_owned(),
                content: SendContent::Text {
                    text: "in thread".to_owned(),
                    mentions: Vec::new(),
                },
                reply: Some(larkport_types::ReplyTarget {
                    mode: larkport_types::ReplyMode::Thread,
                    target_msg_id: "parent-1".to_owned(),
                }),
            },
            "cid-thread",
            Some("root-1"),
            Some("parent-1"),
            false,
        )
        .await
        .unwrap();

    // 2. 普通会话引用回复：ReplyMode::Quote + (Some("root-1"), Some("parent-1")), is_thread_chat=false
    //    -> 飞书要求必须同时带 root_id 与 parent_id，且 is_reply_in_thread == false
    client
        .send_message(
            &SendMessageRequest {
                account_id: "work".to_owned(),
                chat_id: "chat-1".to_owned(),
                content: SendContent::Text {
                    text: "in quote".to_owned(),
                    mentions: Vec::new(),
                },
                reply: Some(larkport_types::ReplyTarget {
                    mode: larkport_types::ReplyMode::Quote,
                    target_msg_id: "parent-1".to_owned(),
                }),
            },
            "cid-quote",
            Some("root-1"),
            Some("parent-1"),
            false,
        )
        .await
        .unwrap();

    // 3. 话题群发起顶层新话题（reply=None, is_thread_chat=true）-> is_thread_group_topic == true
    client
        .send_message(
            &SendMessageRequest {
                account_id: "work".to_owned(),
                chat_id: "chat-topic".to_owned(),
                content: SendContent::Text {
                    text: "new topic".to_owned(),
                    mentions: Vec::new(),
                },
                reply: None,
            },
            "cid-topic-new",
            None,
            None,
            true,
        )
        .await
        .unwrap();

    // 4. 话题群内即便传入 ReplyMode::Quote 也必须强制走 is_reply_in_thread == true
    client
        .send_message(
            &SendMessageRequest {
                account_id: "work".to_owned(),
                chat_id: "chat-topic".to_owned(),
                content: SendContent::Text {
                    text: "topic reply".to_owned(),
                    mentions: Vec::new(),
                },
                reply: Some(larkport_types::ReplyTarget {
                    mode: larkport_types::ReplyMode::Quote,
                    target_msg_id: "parent-1".to_owned(),
                }),
            },
            "cid-topic-reply",
            Some("root-1"),
            Some("parent-1"),
            true,
        )
        .await
        .unwrap();

    let reqs = captured.lock().await;
    assert_eq!(reqs.len(), 4);

    assert_eq!(reqs[0].root_id, "root-1");
    assert_eq!(reqs[0].parent_id, "parent-1");
    assert!(reqs[0].is_reply_in_thread);
    assert!(!reqs[0].is_thread_group_topic);

    assert_eq!(reqs[1].root_id, "root-1");
    assert_eq!(reqs[1].parent_id, "parent-1");
    assert!(!reqs[1].is_reply_in_thread);
    assert!(!reqs[1].is_thread_group_topic);

    assert_eq!(reqs[2].root_id, "");
    assert_eq!(reqs[2].parent_id, "");
    assert!(!reqs[2].is_reply_in_thread);
    assert!(reqs[2].is_thread_group_topic);

    assert_eq!(reqs[3].root_id, "root-1");
    assert_eq!(reqs[3].parent_id, "parent-1");
    assert!(reqs[3].is_reply_in_thread);
    assert!(!reqs[3].is_thread_group_topic);
}
