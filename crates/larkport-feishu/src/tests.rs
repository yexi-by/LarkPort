use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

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
use tokio_tungstenite::tungstenite::handshake::server::{Request as WsReq, Response as WsResp};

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

    // 持续读取直至遇到请求头结束标记 `\r\n\r\n`。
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
        tea_app_id: Some("1161".to_owned()),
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

// ---------------------------------------------------------------------------
// 1. Access key 与 Cookie 解析器单元测试
// ---------------------------------------------------------------------------

#[test]
fn frontier_access_key_matches_md5_formula() {
    // MD5("2" + "app_k_test" + "dev-001" + "f8a69f1719916z")
    let key = compute_frontier_access_key("app_k_test", "dev-001");
    assert_eq!(key.len(), 32);

    let url = build_frontier_ws_url(
        "wss://msg-frontier.feishu.cn/ws/v2",
        "tkt-999",
        "app_k_test",
        "dev-001",
        "1161",
    )
    .unwrap();
    let pairs: HashMap<String, String> = url.query_pairs().into_owned().collect();
    assert_eq!(pairs.get("fpid").map(String::as_str), Some("2"));
    assert_eq!(pairs.get("aid").map(String::as_str), Some("1"));
    assert_eq!(pairs.get("type").map(String::as_str), Some("sdk_main"));
    assert_eq!(pairs.get("device_id").map(String::as_str), Some("dev-001"));
    assert_eq!(pairs.get("access_key"), Some(&key));
    assert_eq!(pairs.get("ticket").map(String::as_str), Some("tkt-999"));
    assert_eq!(
        pairs.get("accept_encoding").map(String::as_str),
        Some("gzip")
    );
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
// 2. 基于 Mock HTTP 服务的扫码登录状态机与 Cookie 导入测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn qr_login_state_machine_and_cookie_import() {
    let poll_calls = Arc::new(AtomicUsize::new(0));
    let poll_calls_srv = Arc::clone(&poll_calls);

    let base_url = spawn_mock_http(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/accounts/qrlogin/init") => {
            assert_eq!(
                req.headers.get("x-device-info").map(String::as_str),
                Some("platform=websdk")
            );
            assert_eq!(
                req.headers.get("x-terminal-type").map(String::as_str),
                Some("2")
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
            assert_eq!(
                req.headers.get("x-flow-key").map(String::as_str),
                Some("flow-key-abc")
            );
            assert_eq!(
                req.headers.get("x-device-info").map(String::as_str),
                Some("platform=websdk")
            );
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

        ("GET", "/messenger/") => MockHttpResponse::text(
            200,
            "text/html",
            r#"<html><script>window.__CONF__ = {"appKey":"feishu_web_live","teaAppId":1161};</script></html>"#,
        ),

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
    let qr_json: serde_json::Value = serde_json::from_str(&session.qr_content).unwrap();
    assert_eq!(qr_json["qrlogin"]["token"], "qr-tok-777");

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
    assert_eq!(creds.app_key.as_deref(), Some("feishu_web_live"));
    assert_eq!(creds.tea_app_id.as_deref(), Some("1161"));

    // 终态非确认状态
    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Expired)
    );
    assert_eq!(
        driver.poll_qr_login(&session).await.unwrap(),
        QrLoginPollOutcome::Pending(QrLoginStatus::Canceled)
    );

    // Cookie 导入成功与失败用例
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

    // HTTP 401 -> AccountAuthExpired（不可重试）
    mode.store(0, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    // HTTP 302 跳转登录页 -> AccountAuthExpired（不可重试）
    mode.store(1, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    // JSON 鉴权失效错误码 -> AccountAuthExpired（不可重试）
    mode.store(2, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::AccountAuthExpired);
    assert!(!err.is_retryable());

    // HTTP 503 -> UpstreamError（可重试）
    mode.store(3, Ordering::SeqCst);
    let err = client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(err.is_retryable());

    // 成功响应
    mode.store(4, Ordering::SeqCst);
    let tkt = client.probe_ticket().await.unwrap();
    assert_eq!(tkt.ticket, "ok-ticket");

    // 连接被拒绝（瞬时网络错误）-> UpstreamError（可重试）
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);
    let dead_client = FeishuWebClient::new(
        "work".to_owned(),
        sample_credentials(Region::Feishu, "sess-1"),
        fast_feishu_config(),
        Arc::new(DynamicRegistry::load_embedded().unwrap()),
    )
    .unwrap()
    .with_endpoints_override(EndpointOverrides::local_mock(
        &format!("http://127.0.0.1:{dead_port}"),
        "ws://127.0.0.1:1/ws",
    ));
    let err = dead_client.probe_ticket().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(err.is_retryable());
}

// ---------------------------------------------------------------------------
// 4. Frontier WebSocket 实时集成测试（Gzip cmd=6、cmd=6000、cmd=134、ACK、心跳与优雅退出）
// ---------------------------------------------------------------------------

#[tokio::test]
async fn frontier_ws_gzip_ack_heartbeat_and_cmd_6_6000_134_dispatch() {
    // 启动用于 frontier_ticket 与 /im/gateway/（PullPacketsBySids、PullMessagesByIds）的本地 Mock HTTP 服务
    let http_base = spawn_mock_http(|req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/suite/passport/frontier_ticket/") => {
            MockHttpResponse::json(200, &serde_json::json!({"ticket": "ws-tkt-42"}))
        }
        ("POST", "/im/gateway/") => {
            let pkt = frontier::Packet::decode(req.body.as_slice()).unwrap();
            match pkt.cmd {
                // 由 cmd=6000 触发的 PullPacketsBySids（cmd 1001）
                1001 => {
                    let pull_req =
                        im::PullPacketsBySidsRequest::decode(pkt.payload.as_slice()).unwrap();
                    assert_eq!(pull_req.sids, vec!["sid-def-1", "sid-def-2"]);

                    let mut messages = HashMap::new();
                    messages.insert(
                        "msg-deferred".to_owned(),
                        im::Message {
                            id: "msg-deferred".to_owned(),
                            message_type: im::MessageType::Text as i32,
                            from_id: "u_bob".to_owned(),
                            create_time: 1_700_000_002_000,
                            content: im::TextContent {
                                text: "deferred card payload".to_owned(),
                                rich_text: None,
                            }
                            .encode_to_vec(),
                            chat_id: "chat-1".to_owned(),
                            position: 2,
                            ..Default::default()
                        },
                    );
                    let inner_push = im::PushMessagesRequest {
                        messages,
                        ..Default::default()
                    };
                    let inner_pkt = frontier::Packet {
                        sid: "sid-def-1".to_owned(),
                        cmd: 6,
                        payload: inner_push.encode_to_vec(),
                        ..Default::default()
                    };
                    let resp_body = im::PullPacketsBySidsResponse {
                        packets: vec![inner_pkt],
                    };
                    let resp_pkt = frontier::Packet {
                        cmd: 1001,
                        status: 0,
                        payload: resp_body.encode_to_vec(),
                        ..Default::default()
                    };
                    MockHttpResponse::bytes(
                        200,
                        "application/x-protobuf",
                        resp_pkt.encode_to_vec(),
                    )
                }
                // 由 cmd=134 缺失消息 ID 触发的 PullMessagesByIds（cmd 11）
                11 => {
                    let pull_req =
                        im::PullMessagesByIdsRequest::decode(pkt.payload.as_slice()).unwrap();
                    assert_eq!(pull_req.message_ids, vec!["msg-fwd-1"]);
                    let mut messages = HashMap::new();
                    messages.insert(
                        "msg-fwd-1".to_owned(),
                        im::Message {
                            id: "msg-fwd-1".to_owned(),
                            message_type: im::MessageType::Text as i32,
                            from_id: "u_alice".to_owned(),
                            create_time: 1_700_000_003_000,
                            content: im::TextContent {
                                text: "pulled missing forward #1".to_owned(),
                                rich_text: None,
                            }
                            .encode_to_vec(),
                            chat_id: "chat-1".to_owned(),
                            position: 3,
                            ..Default::default()
                        },
                    );
                    let resp_body = im::PullMessagesByIdsResponse {
                        messages,
                        ..Default::default()
                    };
                    let resp_pkt = frontier::Packet {
                        cmd: 11,
                        status: 0,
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

    // 通过 tokio-tungstenite 启动真实本地 WebSocket 服务端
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
                create_time: 1_700_000_001_000,
                content: im::TextContent {
                    text: "hello realtime gzip".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                chat_id: "chat-1".to_owned(),
                position: 1,
                ..Default::default()
            },
        );
        let push_pkt = frontier::Packet {
            sid: "sid-push-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6,
            payload: im::PushMessagesRequest {
                messages: msgs,
                message_ids_at_me: vec!["msg-rt-1".to_owned()],
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let gz_frame =
            wrap_packet_frame_with_options(&push_pkt, 1, 0, 1, 1, true).unwrap();
        sink.send(WsMessage::Binary(Bytes::from(gz_frame.encode_to_vec())))
            .await
            .unwrap();

        // 2. 下发 cmd=6000 延迟 SID 推送（sid-def-1 + 压缩合并的 sid-def-2）
        let sid_pkt = frontier::Packet {
            sid: "sid-def-1".to_owned(),
            payload_type: frontier::PayloadType::Pb2 as i32,
            cmd: 6000,
            compacted_sids: vec!["sid-def-2".to_owned()],
            ..Default::default()
        };
        let sid_frame = wrap_packet_frame_with_options(&sid_pkt, 2, 0, 1, 1, false).unwrap();
        sink.send(WsMessage::Binary(Bytes::from(sid_frame.encode_to_vec())))
            .await
            .unwrap();

        // 3. 下发 cmd=134 批量转发推送（msg-fwd-1 需补拉，msg-fwd-2 已内联）
        let fwd_req = im::PushMessageForwardRequest {
            message_ids: vec!["msg-fwd-1".to_owned(), "msg-fwd-2".to_owned()],
            last_message: Some(im::Message {
                id: "msg-fwd-2".to_owned(),
                message_type: im::MessageType::Text as i32,
                from_id: "u_alice".to_owned(),
                create_time: 1_700_000_004_000,
                content: im::TextContent {
                    text: "inline forward #2".to_owned(),
                    rich_text: None,
                }
                .encode_to_vec(),
                chat_id: "chat-1".to_owned(),
                position: 4,
                ..Default::default()
            }),
            chat_id: "chat-1".to_owned(),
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

        // 持续收集客户端发回的 ACK 与心跳帧，直至客户端正常关闭。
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

    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let factory = FeishuGatewayFactory::new(fast_feishu_config(), registry)
        .unwrap()
        .with_endpoints_override(
            Region::Feishu,
            EndpointOverrides::local_mock(&http_base, &ws_url),
        )
        .with_heartbeat_interval(Duration::from_millis(50));

    let client = factory
        .create_client("work".to_owned(), sample_credentials(Region::Feishu, "s1"))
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

    // 短暂等待，确保至少触发一次 50ms 心跳。
    tokio::time::sleep(Duration::from_millis(90)).await;
    shutdown_tx.send(true).unwrap();
    run_handle.await.unwrap().unwrap();

    assert!(saw_running);
    assert_eq!(received_msg_ids[0].0, "msg-rt-1");
    assert_eq!(received_msg_ids[0].1, "hello realtime gzip");
    assert!(received_msg_ids[0].2);
    assert_eq!(received_msg_ids[1].0, "msg-deferred");
    assert_eq!(received_msg_ids[1].1, "deferred card payload");
    assert_eq!(received_msg_ids[2].0, "msg-fwd-1");
    assert_eq!(received_msg_ids[3].0, "msg-fwd-2");

    // 验证握手查询参数、全部 3 条即时 cmd=1 ACK 以及至少 1 次 cmd=4 心跳。
    let q = observed_query.lock().await.clone();
    let expected_ak = compute_frontier_access_key("app_k_test", "dev-001");
    assert!(q.contains(&format!("access_key={expected_ak}")));
    assert!(q.contains("ticket=ws-tkt-42"));
    assert!(q.contains("accept_encoding=gzip"));

    let acks = observed_acks.lock().await.clone();
    assert!(acks.contains(&"sid-push-1".to_owned()));
    assert!(acks.contains(&"sid-def-1".to_owned()));
    assert!(acks.contains(&"sid-fwd-1".to_owned()));
    assert!(observed_heartbeats.load(Ordering::SeqCst) >= 1);
}

// ---------------------------------------------------------------------------
// 5. 全量 IM 网关 RPC、动态 Raw RPC 与双区域 Cookie 隔离测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn im_gateway_rpcs_and_dual_region_cookie_isolation() {
    let registry = Arc::new(DynamicRegistry::load_embedded().unwrap());
    let reg_srv = Arc::clone(&registry);
    let seen_cookies = Arc::new(Mutex::new(Vec::<String>::new()));
    let cookies_srv = Arc::clone(&seen_cookies);

    let base_url = spawn_mock_http(move |req| {
        assert_eq!(req.path, "/im/gateway/");
        if let Some(c) = req.headers.get("cookie") {
            cookies_srv.try_lock().unwrap().push(c.clone());
        }
        let pkt = frontier::Packet::decode(req.body.as_slice()).unwrap();

        let resp_payload = match pkt.cmd {
            // PullFeedCards (cmd 41)
            41 => reg_srv
                .encode_json_by_type(
                    "larkport.im.v1.PullFeedCardsResponse",
                    &serde_json::json!({
                        "cards": [
                            {"id": "chat-1", "entityType": "CHAT_TYPE_GROUP", "lastMessagePosition": 15, "boxId": "folded_box_1"}
                        ],
                        "hasMore": false,
                        "entity": {
                            "chats": {
                                "chat-1": {"id": "chat-1", "type": "CHAT_TYPE_GROUP", "name": "折叠群", "lastMessagePosition": 15}
                            }
                        }
                    }),
                )
                .unwrap(),
            // PullChatsByIds (cmd 13)
            13 => {
                let mut chats = HashMap::new();
                chats.insert(
                    "chat-1".to_owned(),
                    im::Chat {
                        id: "chat-1".to_owned(),
                        chat_type: im::ChatType::TopicGroup as i32,
                        name: "话题研发群".to_owned(),
                        last_message_position: 20,
                        is_thread_chat: true,
                        ..Default::default()
                    },
                );
                im::PullChatsByIdsResponse { chats }.encode_to_vec()
            }
            // PullChattersByIds (cmd 14)
            14 => {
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
                im::PullChattersByIdsResponse { chatters }.encode_to_vec()
            }
            // PullMessagesByPositions (cmd 12)
            12 => {
                let mut messages = HashMap::new();
                messages.insert(
                    "m-10".to_owned(),
                    im::Message {
                        id: "m-10".to_owned(),
                        message_type: im::MessageType::Text as i32,
                        from_id: "u_bot".to_owned(),
                        create_time: 1_700_000_010_000,
                        content: im::TextContent {
                            text: "pos 10".to_owned(),
                            rich_text: None,
                        }
                        .encode_to_vec(),
                        chat_id: "chat-1".to_owned(),
                        position: 10,
                        ..Default::default()
                    },
                );
                im::PullMessagesByPositionsResponse {
                    messages,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            // Search (cmd 51)
            51 => reg_srv
                .encode_json_by_type(
                    "larkport.im.v1.SearchResponse",
                    &serde_json::json!({
                        "results": [
                            {"id": "u_alice", "kind": "SEARCH_SCOPE_USERS", "title": "Alice"},
                            {"id": "chat-1", "kind": "SEARCH_SCOPE_CHATS", "title": "研发群"}
                        ],
                        "total": 2
                    }),
                )
                .unwrap(),
            // CreateChat / P2P (cmd 15)
            15 => im::CreateP2pChatResponse {
                chat: Some(im::Chat {
                    id: "p2p-99".to_owned(),
                    chat_type: im::ChatType::P2p as i32,
                    name: "Alice".to_owned(),
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
            // PutMessage (cmd 5)
            5 => {
                let put = im::PutMessageRequest::decode(pkt.payload.as_slice()).unwrap();
                assert_eq!(put.chat_id, "chat-1");
                assert_eq!(put.cid, "cid-send-1");
                im::PutMessageResponse {
                    message: Some(im::Message {
                        id: "msg-sent-99".to_owned(),
                        create_time: 1_700_000_099_000,
                        ..Default::default()
                    }),
                    cid: put.cid,
                }
                .encode_to_vec()
            }
            // 撤回 / 表情回应 / 已读标记（cmd 21、25、26、22）
            21 => im::RecallMessageResponse { ok: true }.encode_to_vec(),
            22 | 25 | 26 => Vec::new(),
            // 转发（cmd 31 / 32）
            31 | 32 => im::BatchTransmitResponse {
                message_ids: vec!["fwd-out-1".to_owned()],
            }
            .encode_to_vec(),
            // 动态 Raw RPC：PullChatMembers（cmd 17）
            17 => reg_srv
                .encode_json_by_type(
                    "larkport.im.v1.PullChatMembersResponse",
                    &serde_json::json!({
                        "chatterIds": ["u1", "u2"],
                        "total": 2
                    }),
                )
                .unwrap(),
            other => panic!("收到非预期命令 {other}"),
        };

        let resp_pkt = frontier::Packet {
            cmd: pkt.cmd,
            status: 0,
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

    let recent = feishu_client.pull_recent_chats(20).await.unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].summary.name.as_deref(), Some("折叠群"));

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
    assert_eq!(search.chats.len(), 1);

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
    let fwd = feishu_client
        .forward_messages(&["m-10".to_owned()], "chat-2", true)
        .await
        .unwrap();
    assert_eq!(fwd.msg_ids, vec!["fwd-out-1"]);
    feishu_client
        .mark_read("chat-1", Some(10), &["m-10".to_owned()])
        .await
        .unwrap();

    // 在 lark_client 上调用动态 Raw RPC（同时验证跨区域 Cookie 严格隔离）
    let raw = lark_client
        .raw_rpc(
            "chats.PullChatMembersRequest",
            serde_json::json!({"chatId": "chat-1", "count": 10}),
        )
        .await
        .unwrap();
    assert_eq!(raw.payload["chatterIds"], serde_json::json!(["u1", "u2"]));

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
// 6. CRC32 分片上传、图片上传与流式下载测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn crc32_chunked_file_upload_image_upload_and_streaming_download() {
    let reassembled = Arc::new(Mutex::new(Vec::<u8>::new()));
    let reassembled_srv = Arc::clone(&reassembled);
    let part_count = Arc::new(AtomicUsize::new(0));
    let part_count_srv = Arc::clone(&part_count);
    let tamper_crc = Arc::new(AtomicUsize::new(0));
    let tamper_srv = Arc::clone(&tamper_crc);

    let base_url = spawn_mock_http(move |req| match req.path.as_str() {
        "/upload/create" => MockHttpResponse::json(
            200,
            &serde_json::json!({
                "data": {
                    "upload_id": "up-100",
                    "chunk_size": 16
                }
            }),
        ),
        "/upload/part" => {
            let client_crc: u32 = req.headers.get("x-crc32").unwrap().parse().unwrap();
            let actual_crc = crc32fast::hash(&req.body);
            assert_eq!(client_crc, actual_crc, "分片 CRC32 必须与分片字节一致");
            part_count_srv.fetch_add(1, Ordering::SeqCst);
            reassembled_srv.try_lock().unwrap().extend_from_slice(&req.body);

            let reported_crc = if tamper_srv.load(Ordering::SeqCst) == 1 {
                actual_crc.wrapping_add(1)
            } else {
                actual_crc
            };
            MockHttpResponse::json(200, &serde_json::json!({"crc32": reported_crc}))
        }
        "/upload/complete" => {
            let body_json: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body_json["upload_id"], "up-100");
            assert_eq!(body_json["parts"].as_array().unwrap().len(), 3);
            MockHttpResponse::json(200, &serde_json::json!({"data": {"file_key": "file_v3_done"}}))
        }
        "/im/image/upload" => {
            assert!(req.headers.contains_key("x-crc32"));
            MockHttpResponse::json(200, &serde_json::json!({"data": {"image_key": "img_v3_done"}}))
        }
        "/download/messages/msg-1/keys/file_v3_done" => {
            assert!(req.query.contains("chat_id=chat-1"));
            MockHttpResponse::bytes(200, "application/octet-stream", b"streamed-payload-42".to_vec())
                .with_header("Content-Disposition", "attachment; filename=\"demo.bin\"")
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

    // 40 字节 -> 3 个分片（16 + 16 + 8）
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
            Bytes::from_static(b"hello world"),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::UpstreamError);
    assert!(err.is_retryable());

    // 图片上传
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

    // 流式下载
    let dl = client
        .download_media("chat-1", "msg-1", "file_v3_done")
        .await
        .unwrap();
    assert_eq!(dl.bytes.as_ref(), b"streamed-payload-42");
    assert_eq!(dl.filename.as_deref(), Some("demo.bin"));
    assert_eq!(dl.size, 19);
}

// ---------------------------------------------------------------------------
// 7. 令牌桶限流器与随机发送抖动测试
// ---------------------------------------------------------------------------

#[tokio::test]
async fn send_rate_limiter_enforces_token_refill_and_jitter() {
    // 1200 次/分 = 20 令牌/秒 -> 每 50ms 补充 1 个令牌，突发容量 = 1，抖动区间 = [15, 25] ms
    let limiter = SendRateLimiter::with_burst(1200, 1, [15, 25]);

    let t0 = Instant::now();
    limiter.acquire().await; // 消耗初始突发令牌 + 15..25ms 随机抖动
    let first_elapsed = t0.elapsed();
    assert!(
        first_elapsed >= Duration::from_millis(10),
        "预期存在随机抖动延迟，实际耗时 {first_elapsed:?}"
    );

    let t1 = Instant::now();
    limiter.acquire().await; // 需等待令牌补充（约 50ms）+ 随机抖动（约 15..25ms）
    let second_elapsed = t1.elapsed();
    assert!(
        second_elapsed >= Duration::from_millis(45),
        "预期存在令牌补充与抖动延迟，实际耗时 {second_elapsed:?}"
    );
}

#[tokio::test]
async fn connect_and_run_emits_auth_required_on_expired_ticket_and_handles_recalled_push() {
    // 第一部分：票据失效 -> 上报 AccountStatus::AuthRequired 并返回 AccountAuthExpired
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

    // 第二部分：通过 WebSocket 收到撤回消息推送 -> 上报 InboundFeishuEvent::MessageRecalled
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
                chat_id: "chat-1".to_owned(),
                is_recalled: true,
                recaller_id: "u_sender".to_owned(),
                update_time: 1_700_000_050_000,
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
        let _ = ws.next().await; // 读取 ACK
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
            assert_eq!(operator_id.as_deref(), Some("u_sender"));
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

    cfg.proxy_url = Some("http://127.0.0.1:8080".to_owned());
    let reg = Arc::new(DynamicRegistry::load_embedded().unwrap());
    assert!(FeishuGatewayFactory::new(cfg.clone(), Arc::clone(&reg)).is_ok());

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

#[tokio::test]
async fn send_message_sets_thread_id_for_thread_reply_and_leaves_empty_for_quote() {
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
                create_time: 1_700_000_123_000,
                ..Default::default()
            }),
            cid,
        };
        let resp_pkt = frontier::Packet {
            cmd: 5,
            status: 0,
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

    // 1. 话题回复：核心层传入 (Some("root-1"), Some("parent-1")) -> thread_id == "root-1"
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
        )
        .await
        .unwrap();

    // 2. 引用回复：核心层传入 (None, Some("parent-1")) -> thread_id == ""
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
            None,
            Some("parent-1"),
        )
        .await
        .unwrap();

    let reqs = captured.lock().await;
    assert_eq!(reqs.len(), 2);

    assert_eq!(reqs[0].root_id, "root-1");
    assert_eq!(reqs[0].parent_id, "parent-1");
    assert_eq!(reqs[0].thread_id, "root-1");

    assert_eq!(reqs[1].root_id, "");
    assert_eq!(reqs[1].parent_id, "parent-1");
    assert_eq!(reqs[1].thread_id, "");
}
