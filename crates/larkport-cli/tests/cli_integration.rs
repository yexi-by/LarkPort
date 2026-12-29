use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Multipart, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use larkport_cli::commands::CliContext;
use larkport_cli::error::exit_code;
use larkport_cli::output::CliIo;
use larkport_cli::run_with_args;
use larkport_cli::sse::WatchTiming;
use larkport_types::{
    AccountStatus, AccountSummary, AccountsResponse, ApiErrorResponse, ChatDetail,
    ChatListResponse, ChatSummary, ChatType, ChatterType, CookieImportRequest, CreateP2pRequest,
    CreateP2pResponse, DeliveryMode, ErrorCode, EventEnvelope, ForwardRequest, ForwardResponse,
    HealthResponse, HistoryResponse, MarkReadRequest, MediaDownloadQuery, MediaUploadResponse,
    MessageContent, MessageFlags, MessageType, NormalizedMessage, OkResponse, QrLoginPollResponse,
    QrLoginStartRequest, QrLoginStartResponse, QrLoginStatus, RawRpcRequest, RawRpcResponse,
    ReactionRequest, RecallRequest, Region, SearchResponse, SearchUserHit, SendContent,
    SendMessageRequest, SendMessageResponse, SenderSummary, StatusResponse, ThreadInfo,
    ThreadScope,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

const VALID_TOKEN: &str = "lp_test_super_secret_token_0123456789";

#[derive(Debug, Default)]
struct MockState {
    recorded_auth_headers: Vec<Option<String>>,
    recorded_idempotency_keys: Vec<Option<String>>,
    recorded_sends: Vec<SendMessageRequest>,
    recorded_uploads: Vec<(String, String, String, String, Vec<u8>)>,
    recorded_queries: Vec<(String, HashMap<String, String>)>,
    recorded_forwards: Vec<ForwardRequest>,
    recorded_reads: Vec<(String, MarkReadRequest)>,
    recorded_raw_rpcs: Vec<RawRpcRequest>,
    recorded_recalls: Vec<(String, RecallRequest)>,
    recorded_reactions_added: Vec<(String, ReactionRequest)>,
    recorded_reactions_removed: Vec<(String, String, String)>,
    recorded_deletes: Vec<(String, bool)>,
    recorded_reconnects: Vec<String>,
    qr_poll_count: usize,
    qr_expire_mode: bool,
    health_ok: bool,
}

type SharedState = Arc<Mutex<MockState>>;

fn sample_account(id: &str, region: Region) -> AccountSummary {
    AccountSummary {
        account_id: id.to_owned(),
        region,
        user_id: Some("u_7001".to_owned()),
        user_name: Some("测试账号".to_owned()),
        status: AccountStatus::Running,
        last_error: None,
        updated_at: Utc::now(),
    }
}

fn sample_message(
    msg_id: &str,
    chat_id: &str,
    text: &str,
    topic_anchor: Option<&str>,
) -> NormalizedMessage {
    NormalizedMessage {
        cid: None,
        updated_at: None,
        msg_id: msg_id.to_owned(),
        position: Some(42),
        created_at: Utc::now(),
        msg_type: MessageType::Text,
        chat: ChatSummary {
            chat_id: chat_id.to_owned(),
            chat_type: if topic_anchor.is_some() {
                ChatType::TopicGroup
            } else {
                ChatType::Group
            },
            is_thread_chat: topic_anchor.is_some(),
            is_self_chat: false,
            name: Some("研发群".to_owned()),
        },
        sender: SenderSummary {
            user_id: "u_sender".to_owned(),
            name: Some("张三".to_owned()),
            chatter_type: ChatterType::User,
            is_self: false,
        },
        flags: MessageFlags {
            at_me: true,
            sent_by_larkport: false,
            recalled: false,
        },
        thread: ThreadInfo {
            scope: if topic_anchor.is_some() {
                ThreadScope::Topic
            } else {
                ThreadScope::Chat
            },
            reply_anchor: topic_anchor.map(str::to_owned),
            root_id: topic_anchor.map(str::to_owned),
            parent_id: None,
        },
        content: MessageContent {
            title: None,
            text: text.to_owned(),
            mentions: vec![],
            attachments: vec![],
            card: None,
            merge_forward: None,
        },
    }
}

fn sample_event(seq_id: u64, text: &str) -> EventEnvelope {
    EventEnvelope::message_received(
        seq_id,
        "work",
        Region::Feishu,
        DeliveryMode::Realtime,
        sample_message(&format!("m_{seq_id}"), "c_100", text, None),
    )
}

fn check_auth(headers: &HeaderMap, state: &SharedState) -> Result<(), Response> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    state
        .lock()
        .unwrap()
        .recorded_auth_headers
        .push(auth.clone());

    match auth.as_deref() {
        Some(h) if h == format!("Bearer {VALID_TOKEN}") => Ok(()),
        Some("Bearer forbidden_token") => Err((
            StatusCode::FORBIDDEN,
            Json(ApiErrorResponse::new(
                ErrorCode::Forbidden,
                "令牌无权访问",
                false,
                None,
            )),
        )
            .into_response()),
        _ => Err((
            StatusCode::UNAUTHORIZED,
            Json(ApiErrorResponse::new(
                ErrorCode::Unauthorized,
                "缺少或无效的 Bearer 令牌",
                false,
                None,
            )),
        )
            .into_response()),
    }
}

async fn spawn_mock_api_server() -> (SocketAddr, SharedState) {
    let state = Arc::new(Mutex::new(MockState {
        health_ok: true,
        ..MockState::default()
    }));

    let app = Router::new()
        .route(
            "/api/v1/health",
            get(|State(st): State<SharedState>, headers: HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                st.lock().unwrap().recorded_auth_headers.push(auth);
                let ok = st.lock().unwrap().health_ok;
                Json(HealthResponse {
                    ok,
                    version: "0.1.0-mock".to_owned(),
                })
            }),
        )
        .route(
            "/api/v1/status",
            get(|State(st): State<SharedState>, headers: HeaderMap| async move {
                if let Err(resp) = check_auth(&headers, &st) {
                    return resp;
                }
                Json(StatusResponse {
                    version: "0.1.0-mock".to_owned(),
                    uptime_sec: 3600,
                    latest_seq_id: 99,
                    accounts: vec![sample_account("work", Region::Feishu)],
                })
                .into_response()
            }),
        )
        .route(
            "/api/v1/accounts",
            get(|State(st): State<SharedState>, headers: HeaderMap| async move {
                if let Err(resp) = check_auth(&headers, &st) {
                    return resp;
                }
                Json(AccountsResponse {
                    accounts: vec![
                        sample_account("work", Region::Feishu),
                        sample_account("intl", Region::Lark),
                    ],
                })
                .into_response()
            }),
        )
        .route(
            "/api/v1/accounts/{account_id}/qr-login/start",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(account_id): AxumPath<String>,
                 Json(req): Json<QrLoginStartRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let mut guard = st.lock().unwrap();
                    guard.qr_poll_count = 0;
                    Json(QrLoginStartResponse {
                        session_id: format!("sess_{account_id}_{}", req.region),
                        qr_content: format!(r#"{{"qrlogin":{{"token":"qr_{account_id}"}}}}"#),
                        expires_in: 120,
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/accounts/{account_id}/qr-login/{session_id}",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath((account_id, session_id)): AxumPath<(String, String)>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let mut guard = st.lock().unwrap();
                    guard
                        .recorded_queries
                        .push(("qr_poll".to_owned(), q));
                    guard.qr_poll_count += 1;
                    let count = guard.qr_poll_count;
                    let expire = guard.qr_expire_mode;
                    drop(guard);

                    let body = if expire {
                        QrLoginPollResponse {
                            session_id,
                            status: QrLoginStatus::Expired,
                            account: None,
                            message: Some("二维码已超时".to_owned()),
                        }
                    } else if count == 1 {
                        QrLoginPollResponse {
                            session_id,
                            status: QrLoginStatus::Waiting,
                            account: None,
                            message: None,
                        }
                    } else if count == 2 {
                        QrLoginPollResponse {
                            session_id,
                            status: QrLoginStatus::Scanned,
                            account: None,
                            message: None,
                        }
                    } else {
                        QrLoginPollResponse {
                            session_id,
                            status: QrLoginStatus::Confirmed,
                            account: Some(sample_account(&account_id, Region::Feishu)),
                            message: None,
                        }
                    };
                    Json(body).into_response()
                },
            ),
        )
        .route(
            "/api/v1/accounts/{account_id}/cookie-import",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(account_id): AxumPath<String>,
                 Json(req): Json<CookieImportRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    Json(sample_account(&account_id, req.region)).into_response()
                },
            ),
        )
        .route(
            "/api/v1/accounts/{account_id}/reconnect",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(account_id): AxumPath<String>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_reconnects.push(account_id);
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/accounts/{account_id}",
            delete(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(account_id): AxumPath<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let purge = q.get("purge_data").is_some_and(|v| v == "true");
                    st.lock().unwrap().recorded_deletes.push((account_id, purge));
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/chats",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    if q.get("account").map(String::as_str) == Some("expired_acc") {
                        return (
                            StatusCode::CONFLICT,
                            Json(ApiErrorResponse::new(
                                ErrorCode::AccountAuthExpired,
                                "账号 expired_acc 需要重新登录",
                                false,
                                Some(serde_json::json!({"account_id": "expired_acc"})),
                            )),
                        )
                            .into_response();
                    }
                    st.lock().unwrap().recorded_queries.push(("chats".to_owned(), q));
                    Json(ChatListResponse {
                        chats: vec![ChatDetail {
                            summary: ChatSummary {
                                chat_id: "c_100".to_owned(),
                                chat_type: ChatType::Group,
                                is_thread_chat: false,
                                is_self_chat: false,
                                name: Some("订单研发群".to_owned()),
                            },
                            last_position: 120,
                            updated_at: Utc::now(),
                        }],
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/chats/{chat_id}/messages",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(chat_id): AxumPath<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_queries.push(("history".to_owned(), q));
                    Json(HistoryResponse {
                        chat_id: chat_id.clone(),
                        messages: vec![sample_message("m_hist_1", &chat_id, "历史消息", None)],
                        has_more: true,
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/messages/{msg_id}",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(msg_id): AxumPath<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_queries.push(("get_message".to_owned(), q));
                    if msg_id == "m_topic_child" {
                        Json(sample_message(
                            &msg_id,
                            "c_topic_99",
                            "话题子消息",
                            Some("m_topic_root"),
                        ))
                        .into_response()
                    } else {
                        Json(sample_message(&msg_id, "c_normal", "普通消息", None)).into_response()
                    }
                },
            ),
        )
        .route(
            "/api/v1/search",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_queries.push(("search".to_owned(), q));
                    Json(SearchResponse {
                        users: vec![SearchUserHit {
                            user_id: "u_1".to_owned(),
                            name: "张三".to_owned(),
                            chatter_type: ChatterType::User,
                        }],
                        chats: vec![],
                        messages: vec![],
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/chats/p2p",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Json(req): Json<CreateP2pRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    Json(CreateP2pResponse {
                        chat_id: format!("p2p_{}", req.user_id),
                        chat: ChatDetail {
                            summary: ChatSummary {
                                chat_id: format!("p2p_{}", req.user_id),
                                chat_type: ChatType::P2p,
                                is_thread_chat: false,
                                is_self_chat: false,
                                name: Some("私聊".to_owned()),
                            },
                            last_position: 1,
                            updated_at: Utc::now(),
                        },
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/media/upload",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 mut multipart: Multipart| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let mut account_id = String::new();
                    let mut kind = String::new();
                    let mut filename = String::new();
                    let mut mime = String::new();
                    let mut file_bytes = Vec::new();

                    while let Ok(Some(field)) = multipart.next_field().await {
                        let name = field.name().unwrap_or("").to_owned();
                        match name.as_str() {
                            "account_id" => account_id = field.text().await.unwrap_or_default(),
                            "kind" => kind = field.text().await.unwrap_or_default(),
                            "file" => {
                                filename = field.file_name().unwrap_or("").to_owned();
                                mime = field.content_type().unwrap_or("").to_owned();
                                file_bytes = field.bytes().await.unwrap_or_default().to_vec();
                            }
                            _ => {}
                        }
                    }

                    let size = file_bytes.len() as u64;
                    st.lock().unwrap().recorded_uploads.push((
                        account_id,
                        kind.clone(),
                        filename.clone(),
                        mime.clone(),
                        file_bytes,
                    ));

                    let media_key = format!("{kind}_key_uploaded_987");
                    Json(MediaUploadResponse {
                        media_key,
                        filename,
                        size,
                        mime,
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/media/download",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Query(q): Query<MediaDownloadQuery>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let payload = format!("media:{}:{}:{}", q.chat_id, q.msg_id, q.media_key);
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/pdf")
                        .header(
                            "content-disposition",
                            r#"attachment; filename="____.pdf"; filename*=UTF-8''%E6%B5%8B%E8%AF%95%E6%8A%A5%E5%91%8A.pdf"#,
                        )
                        .body(Body::from(payload))
                        .unwrap()
                },
            ),
        )
        .route(
            "/api/v1/messages/send",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Json(req): Json<SendMessageRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let idem = headers
                        .get("idempotency-key")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let mut guard = st.lock().unwrap();
                    guard.recorded_idempotency_keys.push(idem);
                    guard.recorded_sends.push(req);
                    Json(SendMessageResponse {
                        msg_id: "m_sent_777".to_owned(),
                        cid: "cid_777".to_owned(),
                        sent_at: Utc::now(),
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/messages/{msg_id}/recall",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(msg_id): AxumPath<String>,
                 Json(req): Json<RecallRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    if msg_id == "missing_msg" {
                        return (
                            StatusCode::NOT_FOUND,
                            Json(ApiErrorResponse::new(
                                ErrorCode::NotFound,
                                "未找到指定消息",
                                false,
                                None,
                            )),
                        )
                            .into_response();
                    }
                    st.lock().unwrap().recorded_recalls.push((msg_id, req));
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/messages/{msg_id}/reactions",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(msg_id): AxumPath<String>,
                 Json(req): Json<ReactionRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_reactions_added.push((msg_id, req));
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/messages/{msg_id}/reactions/{reaction}",
            delete(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath((msg_id, reaction)): AxumPath<(String, String)>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let account_id = q.get("account_id").cloned().unwrap_or_default();
                    st.lock()
                        .unwrap()
                        .recorded_reactions_removed
                        .push((msg_id, reaction, account_id));
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/messages/forward",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Json(req): Json<ForwardRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_forwards.push(req);
                    Json(ForwardResponse {
                        msg_ids: vec!["m_fwd_1".to_owned()],
                        sent_at: Utc::now(),
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/chats/{chat_id}/read",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 AxumPath(chat_id): AxumPath<String>,
                 Json(req): Json<MarkReadRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock().unwrap().recorded_reads.push((chat_id, req));
                    Json(OkResponse::ok()).into_response()
                },
            ),
        )
        .route(
            "/api/v1/raw/rpc",
            post(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Json(req): Json<RawRpcRequest>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    let cmd = req.command.clone();
                    st.lock().unwrap().recorded_raw_rpcs.push(req);
                    Json(RawRpcResponse {
                        command: cmd,
                        status: 0,
                        payload: serde_json::json!({"members": ["u_1", "u_2"]}),
                    })
                    .into_response()
                },
            ),
        )
        .route(
            "/api/v1/events/replay",
            get(
                |State(st): State<SharedState>,
                 headers: HeaderMap,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Err(resp) = check_auth(&headers, &st) {
                        return resp;
                    }
                    st.lock()
                        .unwrap()
                        .recorded_queries
                        .push(("replay".to_owned(), q.clone()));

                    let ev1 = sample_event(201, "回放第一条");
                    let ev2 = sample_event(202, "回放第二条");

                    if q.get("format").map(String::as_str) == Some("ndjson") {
                        let body = format!(
                            "{}\n{}\n",
                            serde_json::to_string(&ev1).unwrap(),
                            serde_json::to_string(&ev2).unwrap()
                        );
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/x-ndjson")
                            .body(Body::from(body))
                            .unwrap()
                    } else {
                        Json(larkport_types::EventReplayResponse {
                            events: vec![ev1, ev2],
                            latest_seq_id: 202,
                        })
                        .into_response()
                    }
                },
            ),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, state)
}

fn empty_env_ctx() -> CliContext {
    CliContext::with_env(|_| None)
}

fn map_env_ctx(vars: HashMap<String, String>) -> CliContext {
    CliContext::with_env(move |k| vars.get(k).cloned())
}

#[tokio::test]
async fn config_lifecycle_redaction_and_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("nested").join("config.toml");
    let cfg_str = cfg_path.to_string_lossy().into_owned();
    let ctx = empty_env_ctx();

    // 1. 初始化配置（config init）
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "init",
            "--profile",
            "prod",
            "--url",
            "http://prod.local:8787/",
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let init_json: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(init_json["profile"], "prod");
    assert_eq!(init_json["settings"]["url"], "http://prod.local:8787");
    assert!(
        !out.as_string().contains(VALID_TOKEN),
        "脱敏后的 init 输出中不应出现明文令牌"
    );

    // 2. 未传 --force 再次执行 config init 应以退出码 2 失败
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "init",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "INVALID_ARGUMENT");

    // 3. 通过 config set 创建第二个配置方案
    let (mut io, _out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "set",
            "--profile",
            "staging",
            "--url",
            "http://staging.local:8787",
            "--token",
            "lp_staging_secret_abcdef1234",
            "--account",
            "stage_acc",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());

    // 4. config show 默认脱敏令牌，传入 --reveal 后展示明文
    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "show",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS);
    assert!(!out.as_string().contains(VALID_TOKEN));
    assert!(!out.as_string().contains("lp_staging_secret_abcdef1234"));

    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "show",
            "--reveal",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS);
    assert!(out.as_string().contains(VALID_TOKEN));
    assert!(out.as_string().contains("lp_staging_secret_abcdef1234"));

    // 5. config use 切换当前生效的 default_profile
    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &cfg_str,
            "config",
            "use",
            "staging",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS);
    let use_json: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(use_json["default_profile"], "staging");

    // 6. 参数优先级：命令行参数 > 环境变量 > config.toml 当前配置方案
    let (addr, state) = spawn_mock_api_server().await;
    let mock_url = format!("http://{addr}");
    let env_ctx = map_env_ctx(HashMap::from([
        ("LARKPORT_CONFIG".to_owned(), cfg_str.clone()),
        (
            "LARKPORT_URL".to_owned(),
            "http://env-should-be-overridden.invalid".to_owned(),
        ),
        ("LARKPORT_TOKEN".to_owned(), VALID_TOKEN.to_owned()),
        ("LARKPORT_ACCOUNT".to_owned(), "env_acc".to_owned()),
    ]));

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "chats",
            "--url",
            &mock_url,
            "--account",
            "flag_acc",
            "--json",
        ],
        &mut io,
        &env_ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    assert!(err.as_string().is_empty());
    let chats_json: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(chats_json["chats"][0]["chat_id"], "c_100");

    let guard = state.lock().unwrap();
    assert_eq!(
        guard.recorded_auth_headers.last().unwrap().as_deref(),
        Some(format!("Bearer {VALID_TOKEN}").as_str())
    );
    let (_, q) = guard.recorded_queries.last().unwrap();
    assert_eq!(q.get("account").map(String::as_str), Some("flag_acc"));
}

#[tokio::test]
async fn exit_codes_health_auth_expired_network_and_validation() {
    let (addr, state) = spawn_mock_api_server().await;
    let url = format!("http://{addr}");
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let ctx = empty_env_ctx();

    // 退出码 0：公开接口 /health 无需令牌即可访问，且不发送 Authorization 请求头
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "health",
            "--url",
            &url,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let health: HealthResponse = serde_json::from_str(out.as_string().trim()).unwrap();
    assert!(health.ok);
    assert_eq!(
        state.lock().unwrap().recorded_auth_headers.last().unwrap(),
        &None
    );

    // 退出码 2：访问受保护接口时缺少令牌
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &url,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "INVALID_ARGUMENT");

    // 退出码 2：clap 参数解析错误
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        ["larkport", "send", "--chat", "c1", "--json"],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "INVALID_ARGUMENT");

    // 退出码 3：HTTP 401 未授权
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &url,
            "--token",
            "wrong_token",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::AUTH_FAILURE);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "UNAUTHORIZED");

    // 退出码 3：HTTP 403 禁止访问
    let (mut io, _out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &url,
            "--token",
            "forbidden_token",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::AUTH_FAILURE);
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "FORBIDDEN");

    // 退出码 4：飞书账号会话失效（ACCOUNT_AUTH_EXPIRED）
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "chats",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "expired_acc",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::ACCOUNT_AUTH_EXPIRED);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "ACCOUNT_AUTH_EXPIRED");

    // 退出码 1：业务错误（404 NOT_FOUND）
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "recall",
            "missing_msg",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::BUSINESS_OR_UPSTREAM);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "NOT_FOUND");

    // 退出码 5：网络故障或服务端不可达
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &format!("http://{closed_addr}"),
            "--token",
            VALID_TOKEN,
            "--timeout",
            "2",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::NETWORK_UNREACHABLE);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "NETWORK_UNREACHABLE");
}

#[tokio::test]
async fn login_qr_renders_to_stderr_polls_to_confirmation_and_keeps_json_stdout_clean() {
    let (addr, state) = spawn_mock_api_server().await;
    let url = format!("http://{addr}");
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let ctx = empty_env_ctx();

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "login",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--region",
            "feishu",
            "--poll-wait",
            "1",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());

    // 二维码半块字符与状态提示必须仅输出到 stderr。
    let stderr_str = err.as_string();
    assert!(
        stderr_str.chars().any(|c| matches!(c, '█' | '▀' | '▄')),
        "期望在 stderr 输出 UTF-8 半块字符二维码"
    );
    assert!(stderr_str.contains("正在等待扫描二维码"));
    assert!(stderr_str.contains("二维码已扫描"));
    assert!(stderr_str.contains("登录已确认"));

    // stdout 必须严格为单个合法 JSON 对象，且不包含任何二维码字符。
    let stdout_str = out.as_string();
    assert!(!stdout_str.contains('█'));
    let parsed: QrLoginPollResponse = serde_json::from_str(stdout_str.trim()).unwrap();
    assert_eq!(parsed.status, QrLoginStatus::Confirmed);
    assert_eq!(parsed.account.unwrap().account_id, "work");
    assert_eq!(state.lock().unwrap().qr_poll_count, 3);

    // Cookie 导入登录分支
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "login",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "intl",
            "--region",
            "lark",
            "--cookie",
            "session=s1; passport_web_did=d1",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let summary: AccountSummary = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(summary.account_id, "intl");
    assert_eq!(summary.region, Region::Lark);

    // 二维码过期应返回退出码 1
    state.lock().unwrap().qr_expire_mode = true;
    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "login",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--poll-wait",
            "1",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::BUSINESS_OR_UPSTREAM);
    assert!(out.as_string().is_empty());
}

#[tokio::test]
async fn send_file_and_image_uploads_multipart_then_sends_with_idempotency_key() {
    let (addr, state) = spawn_mock_api_server().await;
    let url = format!("http://{addr}");
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let pdf_path = dir.path().join("report.pdf");
    std::fs::write(&pdf_path, b"%PDF-1.7 mock file payload").unwrap();
    let png_path = dir.path().join("shot.png");
    std::fs::write(&png_path, b"\x89PNG\r\n\x1a\nmockpng").unwrap();

    let ctx = empty_env_ctx();

    // 1. 发送文件（send --file）
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "send",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--chat",
            "c_100",
            "--file",
            pdf_path.to_str().unwrap(),
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let resp: SendMessageResponse = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(resp.msg_id, "m_sent_777");

    // 2. 发送图片（send --image）
    let (mut io, _out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "send",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--chat",
            "c_100",
            "--image",
            png_path.to_str().unwrap(),
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());

    {
        let guard = state.lock().unwrap();
        assert_eq!(guard.recorded_uploads.len(), 2);
        assert_eq!(guard.recorded_uploads[0].0, "work");
        assert_eq!(guard.recorded_uploads[0].1, "file");
        assert_eq!(guard.recorded_uploads[0].2, "report.pdf");
        assert_eq!(guard.recorded_uploads[0].3, "application/pdf");
        assert_eq!(guard.recorded_uploads[0].4, b"%PDF-1.7 mock file payload");

        assert_eq!(guard.recorded_uploads[1].1, "image");
        assert_eq!(guard.recorded_uploads[1].2, "shot.png");
        assert_eq!(guard.recorded_uploads[1].3, "image/png");

        assert_eq!(guard.recorded_sends.len(), 2);
        match &guard.recorded_sends[0].content {
            SendContent::File {
                media_key,
                filename,
                size,
                mime,
            } => {
                assert_eq!(media_key, "file_key_uploaded_987");
                assert_eq!(filename, "report.pdf");
                assert_eq!(*size, Some(26));
                assert_eq!(mime.as_deref(), Some("application/pdf"));
            }
            other => panic!("期望得到 SendContent::File，实际为 {other:?}"),
        }
        match &guard.recorded_sends[1].content {
            SendContent::Image { media_key } => {
                assert_eq!(media_key, "image_key_uploaded_987");
            }
            other => panic!("期望得到 SendContent::Image，实际为 {other:?}"),
        }

        // 校验每次发送均生成了互不相同的 UUID Idempotency-Key 请求头
        assert_eq!(guard.recorded_idempotency_keys.len(), 2);
        let k1 = guard.recorded_idempotency_keys[0].as_deref().unwrap();
        let k2 = guard.recorded_idempotency_keys[1].as_deref().unwrap();
        assert!(uuid::Uuid::parse_str(k1).is_ok());
        assert!(uuid::Uuid::parse_str(k2).is_ok());
        assert_ne!(k1, k2);
    }

    let (mut io, _out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "send",
            "--chat",
            "chat-media",
            "--user-card",
            "7663347550153362389",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());

    let guard = state.lock().unwrap();
    assert_eq!(guard.recorded_sends.len(), 3);
    match &guard.recorded_sends[2].content {
        SendContent::ShareUser { user_id } => {
            assert_eq!(user_id, "7663347550153362389");
        }
        other => panic!("期望得到 SendContent::ShareUser，实际为 {other:?}"),
    }
}

#[tokio::test]
async fn reply_auto_resolves_chat_and_topic_anchor_and_all_rest_subcommands_work() {
    let (addr, state) = spawn_mock_api_server().await;
    let url = format!("http://{addr}");
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let ctx = empty_env_ctx();

    // reply 省略 --chat 时自动通过 GET /api/v1/messages/{msg_id} 解析会话与话题锚点
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "reply",
            "m_topic_child",
            "--markdown",
            "**已定位**",
            "--title",
            "排查结论",
            "--at",
            "u_1:张三",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let _: SendMessageResponse = serde_json::from_str(out.as_string().trim()).unwrap();

    {
        let guard = state.lock().unwrap();
        let sent = guard.recorded_sends.last().unwrap();
        assert_eq!(sent.chat_id, "c_topic_99");
        let reply = sent.reply.as_ref().unwrap();
        assert_eq!(reply.mode, larkport_types::ReplyMode::Thread);
        assert_eq!(reply.target_msg_id, "m_topic_root");
    }

    // replay 流式输出合法的 NDJSON 事件行
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "replay",
            "--last",
            "10",
            "--chat",
            "c_100",
            "--since",
            "200",
            "--since-time",
            "2026-12-09T00:00:00Z",
            "--until-time",
            "2026-12-09T23:59:59Z",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let replay_out = out.as_string();
    let lines: Vec<&str> = replay_out.lines().collect();
    assert_eq!(lines.len(), 2);
    let e1: EventEnvelope = serde_json::from_str(lines[0]).unwrap();
    let e2: EventEnvelope = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(e1.seq_id, 201);
    assert_eq!(e2.seq_id, 202);

    // accounts 子命令：list / status / reconnect / remove --purge-data
    for argv in [
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "list",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "status",
            "work",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "reconnect",
            "work",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "remove",
            "work",
            "--purge-data",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
    ] {
        let (mut io, out, err) = CliIo::buffered();
        let code = run_with_args(argv, &mut io, &ctx).await;
        assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
        let _: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    }

    // 其他 REST 子命令：history、search、p2p、react 添加/移除、recall、forward、read、download、raw-rpc
    let download_target = dir.path().join("out").join("trace.pdf");
    let download_str = download_target.to_string_lossy().into_owned();

    for argv in [
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "history",
            "c_100",
            "--limit",
            "15",
            "--before",
            "50",
            "--source",
            "local",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "search",
            "张三",
            "--scope",
            "users",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "p2p",
            "u_99",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "react",
            "m_1",
            "OK",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "react",
            "m_1",
            "OK",
            "--remove",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "recall",
            "m_1",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "forward",
            "--to",
            "c_200",
            "--merge",
            "m_1",
            "m_2",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "read",
            "c_100",
            "--max-position",
            "819",
            "--msg",
            "m_1",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        vec![
            "larkport",
            "--cli-config",
            &empty_cfg,
            "raw-rpc",
            "chats.PullChatMembersRequest",
            "--payload",
            r#"{"chat_id":"c_100"}"#,
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
    ] {
        let (mut io, out, err) = CliIo::buffered();
        let code = run_with_args(argv, &mut io, &ctx).await;
        assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
        let _: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    }

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "download",
            "--chat",
            "c_100",
            "--msg",
            "m_1",
            "--key",
            "file_k1",
            "-o",
            &download_str,
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let dl_json: Value = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(dl_json["filename"], "测试报告.pdf");

    assert_eq!(
        std::fs::read_to_string(&download_target).unwrap(),
        "media:c_100:m_1:file_k1"
    );

    let guard = state.lock().unwrap();
    assert_eq!(guard.recorded_reconnects, vec!["work"]);
    assert_eq!(guard.recorded_deletes, vec![("work".to_owned(), true)]);
    assert_eq!(guard.recorded_reactions_added.len(), 1);
    assert_eq!(
        guard.recorded_reactions_removed,
        vec![("m_1".to_owned(), "OK".to_owned(), "work".to_owned())]
    );
    assert_eq!(guard.recorded_recalls.len(), 1);
    assert!(guard.recorded_forwards[0].merge);
    assert_eq!(guard.recorded_forwards[0].msg_ids, vec!["m_1", "m_2"]);
    assert_eq!(guard.recorded_reads[0].1.max_position, Some(819));
    assert_eq!(
        guard.recorded_raw_rpcs[0].command,
        "chats.PullChatMembersRequest"
    );
}

#[tokio::test]
async fn watch_reconnects_after_dropped_connection_persists_cursor_and_emits_zero_duplicates() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let captured_requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured_requests.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_trigger = shutdown_tx.clone();

    // 原始 TCP SSE 测试服务：在推送 seq 11 后模拟异常断连，重连后刻意重发重复 seq 11 以及新事件 seq 12。
    let server_task = tokio::spawn(async move {
        // 连接 1：发送 seq 10、心跳、seq 11，随后立即关闭 TCP 连接。
        let (mut sock1, _) = listener.accept().await.unwrap();
        let req1 = read_http_request_head(&mut sock1).await;
        captured_clone.lock().unwrap().push(req1);

        let ev10 = serde_json::to_string(&sample_event(10, "第一条消息")).unwrap();
        let hb = serde_json::to_string(&EventEnvelope::heartbeat(10)).unwrap();
        let ev11 = serde_json::to_string(&sample_event(11, "第二条消息")).unwrap();

        let body1 = format!(
            "id: 10\nevent: message.received\ndata: {ev10}\n\n\
             event: heartbeat\ndata: {hb}\n\n\
             id: 11\nevent: message.received\ndata: {ev11}\n\n"
        );
        let resp1 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n{body1}"
        );
        sock1.write_all(resp1.as_bytes()).await.unwrap();
        sock1.shutdown().await.unwrap();
        drop(sock1);

        // 连接 2：刻意发送重复的 seq 11 与新的 seq 12，然后短暂保持连接。
        let (mut sock2, _) = listener.accept().await.unwrap();
        let req2 = read_http_request_head(&mut sock2).await;
        captured_clone.lock().unwrap().push(req2);

        let ev12 = serde_json::to_string(&sample_event(12, "重连后第三条")).unwrap();
        let body2 = format!(
            "id: 11\nevent: message.received\ndata: {ev11}\n\n\
             id: 12\nevent: message.received\ndata: {ev12}\n\n"
        );
        let resp2 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n{body2}"
        );
        sock2.write_all(resp2.as_bytes()).await.unwrap();
        sock2.flush().await.unwrap();

        // 留出短暂时间让客户端刷新 stdout 与原子游标文件，然后触发优雅停机。
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = shutdown_trigger.send(true);
    });

    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let cursor_path = dir.path().join("cursors").join("work.seq");
    let cursor_str = cursor_path.to_string_lossy().into_owned();

    let mut ctx = empty_env_ctx();
    ctx.watch_timing = WatchTiming {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(100),
        stall_timeout: Duration::from_secs(5),
    };
    ctx.watch_shutdown = Some(shutdown_rx);

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "watch",
            "--url",
            &format!("http://{addr}"),
            "--token",
            VALID_TOKEN,
            "--account",
            "work",
            "--cursor-file",
            &cursor_str,
            "--no-backfill",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;

    server_task.await.unwrap();
    assert_eq!(code, exit_code::SUCCESS);

    // 校验 stdout 仅包含合法的 EventEnvelope NDJSON 行：10、11、12（无重复、无心跳帧）。
    let stdout_str = out.as_string();
    let events: Vec<EventEnvelope> = stdout_str
        .lines()
        .map(|l| serde_json::from_str(l).expect("stdout 的每一行都必须是合法 JSON"))
        .collect();
    let seqs: Vec<u64> = events.iter().map(|e| e.seq_id).collect();
    assert_eq!(seqs, vec![10, 11, 12]);

    // 校验原子游标文件已持久化最终 seq_id = 12。
    assert_eq!(std::fs::read_to_string(&cursor_path).unwrap().trim(), "12");

    // 校验重连提示仅输出至 stderr（绝不污染 stdout）。
    assert!(err.as_string().contains("重连"));

    // 校验两次连接的 HTTP 请求头与断点续传参数。
    let reqs = captured_requests.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(
        reqs[0]
            .to_ascii_lowercase()
            .contains(&format!("authorization: bearer {VALID_TOKEN}").to_ascii_lowercase())
    );
    assert!(reqs[0].contains("include_backfill=false"));
    assert!(reqs[1].contains("since_seq=11"));
    assert!(reqs[1].to_ascii_lowercase().contains("last-event-id: 11"));
}

#[tokio::test]
async fn watch_stall_watchdog_triggers_clean_reconnect_and_resumes_from_cursor_file() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let captured_requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured_requests.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_trigger = shutdown_tx.clone();

    let server_task = tokio::spawn(async move {
        // 连接 1：发送 seq 26 后保持静默挂起，直至客户端心跳停滞看门狗主动断开重连。
        let (mut sock1, _) = listener.accept().await.unwrap();
        let req1 = read_http_request_head(&mut sock1).await;
        captured_clone.lock().unwrap().push(req1);

        let ev26 = serde_json::to_string(&sample_event(26, "停滞前消息")).unwrap();
        let resp1 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n\
             id: 26\nevent: message.received\ndata: {ev26}\n\n"
        );
        sock1.write_all(resp1.as_bytes()).await.unwrap();
        sock1.flush().await.unwrap();

        // 保持 sock1 不断开，确保仅靠客户端停滞看门狗触发重连。
        let (mut sock2, _) = listener.accept().await.unwrap();
        drop(sock1);
        let req2 = read_http_request_head(&mut sock2).await;
        captured_clone.lock().unwrap().push(req2);

        let ev27 = serde_json::to_string(&sample_event(27, "停滞重连后消息")).unwrap();
        let resp2 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n\
             id: 27\nevent: message.received\ndata: {ev27}\n\n"
        );
        sock2.write_all(resp2.as_bytes()).await.unwrap();
        sock2.flush().await.unwrap();

        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = shutdown_trigger.send(true);
    });

    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let cursor_path = dir.path().join("resume.seq");
    // 已存在的游标文件必须覆盖 --from-now，确保重启不丢失事件。
    std::fs::write(&cursor_path, "25\n").unwrap();

    let mut ctx = empty_env_ctx();
    ctx.watch_timing = WatchTiming {
        initial_backoff: Duration::from_millis(15),
        max_backoff: Duration::from_millis(60),
        stall_timeout: Duration::from_millis(120),
    };
    ctx.watch_shutdown = Some(shutdown_rx);

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "watch",
            "--url",
            &format!("http://{addr}"),
            "--token",
            VALID_TOKEN,
            "--cursor-file",
            cursor_path.to_str().unwrap(),
            "--from-now",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;

    server_task.await.unwrap();
    assert_eq!(code, exit_code::SUCCESS);

    let seqs: Vec<u64> = out
        .as_string()
        .lines()
        .map(|l| serde_json::from_str::<EventEnvelope>(l).unwrap().seq_id)
        .collect();
    assert_eq!(seqs, vec![26, 27]);
    assert_eq!(std::fs::read_to_string(&cursor_path).unwrap().trim(), "27");
    assert!(err.as_string().contains("心跳停滞超时"));

    let reqs = captured_requests.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].contains("since_seq=25"));
    assert!(reqs[0].contains("from_now=false"));
    assert!(reqs[1].contains("since_seq=26"));
    assert!(reqs[1].to_ascii_lowercase().contains("last-event-id: 26"));
}

#[tokio::test]
async fn watch_stops_immediately_on_fatal_auth_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = read_http_request_head(&mut sock).await;
        let body = serde_json::to_string(&ApiErrorResponse::new(
            ErrorCode::Unauthorized,
            "无效的 Bearer 令牌",
            false,
            None,
        ))
        .unwrap();
        let resp = format!(
            "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let (_tx, rx) = watch::channel(false);
    let mut ctx = empty_env_ctx();
    ctx.watch_shutdown = Some(rx);

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "watch",
            "--url",
            &format!("http://{addr}"),
            "--token",
            "bad_tok",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;

    assert_eq!(code, exit_code::AUTH_FAILURE);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "UNAUTHORIZED");
}

#[tokio::test]
async fn watch_stops_on_account_auth_expired_and_supports_from_now_heartbeat_seed_and_include_heartbeats()
 {
    // 第一部分：遇到 ACCOUNT_AUTH_EXPIRED 应直接以退出码 4 终止，不重试。
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = read_http_request_head(&mut sock).await;
        let body = serde_json::to_string(&ApiErrorResponse::new(
            ErrorCode::AccountAuthExpired,
            "飞书会话已失效",
            false,
            Some(serde_json::json!({"account_id": "work"})),
        ))
        .unwrap();
        let resp = format!(
            "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let (_tx, rx) = watch::channel(false);
    let mut ctx = empty_env_ctx();
    ctx.watch_shutdown = Some(rx);

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "watch",
            "--url",
            &format!("http://{addr}"),
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::ACCOUNT_AUTH_EXPIRED);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "ACCOUNT_AUTH_EXPIRED");

    // 第二部分：--from-now 收到 heartbeat(latest_seq_id=50) 后断连，重连时应携带
    // since_seq=50（而非继续 from_now=true），且首个心跳的初始水位在后续事件抵达前已经落盘。
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let seed_path = dir.path().join("from_now.seq");
    let server_task = tokio::spawn(async move {
        let (mut sock1, _) = listener2.accept().await.unwrap();
        let req1 = read_http_request_head(&mut sock1).await;
        captured_clone.lock().unwrap().push(req1);
        let hb = serde_json::to_string(&EventEnvelope::heartbeat(50)).unwrap();
        let resp1 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
             event: heartbeat\ndata: {hb}\n\n"
        );
        sock1.write_all(resp1.as_bytes()).await.unwrap();
        sock1.shutdown().await.unwrap();
        drop(sock1);

        let (mut sock2, _) = listener2.accept().await.unwrap();
        let req2 = read_http_request_head(&mut sock2).await;
        captured_clone.lock().unwrap().push(req2);
        assert_eq!(std::fs::read_to_string(seed_path).unwrap().trim(), "50");
        let ev51 = serde_json::to_string(&sample_event(51, "心跳种子后续消息")).unwrap();
        let resp2 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n\
             id: 51\nevent: message.received\ndata: {ev51}\n\n"
        );
        sock2.write_all(resp2.as_bytes()).await.unwrap();
        sock2.flush().await.unwrap();

        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = shutdown_tx.send(true);
    });

    let cursor_path = dir.path().join("from_now.seq");
    let mut ctx2 = empty_env_ctx();
    ctx2.watch_timing = WatchTiming {
        initial_backoff: Duration::from_millis(15),
        max_backoff: Duration::from_millis(50),
        stall_timeout: Duration::from_secs(5),
    };
    ctx2.watch_shutdown = Some(shutdown_rx);

    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "watch",
            "--url",
            &format!("http://{addr2}"),
            "--token",
            VALID_TOKEN,
            "--cursor-file",
            cursor_path.to_str().unwrap(),
            "--from-now",
            "--include-heartbeats",
            "--json",
        ],
        &mut io,
        &ctx2,
    )
    .await;

    server_task.await.unwrap();
    assert_eq!(code, exit_code::SUCCESS);

    let emitted: Vec<EventEnvelope> = out
        .as_string()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(emitted.len(), 2);
    assert_eq!(
        emitted[0].event_type(),
        larkport_types::EventType::Heartbeat
    );
    assert_eq!(emitted[1].seq_id, 51);
    assert_eq!(std::fs::read_to_string(&cursor_path).unwrap().trim(), "51");

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].contains("from_now=true"));
    assert!(reqs[1].contains("since_seq=50"));
    assert!(reqs[1].contains("from_now=false"));
    assert!(reqs[1].to_ascii_lowercase().contains("last-event-id: 50"));
}

#[tokio::test]
async fn validation_edge_cases_and_serve_config_checks() {
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();
    let ctx = empty_env_ctx();
    let (addr, _state) = spawn_mock_api_server().await;
    let url = format!("http://{addr}");

    // 未传 --markdown 却使用 --title => 退出码 2
    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "send",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--chat",
            "c1",
            "--text",
            "hi",
            "--title",
            "bad",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);
    assert!(out.as_string().is_empty());

    // --at 提及格式错误 => 退出码 2
    let (mut io, _out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "send",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--chat",
            "c1",
            "--text",
            "hi",
            "--at",
            "missing_colon",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);

    // --since-time 非合法 RFC3339 时间戳 => 退出码 2
    let (mut io, _out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "replay",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--since-time",
            "not-a-timestamp",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);

    // raw-rpc 的 --payload 不是合法 JSON => 退出码 2
    let (mut io, _out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "raw-rpc",
            "Ping",
            "--payload",
            "{broken",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);

    // accounts remove 未指定账号 => 退出码 2
    let (mut io, _out, _err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "remove",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);

    // serve 指定的 server.toml 不存在 => 退出码 2
    let missing_srv = dir
        .path()
        .join("no_server.toml")
        .to_string_lossy()
        .into_owned();
    let (mut io, _out, _err) = CliIo::buffered();
    let code = run_with_args(
        ["larkport", "serve", "--config", &missing_srv, "--json"],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::INVALID_ARGS_OR_CONFIG);

    // --help 返回退出码 0，并输出中文帮助文案
    let (mut io, out, _err) = CliIo::buffered();
    let code = run_with_args(["larkport", "--help"], &mut io, &ctx).await;
    assert_eq!(code, exit_code::SUCCESS);
    assert!(
        out.as_string()
            .contains("LarkPort 飞书 / Lark 双向 IM 接入工具")
    );
}

#[cfg(feature = "server-runtime")]
#[tokio::test]
async fn real_full_stack_serve_wiring_boots_and_answers_cli_commands() {
    let dir = tempfile::tempdir().unwrap();
    let empty_cfg = dir
        .path()
        .join("missing.toml")
        .to_string_lossy()
        .into_owned();

    // 在回环地址上预占一个空闲临时端口。
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind_addr = probe.local_addr().unwrap();
    drop(probe);

    let mut srv_cfg = larkport_types::ServerConfig::default();
    srv_cfg.server.bind = bind_addr.to_string();
    srv_cfg.server.data_dir = dir.path().join("data");
    srv_cfg.server.auth_token = Some(VALID_TOKEN.to_owned());
    srv_cfg.server.auth_token_env = "LARKPORT_UNUSED_TEST_TOKEN_ENV".to_owned();
    srv_cfg.server.master_key_env = "LARKPORT_UNUSED_TEST_MASTER_ENV".to_owned();

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        larkport_cli::serve_wiring::run_with_shutdown(srv_cfg, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    let url = format!("http://{bind_addr}");
    let ctx = empty_env_ctx();

    // 短暂等待真实服务端开始接收请求。
    let mut ready = false;
    for _ in 0..30 {
        let (mut io, out, _err) = CliIo::buffered();
        let code = run_with_args(
            [
                "larkport",
                "--cli-config",
                &empty_cfg,
                "health",
                "--url",
                &url,
                "--json",
            ],
            &mut io,
            &ctx,
        )
        .await;
        if code == exit_code::SUCCESS {
            let h: HealthResponse = serde_json::from_str(out.as_string().trim()).unwrap();
            assert!(h.ok);
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "真实 LarkPort 服务端健康检查未通过");

    // 错误令牌访问真实 Axum 鉴权中间件 => 返回退出码 3
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &url,
            "--token",
            "wrong_secret",
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::AUTH_FAILURE);
    assert!(out.as_string().is_empty());
    let err_json: Value = serde_json::from_str(err.as_string().trim()).unwrap();
    assert_eq!(err_json["error"]["code"], "UNAUTHORIZED");

    // 合法令牌访问基于真实 SQLite 的 status 与 accounts list => 返回退出码 0
    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "status",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let st: StatusResponse = serde_json::from_str(out.as_string().trim()).unwrap();
    assert_eq!(st.latest_seq_id, 0);
    assert!(st.accounts.is_empty());

    let (mut io, out, err) = CliIo::buffered();
    let code = run_with_args(
        [
            "larkport",
            "--cli-config",
            &empty_cfg,
            "accounts",
            "list",
            "--url",
            &url,
            "--token",
            VALID_TOKEN,
            "--json",
        ],
        &mut io,
        &ctx,
    )
    .await;
    assert_eq!(code, exit_code::SUCCESS, "stderr: {}", err.as_string());
    let accs: AccountsResponse = serde_json::from_str(out.as_string().trim()).unwrap();
    assert!(accs.accounts.is_empty());

    // 触发优雅停机
    let _ = shutdown_tx.send(());
    let serve_res = server_task.await.unwrap();
    assert!(serve_res.is_ok(), "服务端优雅停机返回错误：{serve_res:?}");
}

async fn read_http_request_head(sock: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    loop {
        let n = sock.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}
