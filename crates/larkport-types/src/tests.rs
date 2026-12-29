use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Version;

use crate::*;

#[test]
fn region_endpoints_and_parsing() {
    assert_eq!(Region::Feishu.root_domain(), "feishu.cn");
    assert_eq!(
        Region::Feishu.qr_login_init_url(),
        "https://accounts.feishu.cn/accounts/qrlogin/init"
    );
    assert_eq!(
        Region::Feishu.qr_login_poll_url(),
        "https://accounts.feishu.cn/accounts/qrlogin/polling"
    );
    assert_eq!(
        Region::Feishu.frontier_ticket_url(),
        "https://login.feishu.cn/suite/passport/frontier_ticket/"
    );
    assert_eq!(
        Region::Feishu.im_gateway_url(),
        "https://internal-api-lark-api.feishu.cn/im/gateway/"
    );
    assert_eq!(
        Region::Feishu.file_service_origin(),
        "https://internal-api-lark-file.feishu.cn"
    );
    assert_eq!(
        Region::Feishu.frontier_ws_url(),
        "wss://msg-frontier.feishu.cn/ws/v2"
    );
    assert_eq!(Region::Feishu.default_locale(), "zh_CN");

    assert_eq!(Region::Lark.root_domain(), "larksuite.com");
    assert_eq!(
        Region::Lark.accounts_origin(),
        "https://accounts.larksuite.com"
    );
    assert_eq!(
        Region::Lark.im_gateway_url(),
        "https://internal-api-lark-api.larksuite.com/im/gateway/"
    );
    assert_eq!(
        Region::Lark.frontier_ws_url(),
        "wss://msg-frontier.larksuite.com/ws/v2"
    );
    assert_eq!(Region::Lark.default_locale(), "en_US");

    assert_eq!(Region::from_str("feishu").unwrap(), Region::Feishu);
    assert_eq!(Region::from_str("LARK").unwrap(), Region::Lark);
    assert_eq!(Region::Feishu.to_string(), "feishu");
    assert_eq!(Region::Lark.to_string(), "lark");

    let err = Region::from_str("unknown").unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidArgument);

    let json = serde_json::to_string(&Region::Feishu).unwrap();
    assert_eq!(json, "\"feishu\"");
    assert_eq!(
        serde_json::from_str::<Region>("\"lark\"").unwrap(),
        Region::Lark
    );
}

#[test]
fn account_status_and_credentials_redaction() {
    for (status, text, online, action) in [
        (AccountStatus::Idle, "idle", false, false),
        (AccountStatus::Connecting, "connecting", false, false),
        (AccountStatus::Running, "running", true, false),
        (AccountStatus::Reconnecting, "reconnecting", false, false),
        (AccountStatus::AuthRequired, "auth_required", false, true),
        (AccountStatus::Stopped, "stopped", false, false),
    ] {
        assert_eq!(status.to_string(), text);
        assert_eq!(AccountStatus::from_str(text).unwrap(), status);
        assert_eq!(status.is_online(), online);
        assert_eq!(status.requires_action(), action);
    }

    assert!(!QrLoginStatus::Waiting.is_terminal());
    assert!(!QrLoginStatus::Scanned.is_terminal());
    assert!(QrLoginStatus::Confirmed.is_terminal());
    assert!(QrLoginStatus::Expired.is_terminal());
    assert!(QrLoginStatus::Canceled.is_terminal());

    let creds = AccountCredentials {
        region: Region::Feishu,
        user_id: "7011223344556677889".to_owned(),
        user_name: Some("Alice".to_owned()),
        session: "super-secret-session".to_owned(),
        device_id: "did-12345".to_owned(),
        csrf_token: Some("super-secret-csrf".to_owned()),
        app_key: Some("app-key".to_owned()),
        tea_app_id: Some("1161".to_owned()),
        cookies: BTreeMap::from([("extra".to_owned(), "1".to_owned())]),
        updated_at: Utc::now(),
    };

    let debug_str = format!("{creds:?}");
    assert!(!debug_str.contains("super-secret-session"));
    assert!(!debug_str.contains("super-secret-csrf"));
    assert!(debug_str.contains("<redacted>"));

    let cookie_hdr = creds.cookie_header();
    assert!(cookie_hdr.contains("session=super-secret-session"));
    assert!(cookie_hdr.contains("passport_web_did=did-12345"));
    assert!(cookie_hdr.contains("swp_csrf_token=super-secret-csrf"));
    assert!(cookie_hdr.contains("extra=1"));

    let import_req = CookieImportRequest {
        region: Region::Lark,
        cookie: "session=raw-cookie-secret".to_owned(),
    };
    assert!(!format!("{import_req:?}").contains("raw-cookie-secret"));
}

#[test]
fn event_envelope_matches_architecture_v1_fixture() {
    let fixture = r#"{
      "schema_version": 1,
      "seq_id": 10482,
      "event_id": "019b1e3a-7c4d-7f20-a1b2-3c4d5e6f7081",
      "event_type": "message.received",
      "account_id": "work",
      "region": "feishu",
      "delivery_mode": "realtime",
      "emitted_at": "2026-12-09T02:50:12.345Z",
      "data": {
        "msg_id": "7446123456789012345",
        "position": 819,
        "created_at": "2026-12-09T02:50:11.902Z",
        "msg_type": "post",
        "chat": {
          "chat_id": "7123456789012345678",
          "chat_type": "group",
          "is_thread_chat": false,
          "is_self_chat": false,
          "name": "订单研发群"
        },
        "sender": {
          "user_id": "7011223344556677889",
          "name": "张三",
          "chatter_type": "user",
          "is_self": false
        },
        "flags": {
          "at_me": true,
          "sent_by_larkport": false
        },
        "thread": {
          "scope": "chat",
          "reply_anchor": null,
          "root_id": null,
          "parent_id": "7446123400000000001"
        },
        "content": {
          "title": "线上支付超时报错",
          "text": "@李四 帮看下这个报错截图 [图片 #1]，日志见附件 [文件 #2]",
          "mentions": [
            { "user_id": "7099887766554433221", "name": "李四", "is_me": true }
          ],
          "attachments": [
            {
              "index": 1,
              "kind": "image",
              "media_key": "img_v3_02a1_xxxx",
              "mime": "image/png",
              "width": 1920,
              "height": 1080,
              "size": null,
              "filename": null,
              "encrypted": false
            },
            {
              "index": 2,
              "kind": "file",
              "media_key": "file_v3_00b2_yyyy",
              "mime": "text/plain",
              "width": null,
              "height": null,
              "size": 48120,
              "filename": "order-error.log",
              "encrypted": false
            }
          ],
          "card": null,
          "merge_forward": null
        }
      }
    }"#;

    let env: EventEnvelope = serde_json::from_str(fixture).unwrap();
    assert_eq!(env.schema_version, EVENT_SCHEMA_VERSION_V1);
    assert_eq!(env.seq_id, 10482);
    assert_eq!(env.event_type(), EventType::MessageReceived);
    assert_eq!(env.account_id.as_deref(), Some("work"));
    assert_eq!(env.region, Some(Region::Feishu));
    assert_eq!(env.delivery_mode, DeliveryMode::Realtime);
    assert_eq!(env.chat_id(), Some("7123456789012345678"));
    assert_eq!(env.msg_id(), Some("7446123456789012345"));

    let EventData::MessageReceived(msg) = &env.data else {
        panic!("预期为 MessageReceived 变体");
    };
    assert_eq!(msg.position, Some(819));
    assert_eq!(msg.msg_type, MessageType::Post);
    assert!(msg.flags.at_me);
    assert!(!msg.flags.sent_by_larkport);
    assert_eq!(msg.thread.scope, ThreadScope::Chat);
    assert_eq!(msg.content.attachments.len(), 2);
    assert_eq!(msg.content.attachments[0].kind, AttachmentKind::Image);
    assert_eq!(msg.content.attachments[1].size, Some(48120));

    // 往返序列化必须保留顶层 event_type 与 data 字段。
    let reserialized = serde_json::to_value(&env).unwrap();
    assert_eq!(reserialized["event_type"], "message.received");
    assert_eq!(reserialized["data"]["msg_id"], "7446123456789012345");
    let roundtrip: EventEnvelope = serde_json::from_value(reserialized).unwrap();
    assert_eq!(roundtrip, env);
}

#[test]
fn other_event_envelope_variants_roundtrip() {
    let recalled = EventEnvelope::message_recalled(
        42,
        "work",
        Region::Feishu,
        MessageRecalledData {
            chat_id: "c1".to_owned(),
            msg_id: "m1".to_owned(),
            operator_id: Some("u1".to_owned()),
            recalled_at: DateTime::parse_from_rfc3339("2026-12-09T03:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        },
    );
    assert_eq!(recalled.event_id.get_version(), Some(Version::SortRand));
    assert_eq!(recalled.event_type(), EventType::MessageRecalled);
    assert_eq!(recalled.chat_id(), Some("c1"));
    assert_eq!(recalled.msg_id(), Some("m1"));
    let recalled_rt: EventEnvelope =
        serde_json::from_str(&serde_json::to_string(&recalled).unwrap()).unwrap();
    assert_eq!(recalled_rt, recalled);

    let status_changed = EventEnvelope::account_status_changed(
        43,
        "intl",
        Region::Lark,
        AccountStatusChangedData {
            previous_status: AccountStatus::Running,
            status: AccountStatus::AuthRequired,
            reason: Some("session revoked".to_owned()),
            action_required: true,
        },
    );
    assert_eq!(status_changed.event_type(), EventType::AccountStatusChanged);
    assert_eq!(status_changed.delivery_mode, DeliveryMode::System);
    assert_eq!(status_changed.chat_id(), None);
    let status_rt: EventEnvelope =
        serde_json::from_str(&serde_json::to_string(&status_changed).unwrap()).unwrap();
    assert_eq!(status_rt, status_changed);

    let hb = EventEnvelope::heartbeat(10482);
    assert_eq!(hb.event_type(), EventType::Heartbeat);
    assert_eq!(hb.seq_id, 0);
    assert_eq!(hb.account_id, None);
    let hb_val = serde_json::to_value(&hb).unwrap();
    assert_eq!(hb_val["event_type"], "heartbeat");
    assert_eq!(hb_val["data"]["latest_seq_id"], 10482);
    assert!(hb_val.get("account_id").is_none());
    let hb_rt: EventEnvelope = serde_json::from_value(hb_val).unwrap();
    assert_eq!(hb_rt, hb);
}

#[test]
fn api_dtos_and_error_mapping() {
    let send_json = r#"{
      "account_id": "work",
      "chat_id": "7123456789012345678",
      "content": {
        "kind": "markdown",
        "text": "@张三 定位完成",
        "title": null,
        "mentions": [{ "user_id": "7011223344556677889", "name": "张三" }]
      },
      "reply": {
        "mode": "quote",
        "target_msg_id": "7446123456789012345"
      }
    }"#;
    let send_req: SendMessageRequest = serde_json::from_str(send_json).unwrap();
    assert_eq!(send_req.account_id, "work");
    assert!(matches!(
        send_req.content,
        SendContent::Markdown {
            ref mentions,
            ..
        } if mentions.len() == 1
    ));
    assert_eq!(send_req.reply.as_ref().unwrap().mode, ReplyMode::Quote);

    let file_req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c1".to_owned(),
        content: SendContent::File {
            media_key: "file_v3_123".to_owned(),
            filename: "report.pdf".to_owned(),
            size: Some(2048),
            mime: Some("application/pdf".to_owned()),
        },
        reply: Some(ReplyTarget {
            mode: ReplyMode::Thread,
            target_msg_id: "m0".to_owned(),
        }),
    };
    let file_val = serde_json::to_value(&file_req).unwrap();
    assert_eq!(file_val["content"]["kind"], "file");
    assert_eq!(file_val["reply"]["mode"], "thread");

    let card_req = SendMessageRequest {
        account_id: "work".to_owned(),
        chat_id: "c1".to_owned(),
        content: SendContent::ShareUser {
            user_id: "7663347550153362389".to_owned(),
        },
        reply: None,
    };
    let card_val = serde_json::to_value(&card_req).unwrap();
    assert_eq!(card_val["content"]["kind"], "share_user");
    assert_eq!(card_val["content"]["user_id"], "7663347550153362389");
    let card_roundtrip: SendMessageRequest = serde_json::from_value(card_val).unwrap();
    assert_eq!(card_roundtrip, card_req);

    let stream_q: EventStreamQuery = serde_json::from_str("{}").unwrap();
    assert!(stream_q.include_backfill);
    assert!(!stream_q.from_now);

    let auth_err = LarkPortError::Unauthorized("invalid token".to_owned());
    assert_eq!(auth_err.http_status_code(), 401);
    assert_eq!(auth_err.cli_exit_code(), 3);
    assert!(!auth_err.is_retryable());
    let api_err = auth_err.to_api_response();
    assert_eq!(api_err.error.code, ErrorCode::Unauthorized);

    let expired_err = LarkPortError::AccountAuthExpired {
        account_id: "work".to_owned(),
        reason: "cookie revoked".to_owned(),
    };
    assert_eq!(expired_err.cli_exit_code(), 4);
    assert_eq!(
        expired_err.to_api_response().error.details.unwrap()["account_id"],
        "work"
    );

    let rl_err = LarkPortError::RateLimited {
        message: "slow down".to_owned(),
        retry_after_ms: Some(1500),
    };
    assert_eq!(rl_err.http_status_code(), 429);
    assert!(rl_err.is_retryable());
    assert_eq!(
        rl_err.to_api_response().error.details.unwrap()["retry_after_ms"],
        1500
    );
}

#[test]
fn server_config_single_key_auth_and_master_key() {
    let toml_str = r#"
[server]
bind = "127.0.0.1:9000"
data_dir = "/var/lib/larkport"
auth_token = "lp_from_file"
auth_token_env = "LARKPORT_TOKEN"
master_key_env = "LARKPORT_MASTER_KEY"

[storage]
event_retention_days = 14
media_cache_max_mb = 256
media_cache_ttl_hours = 12

[feishu]
backfill_interval_sec = 60
send_rate_limit_per_min = 20
send_jitter_ms = [100, 400]
proxy_url = "socks5h://alice:proxy-secret-pw@127.0.0.1:1080"
"#;

    let cfg = ServerConfig::from_toml_str(toml_str).unwrap();
    assert_eq!(cfg.server.bind, "127.0.0.1:9000");
    assert_eq!(cfg.storage.event_retention_days, 14);
    assert_eq!(cfg.feishu.send_jitter_ms, [100, 400]);
    let cfg_debug = format!("{cfg:?}");
    assert!(!cfg_debug.contains("lp_from_file"));
    assert!(!cfg_debug.contains("proxy-secret-pw"));
    assert!(cfg_debug.contains("socks5h://<redacted>@127.0.0.1:1080"));

    // 未设置环境变量时回退至 server.auth_token。
    let token_from_file = cfg.resolve_auth_token_with(|_| None).unwrap();
    assert_eq!(token_from_file, "lp_from_file");

    // 环境变量优先级高于配置文件令牌。
    let token_from_env = cfg
        .resolve_auth_token_with(|name| {
            (name == "LARKPORT_TOKEN").then(|| "lp_from_env".to_owned())
        })
        .unwrap();
    assert_eq!(token_from_env, "lp_from_env");

    // 环境变量与配置文件均缺失令牌时应拒绝。
    let empty_cfg = ServerConfig::default();
    let missing_err = empty_cfg.resolve_auth_token_with(|_| None).unwrap_err();
    assert_eq!(missing_err.code(), ErrorCode::InvalidArgument);

    // 主密钥校验（合法 32 字节十六进制、非法字符与错误长度）。
    assert_eq!(cfg.resolve_master_key_with(|_| None).unwrap(), None);
    let valid_hex = "0123456789abcdef".repeat(4);
    let key = cfg
        .resolve_master_key_with(|name| (name == "LARKPORT_MASTER_KEY").then(|| valid_hex.clone()))
        .unwrap()
        .unwrap();
    assert_eq!(key.len(), 32);
    assert_eq!(key[0], 0x01);

    let short_err = cfg
        .resolve_master_key_with(|name| (name == "LARKPORT_MASTER_KEY").then(|| "abcd".to_owned()))
        .unwrap_err();
    assert_eq!(short_err.code(), ErrorCode::InvalidArgument);

    // 非法抖动区间应触发校验失败。
    let bad_jitter = r#"
[feishu]
send_jitter_ms = [500, 100]
"#;
    assert!(ServerConfig::from_toml_str(bad_jitter).is_err());

    // 磁盘读写往返验证。
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("server.toml");
    std::fs::write(&cfg_path, toml_str).unwrap();
    let loaded = ServerConfig::from_file(&cfg_path).unwrap();
    assert_eq!(loaded, cfg);
}

#[test]
fn cli_config_precedence_and_roundtrip() {
    let toml_str = r#"
default_profile = "prod"

[profiles.prod]
url = "https://lark.example.com/"
token = "lp_prod_secret"
default_account = "work"
timeout_sec = 45

[profiles.dev]
url = "http://127.0.0.1:8787"
token = "lp_dev_secret"
default_account = "sandbox"
"#;

    let cfg = CliConfig::from_toml_str(toml_str).unwrap();
    assert!(!format!("{cfg:?}").contains("lp_prod_secret"));

    // 1. 默认 profile 且自动去除 URL 末尾斜杠。
    let resolved = cfg
        .resolve_with(&CliOverrides::default(), |_| None)
        .unwrap();
    assert_eq!(resolved.profile_name.as_deref(), Some("prod"));
    assert_eq!(resolved.url, "https://lark.example.com");
    assert_eq!(resolved.token, "lp_prod_secret");
    assert_eq!(resolved.account.as_deref(), Some("work"));
    assert_eq!(resolved.timeout_sec, 45);

    // 2. 环境变量覆盖默认 profile。
    let env_map = HashMap::from([
        (ENV_LARKPORT_PROFILE, "dev"),
        (ENV_LARKPORT_TOKEN, "lp_env_token"),
        (ENV_LARKPORT_ACCOUNT, "env_acc"),
    ]);
    let resolved_env = cfg
        .resolve_with(&CliOverrides::default(), |k| {
            env_map.get(k).map(|v| (*v).to_owned())
        })
        .unwrap();
    assert_eq!(resolved_env.profile_name.as_deref(), Some("dev"));
    assert_eq!(resolved_env.url, "http://127.0.0.1:8787");
    assert_eq!(resolved_env.token, "lp_env_token");
    assert_eq!(resolved_env.account.as_deref(), Some("env_acc"));
    assert_eq!(resolved_env.timeout_sec, 30);

    // 3. 显式 CLI 参数优先级高于环境变量与配置文件。
    let resolved_flags = cfg
        .resolve_with(
            &CliOverrides {
                profile: Some("prod".to_owned()),
                url: Some("https://override.local///".to_owned()),
                token: Some("lp_flag_token".to_owned()),
                account: Some("flag_acc".to_owned()),
                timeout_sec: Some(10),
            },
            |k| env_map.get(k).map(|v| (*v).to_owned()),
        )
        .unwrap();
    assert_eq!(resolved_flags.url, "https://override.local");
    assert_eq!(resolved_flags.token, "lp_flag_token");
    assert_eq!(resolved_flags.account.as_deref(), Some("flag_acc"));
    assert_eq!(resolved_flags.timeout_sec, 10);

    // 4. 指定不存在的 profile 应清晰报错。
    let bad_profile = cfg
        .resolve_with(
            &CliOverrides {
                profile: Some("missing".to_owned()),
                ..Default::default()
            },
            |_| None,
        )
        .unwrap_err();
    assert_eq!(bad_profile.code(), ErrorCode::InvalidArgument);

    // 5. 重新序列化为 TOML 并反序列化校验。
    let serialized = cfg.to_toml_string().unwrap();
    let reparsed = CliConfig::from_toml_str(&serialized).unwrap();
    assert_eq!(reparsed, cfg);
}

// 验证所有异步服务 trait 均可正常用于 `Arc<dyn ...>` 动态分发。
struct MockDriver;
struct MockClient;
struct MockFactory;
struct MockEngine;

#[async_trait]
impl QrLoginDriver for MockDriver {
    async fn start_qr_login(&self, region: Region) -> Result<QrLoginSessionHandle> {
        Ok(QrLoginSessionHandle {
            session_id: "sess-1".to_owned(),
            region,
            flow_key: "flow-1".to_owned(),
            token: "tok-1".to_owned(),
            qr_content: r#"{"qrlogin":{"token":"tok-1"}}"#.to_owned(),
            expires_in: 180,
            created_at: Utc::now(),
        })
    }

    async fn poll_qr_login(&self, _session: &QrLoginSessionHandle) -> Result<QrLoginPollOutcome> {
        Ok(QrLoginPollOutcome::Pending(QrLoginStatus::Waiting))
    }

    async fn import_cookie(&self, region: Region, _cookie: &str) -> Result<AccountCredentials> {
        Ok(AccountCredentials {
            region,
            user_id: "u1".to_owned(),
            user_name: Some("Mock".to_owned()),
            session: "s".to_owned(),
            device_id: "d".to_owned(),
            csrf_token: None,
            app_key: None,
            tea_app_id: None,
            cookies: BTreeMap::new(),
            updated_at: Utc::now(),
        })
    }
}

#[async_trait]
impl FeishuAccountClient for MockClient {
    fn account_id(&self) -> &str {
        "work"
    }
    fn region(&self) -> Region {
        Region::Feishu
    }
    fn user_id(&self) -> &str {
        "u1"
    }
    async fn connect_and_run(
        &self,
        _inbound_tx: mpsc::Sender<InboundFeishuEvent>,
        _shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        Ok(())
    }
    async fn pull_recent_chats(&self, _limit: usize) -> Result<Vec<ChatDetail>> {
        Ok(vec![])
    }
    async fn pull_chats_by_ids(&self, _chat_ids: &[String]) -> Result<Vec<ChatDetail>> {
        Ok(vec![])
    }
    async fn pull_chatters_by_ids(&self, _chatter_ids: &[String]) -> Result<Vec<ChatterInfo>> {
        Ok(vec![])
    }
    async fn pull_messages_by_positions(
        &self,
        _chat_id: &str,
        _start_pos: i64,
        _end_pos: i64,
    ) -> Result<Vec<NormalizedMessage>> {
        Ok(vec![])
    }
    async fn pull_messages_by_ids(&self, _msg_ids: &[String]) -> Result<Vec<NormalizedMessage>> {
        Ok(vec![])
    }
    async fn search(
        &self,
        _query: &str,
        _scope: SearchScope,
        _limit: usize,
    ) -> Result<SearchResponse> {
        Ok(SearchResponse::default())
    }
    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail> {
        Ok(ChatDetail {
            summary: ChatSummary {
                chat_id: format!("p2p-{user_id}"),
                chat_type: ChatType::P2p,
                is_thread_chat: false,
                is_self_chat: false,
                name: None,
            },
            last_position: 0,
            updated_at: Utc::now(),
        })
    }
    async fn send_message(
        &self,
        _req: &SendMessageRequest,
        cid: &str,
        _resolved_root_id: Option<&str>,
        _resolved_parent_id: Option<&str>,
        _is_thread_chat: bool,
    ) -> Result<SendMessageResponse> {
        Ok(SendMessageResponse {
            msg_id: "m-1".to_owned(),
            cid: cid.to_owned(),
            sent_at: Utc::now(),
        })
    }
    async fn recall_message(&self, _msg_id: &str) -> Result<()> {
        Ok(())
    }
    async fn add_reaction(&self, _msg_id: &str, _reaction: &str) -> Result<()> {
        Ok(())
    }
    async fn remove_reaction(&self, _msg_id: &str, _reaction: &str) -> Result<()> {
        Ok(())
    }
    async fn forward_messages(
        &self,
        msg_ids: &[String],
        _to_chat_id: &str,
        _merge: bool,
        _cid: &str,
    ) -> Result<ForwardResponse> {
        Ok(ForwardResponse {
            msg_ids: msg_ids.to_vec(),
            sent_at: Utc::now(),
        })
    }
    async fn mark_read(
        &self,
        _chat_id: &str,
        _max_position: Option<i64>,
        _msg_ids: &[String],
    ) -> Result<()> {
        Ok(())
    }
    async fn upload_media(
        &self,
        _kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        Ok(MediaUploadResponse {
            media_key: "key-1".to_owned(),
            filename: filename.to_owned(),
            size: data.len() as u64,
            mime: mime.to_owned(),
        })
    }
    async fn download_media(
        &self,
        _chat_id: &str,
        _msg_id: &str,
        _media_key: &str,
    ) -> Result<MediaDownloadData> {
        Ok(MediaDownloadData {
            bytes: Bytes::from_static(b"hello"),
            filename: Some("hello.txt".to_owned()),
            mime: "text/plain".to_owned(),
            size: 5,
        })
    }
    async fn pull_contacts(&self, _limit: usize) -> Result<ContactsResponse> {
        Ok(ContactsResponse::default())
    }
    async fn pull_user_profile(&self, user_id: &str) -> Result<UserProfileDetail> {
        Ok(UserProfileDetail {
            user_id: user_id.to_owned(),
            name: Some("测试用户".to_owned()),
            en_name: None,
            alias: None,
            department_name: None,
            tenant_id: None,
            tenant_name: None,
            description: None,
            email: None,
            city: None,
            employee_id: None,
            is_friend: true,
            is_resigned: false,
            contact_token: None,
            international_name: std::collections::BTreeMap::new(),
            custom_fields: std::collections::BTreeMap::new(),
        })
    }
    async fn set_user_alias(
        &self,
        _user_id: &str,
        _alias: &str,
        _memo_text: Option<&str>,
        _contact_token: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }
    async fn raw_rpc(&self, command: &str, payload: serde_json::Value) -> Result<RawRpcResponse> {
        Ok(RawRpcResponse {
            command: command.to_owned(),
            status: 0,
            payload,
        })
    }
}

impl FeishuClientFactory for MockFactory {
    fn create_client(
        &self,
        _account_id: String,
        _credentials: AccountCredentials,
    ) -> Result<Arc<dyn FeishuAccountClient>> {
        Ok(Arc::new(MockClient))
    }
}

#[async_trait]
impl LarkPortEngine for MockEngine {
    async fn status(&self) -> Result<StatusResponse> {
        Ok(StatusResponse {
            version: VERSION.to_owned(),
            uptime_sec: 1,
            latest_seq_id: 0,
            accounts: vec![],
        })
    }
    async fn list_accounts(&self) -> Result<Vec<AccountSummary>> {
        Ok(vec![])
    }
    async fn start_qr_login(
        &self,
        _account_id: &str,
        _req: QrLoginStartRequest,
    ) -> Result<QrLoginStartResponse> {
        Ok(QrLoginStartResponse {
            session_id: "s1".to_owned(),
            qr_content: "qr".to_owned(),
            expires_in: 120,
        })
    }
    async fn poll_qr_login(
        &self,
        _account_id: &str,
        session_id: &str,
        _wait_sec: Option<u64>,
    ) -> Result<QrLoginPollResponse> {
        Ok(QrLoginPollResponse {
            session_id: session_id.to_owned(),
            status: QrLoginStatus::Waiting,
            account: None,
            message: None,
        })
    }
    async fn import_cookie(
        &self,
        account_id: &str,
        req: CookieImportRequest,
    ) -> Result<AccountSummary> {
        Ok(AccountSummary {
            account_id: account_id.to_owned(),
            region: req.region,
            user_id: Some("u1".to_owned()),
            user_name: None,
            status: AccountStatus::Running,
            last_error: None,
            updated_at: Utc::now(),
        })
    }
    async fn reconnect_account(&self, account_id: &str) -> Result<AccountSummary> {
        Ok(AccountSummary {
            account_id: account_id.to_owned(),
            region: Region::Feishu,
            user_id: Some("u1".to_owned()),
            user_name: None,
            status: AccountStatus::Connecting,
            last_error: None,
            updated_at: Utc::now(),
        })
    }
    async fn delete_account(&self, _account_id: &str, _purge_data: bool) -> Result<()> {
        Ok(())
    }
    async fn subscribe_events(&self) -> Result<broadcast::Receiver<Arc<EventEnvelope>>> {
        let (tx, rx) = broadcast::channel(8);
        drop(tx);
        Ok(rx)
    }
    async fn query_events_after(
        &self,
        _account_id: Option<&str>,
        _since_seq: u64,
        _limit: usize,
        _include_backfill: bool,
    ) -> Result<Vec<EventEnvelope>> {
        Ok(vec![])
    }
    async fn replay_events(&self, _query: EventReplayQuery) -> Result<EventReplayResponse> {
        Ok(EventReplayResponse {
            events: vec![],
            latest_seq_id: 0,
        })
    }
    async fn latest_seq_id(&self) -> Result<u64> {
        Ok(0)
    }
    async fn list_chats(&self, _query: ChatListQuery) -> Result<ChatListResponse> {
        Ok(ChatListResponse { chats: vec![] })
    }
    async fn get_chat(&self, _account_id: Option<&str>, chat_id: &str) -> Result<ChatDetail> {
        Err(LarkPortError::NotFound(chat_id.to_owned()))
    }
    async fn get_chat_messages(
        &self,
        chat_id: &str,
        _query: HistoryQuery,
    ) -> Result<HistoryResponse> {
        Ok(HistoryResponse {
            chat_id: chat_id.to_owned(),
            messages: vec![],
            has_more: false,
        })
    }
    async fn get_message(
        &self,
        _account_id: Option<&str>,
        msg_id: &str,
    ) -> Result<NormalizedMessage> {
        Err(LarkPortError::NotFound(msg_id.to_owned()))
    }
    async fn search(&self, _query: SearchQuery) -> Result<SearchResponse> {
        Ok(SearchResponse::default())
    }
    async fn create_p2p(&self, req: CreateP2pRequest) -> Result<CreateP2pResponse> {
        Ok(CreateP2pResponse {
            chat_id: format!("p2p-{}", req.user_id),
            chat: ChatDetail {
                summary: ChatSummary {
                    chat_id: format!("p2p-{}", req.user_id),
                    chat_type: ChatType::P2p,
                    is_thread_chat: false,
                    is_self_chat: false,
                    name: None,
                },
                last_position: 0,
                updated_at: Utc::now(),
            },
        })
    }
    async fn send_message(
        &self,
        _req: SendMessageRequest,
        _idempotency_key: Option<&str>,
    ) -> Result<SendMessageResponse> {
        Ok(SendMessageResponse {
            msg_id: "m1".to_owned(),
            cid: "cid-1".to_owned(),
            sent_at: Utc::now(),
        })
    }
    async fn recall_message(&self, _msg_id: &str, _req: RecallRequest) -> Result<()> {
        Ok(())
    }
    async fn add_reaction(&self, _msg_id: &str, _req: ReactionRequest) -> Result<()> {
        Ok(())
    }
    async fn remove_reaction(
        &self,
        _msg_id: &str,
        _account_id: &str,
        _reaction: &str,
    ) -> Result<()> {
        Ok(())
    }
    async fn forward_messages(&self, req: ForwardRequest) -> Result<ForwardResponse> {
        Ok(ForwardResponse {
            msg_ids: req.msg_ids,
            sent_at: Utc::now(),
        })
    }
    async fn mark_read(&self, _chat_id: &str, _req: MarkReadRequest) -> Result<()> {
        Ok(())
    }
    async fn upload_media(
        &self,
        _account_id: &str,
        _kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        Ok(MediaUploadResponse {
            media_key: "k".to_owned(),
            filename: filename.to_owned(),
            size: data.len() as u64,
            mime: mime.to_owned(),
        })
    }
    async fn download_media(&self, _query: MediaDownloadQuery) -> Result<MediaDownloadData> {
        Ok(MediaDownloadData {
            bytes: Bytes::new(),
            filename: None,
            mime: "application/octet-stream".to_owned(),
            size: 0,
        })
    }
    async fn list_contacts(&self, _query: ContactsQuery) -> Result<ContactsResponse> {
        Ok(ContactsResponse::default())
    }
    async fn get_user_profile(
        &self,
        _account_id: Option<&str>,
        user_id: &str,
    ) -> Result<UserProfileResponse> {
        Ok(UserProfileResponse {
            profile: UserProfileDetail {
                user_id: user_id.to_owned(),
                name: Some("测试用户".to_owned()),
                en_name: None,
                alias: None,
                department_name: None,
                tenant_id: None,
                tenant_name: None,
                description: None,
                email: None,
                city: None,
                employee_id: None,
                is_friend: true,
                is_resigned: false,
                contact_token: None,
                international_name: std::collections::BTreeMap::new(),
                custom_fields: std::collections::BTreeMap::new(),
            },
        })
    }
    async fn set_user_alias(
        &self,
        user_id: &str,
        req: UpdateUserAliasRequest,
    ) -> Result<UpdateUserAliasResponse> {
        Ok(UpdateUserAliasResponse {
            ok: true,
            user_id: user_id.to_owned(),
            alias: req.alias,
        })
    }
    async fn raw_rpc(&self, req: RawRpcRequest) -> Result<RawRpcResponse> {
        Ok(RawRpcResponse {
            command: req.command,
            status: 0,
            payload: req.payload,
        })
    }
}

#[tokio::test]
async fn service_traits_are_dyn_compatible() {
    let driver: Arc<dyn QrLoginDriver> = Arc::new(MockDriver);
    let session = driver.start_qr_login(Region::Feishu).await.unwrap();
    assert_eq!(session.region, Region::Feishu);
    let creds = driver
        .import_cookie(Region::Feishu, "session=x")
        .await
        .unwrap();

    let factory: Arc<dyn FeishuClientFactory> = Arc::new(MockFactory);
    let client: Arc<dyn FeishuAccountClient> =
        factory.create_client("work".to_owned(), creds).unwrap();
    assert_eq!(client.account_id(), "work");
    let chat = client.create_p2p_chat("u2").await.unwrap();
    assert_eq!(chat.summary.chat_id, "p2p-u2");

    let engine: Arc<dyn LarkPortEngine> = Arc::new(MockEngine);
    let status = engine.status().await.unwrap();
    assert_eq!(status.version, VERSION);
}
