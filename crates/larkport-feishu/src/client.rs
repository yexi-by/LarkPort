use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use larkport_proto::{
    DynamicRegistry, encode_send_message_request, im, normalize_chat, normalize_chatter,
    normalize_message_with_entities,
};
use larkport_types::{
    AccountCredentials, ChatDetail, ChatSummary, ChatType, ChatterInfo, ChatterType,
    FeishuAccountClient, FeishuClientFactory, ForwardResponse, InboundFeishuEvent, LarkPortError,
    MediaDownloadData, MediaUploadKind, MediaUploadResponse, MessageContent, MessageFlags,
    MessageType, NormalizedMessage, RawRpcResponse, Region, Result, SearchResponse, SearchScope,
    SearchUserHit, SendMessageRequest, SendMessageResponse, SenderSummary, ThreadInfo, async_trait,
};
use prost::Message as _;
use tokio::sync::{mpsc, watch};

use crate::FeishuConfig;
use crate::endpoints::{EndpointOverrides, build_isolated_http_client};
use crate::gateway::{
    CMD_CREATE_CHAT, CMD_DELETE_MESSAGE, CMD_DELETE_REACTION, CMD_PULL_CHATS_BY_IDS,
    CMD_PULL_CHATTERS_BY_IDS, CMD_PULL_MESSAGES_BY_IDS, CMD_PULL_MESSAGES_BY_POSITIONS,
    CMD_PUT_MERGE_FORWARD_MESSAGE, CMD_PUT_MESSAGE, CMD_PUT_REACTION, CMD_PUT_READ_MESSAGES,
    CMD_PUT_TRANSMIT_MESSAGE, call_gateway_packet,
};
use crate::media::{DEFAULT_UPLOAD_CHUNK_SIZE, MediaContext, download_media, upload_media};
use crate::rate_limit::SendRateLimiter;
use crate::ws::{DEFAULT_HEARTBEAT_INTERVAL, FrontierSessionContext, run_frontier_session};

const GATEWAY_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MEDIA_HTTP_TIMEOUT: Duration = Duration::from_secs(120);
const POSITIONS_BATCH_SIZE: usize = 100;

/// Factory creating region-isolated [`FeishuWebClient`] instances for managed accounts.
pub struct FeishuGatewayFactory {
    config: FeishuConfig,
    registry: Arc<DynamicRegistry>,
    overrides: HashMap<Region, EndpointOverrides>,
    heartbeat_interval: Duration,
    upload_chunk_size: usize,
}

impl FeishuGatewayFactory {
    /// Creates a new factory backed by `config` and `registry`.
    pub fn new(config: FeishuConfig, registry: Arc<DynamicRegistry>) -> Result<Self> {
        // Validate proxy URL eagerly if configured.
        let _ = build_isolated_http_client(&config, false, GATEWAY_HTTP_TIMEOUT)?;
        Ok(Self {
            config,
            registry,
            overrides: HashMap::new(),
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            upload_chunk_size: DEFAULT_UPLOAD_CHUNK_SIZE,
        })
    }

    /// Overrides upstream endpoints for a given region (primarily for tests).
    #[must_use]
    pub fn with_endpoints_override(
        mut self,
        region: Region,
        overrides: EndpointOverrides,
    ) -> Self {
        self.overrides.insert(region, overrides);
        self
    }

    /// Overrides the Frontier WS heartbeat interval (default 30s; useful in tests).
    #[must_use]
    pub const fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// Overrides the chunk size used for 3-phase CRC32 file uploads (default 4 MiB).
    #[must_use]
    pub const fn with_upload_chunk_size(mut self, chunk_size: usize) -> Self {
        self.upload_chunk_size = chunk_size;
        self
    }

    /// Constructs a concrete [`FeishuWebClient`] directly.
    pub fn build_web_client(
        &self,
        account_id: String,
        credentials: AccountCredentials,
    ) -> Result<FeishuWebClient> {
        let ep = self
            .overrides
            .get(&credentials.region)
            .cloned()
            .unwrap_or_else(|| EndpointOverrides::from_region(credentials.region));

        let mut client = FeishuWebClient::new(
            account_id,
            credentials,
            self.config.clone(),
            Arc::clone(&self.registry),
        )?
        .with_endpoints_override(ep)
        .with_heartbeat_interval(self.heartbeat_interval)
        .with_upload_chunk_size(self.upload_chunk_size);
        // Ensure zero-sized chunk cannot sneak in.
        if client.upload_chunk_size == 0 {
            client.upload_chunk_size = DEFAULT_UPLOAD_CHUNK_SIZE;
        }
        Ok(client)
    }
}

impl FeishuClientFactory for FeishuGatewayFactory {
    fn create_client(
        &self,
        account_id: String,
        credentials: AccountCredentials,
    ) -> Result<Arc<dyn FeishuAccountClient>> {
        let client = self.build_web_client(account_id, credentials)?;
        Ok(Arc::new(client))
    }
}

/// Authenticated single-account Feishu / Lark Web client implementing [`FeishuAccountClient`].
pub struct FeishuWebClient {
    account_id: String,
    credentials: AccountCredentials,
    endpoints: EndpointOverrides,
    http_no_redirect: reqwest::Client,
    http_gateway: reqwest::Client,
    http_media: reqwest::Client,
    registry: Arc<DynamicRegistry>,
    rate_limiter: SendRateLimiter,
    heartbeat_interval: Duration,
    upload_chunk_size: usize,
}

impl FeishuWebClient {
    /// Creates an isolated client bound strictly to `credentials.region`.
    pub fn new(
        account_id: String,
        credentials: AccountCredentials,
        config: FeishuConfig,
        registry: Arc<DynamicRegistry>,
    ) -> Result<Self> {
        let endpoints = EndpointOverrides::from_region(credentials.region);
        let http_no_redirect = build_isolated_http_client(&config, false, GATEWAY_HTTP_TIMEOUT)?;
        let http_gateway = build_isolated_http_client(&config, false, GATEWAY_HTTP_TIMEOUT)?;
        let http_media = build_isolated_http_client(&config, true, MEDIA_HTTP_TIMEOUT)?;
        let rate_limiter =
            SendRateLimiter::new(config.send_rate_limit_per_min, config.send_jitter_ms);

        Ok(Self {
            account_id,
            credentials,
            endpoints,
            http_no_redirect,
            http_gateway,
            http_media,
            registry,
            rate_limiter,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            upload_chunk_size: DEFAULT_UPLOAD_CHUNK_SIZE,
        })
    }

    #[must_use]
    pub fn with_endpoints_override(mut self, overrides: EndpointOverrides) -> Self {
        self.endpoints = overrides;
        self
    }

    #[must_use]
    pub const fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    #[must_use]
    pub const fn with_upload_chunk_size(mut self, chunk_size: usize) -> Self {
        self.upload_chunk_size = chunk_size;
        self
    }

    /// Probes the `frontier_ticket` endpoint for this account directly.
    pub async fn probe_ticket(&self) -> Result<crate::FrontierTicket> {
        crate::ticket::fetch_frontier_ticket(
            &self.http_no_redirect,
            &self.endpoints.frontier_ticket_url,
            &self.endpoints.web_origin,
            &self.credentials.cookie_header(),
            &self.account_id,
        )
        .await
    }
}

#[async_trait]
impl FeishuAccountClient for FeishuWebClient {
    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn region(&self) -> Region {
        self.credentials.region
    }

    fn user_id(&self) -> &str {
        &self.credentials.user_id
    }

    async fn connect_and_run(
        &self,
        inbound_tx: mpsc::Sender<InboundFeishuEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let ctx = FrontierSessionContext {
            http_no_redirect: &self.http_no_redirect,
            http_gateway: &self.http_gateway,
            endpoints: &self.endpoints,
            credentials: &self.credentials,
            account_id: &self.account_id,
            heartbeat_interval: self.heartbeat_interval,
        };
        run_frontier_session(&ctx, inbound_tx, shutdown).await
    }

    async fn pull_recent_chats(&self, limit: usize) -> Result<Vec<ChatDetail>> {
        let max_items = limit.max(1);
        let mut cursor: i64 = 0;
        let mut chats_by_id: HashMap<String, ChatDetail> = HashMap::new();
        let mut ordered_ids: Vec<String> = Vec::new();
        let mut missing_metadata_ids: Vec<String> = Vec::new();

        // Paginate `PullFeedCards` (cmd=41) with `includeFolded: true` so inbox boxes are included.
        for _page in 0..10 {
            let remaining = max_items.saturating_sub(ordered_ids.len());
            if remaining == 0 {
                break;
            }
            let req_json = serde_json::json!({
                "cursor": cursor,
                "count": remaining.min(100),
                "includeFolded": true,
            });
            let (cmd, payload) = self
                .registry
                .encode_json_request("PullFeedCards", &req_json)?;
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                cmd,
                payload,
                None,
            )
            .await?;
            let resp_json = self
                .registry
                .decode_json_response("PullFeedCards", &resp_pkt.payload)?;

            // Parse sidecar entity chats first.
            let entity_chats = resp_json
                .pointer("/entity/chats")
                .and_then(serde_json::Value::as_object);

            if let Some(cards) = resp_json.get("cards").and_then(serde_json::Value::as_array) {
                for card in cards {
                    let Some(chat_id) = card
                        .get("id")
                        .and_then(serde_json::Value::as_str)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let card_pos = card
                        .get("lastMessagePosition")
                        .or_else(|| card.get("last_message_position"))
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(0);
                    let display_ts = card
                        .get("displayTime")
                        .or_else(|| card.get("display_time"))
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(0);

                    let detail = if let Some(chat_obj) =
                        entity_chats.and_then(|map| map.get(chat_id))
                    {
                        let mut d = chat_detail_from_dynamic_json(chat_id, chat_obj);
                        if card_pos > d.last_position {
                            d.last_position = card_pos;
                        }
                        d
                    } else {
                        missing_metadata_ids.push(chat_id.to_owned());
                        let chat_type = parse_dynamic_chat_type(
                            card.get("entityType")
                                .or_else(|| card.get("entity_type")),
                        );
                        ChatDetail {
                            summary: ChatSummary {
                                chat_id: chat_id.to_owned(),
                                chat_type,
                                is_thread_chat: matches!(chat_type, ChatType::TopicGroup),
                                is_self_chat: false,
                                name: None,
                            },
                            last_position: card_pos,
                            updated_at: ts_to_utc(display_ts),
                        }
                    };

                    if !chats_by_id.contains_key(chat_id) {
                        ordered_ids.push(chat_id.to_owned());
                    }
                    chats_by_id.insert(chat_id.to_owned(), detail);
                    if ordered_ids.len() >= max_items {
                        break;
                    }
                }
            }

            let has_more = resp_json
                .get("hasMore")
                .or_else(|| resp_json.get("has_more"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            let next_cursor = resp_json
                .get("nextCursor")
                .or_else(|| resp_json.get("next_cursor"))
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0);

            if !has_more || next_cursor == cursor || next_cursor == 0 {
                break;
            }
            cursor = next_cursor;
        }

        // Enrich cards that did not include inline chat entities via PullChatsByIds.
        if !missing_metadata_ids.is_empty()
            && let Ok(enriched) = self.pull_chats_by_ids(&missing_metadata_ids).await
        {
            for chat in enriched {
                chats_by_id
                    .entry(chat.summary.chat_id.clone())
                    .and_modify(|existing| {
                        let max_pos = existing.last_position.max(chat.last_position);
                        *existing = chat.clone();
                        existing.last_position = max_pos;
                    })
                    .or_insert(chat);
            }
        }

        let mut out = Vec::with_capacity(ordered_ids.len());
        for id in ordered_ids {
            if let Some(chat) = chats_by_id.remove(&id) {
                out.push(chat);
            }
        }
        Ok(out)
    }

    async fn pull_chats_by_ids(&self, chat_ids: &[String]) -> Result<Vec<ChatDetail>> {
        if chat_ids.is_empty() {
            return Ok(Vec::new());
        }
        let req = im::PullChatsByIdsRequest {
            chat_ids: chat_ids.to_vec(),
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PULL_CHATS_BY_IDS,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::PullChatsByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(
            |err| LarkPortError::Upstream {
                message: format!("failed to decode PullChatsByIdsResponse: {err}"),
                retryable: false,
            },
        )?;

        let mut out = Vec::with_capacity(resp.chats.len());
        for id in chat_ids {
            if let Some(chat) = resp.chats.get(id) {
                out.push(normalize_chat(chat));
            }
        }
        // Include any returned chats whose map key differed or wasn't in order.
        for (id, chat) in &resp.chats {
            if !chat_ids.iter().any(|requested| requested == id) {
                out.push(normalize_chat(chat));
            }
        }
        Ok(out)
    }

    async fn pull_chatters_by_ids(&self, chatter_ids: &[String]) -> Result<Vec<ChatterInfo>> {
        if chatter_ids.is_empty() {
            return Ok(Vec::new());
        }
        let req = im::PullChattersByIdsRequest {
            chatter_ids: chatter_ids.to_vec(),
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PULL_CHATTERS_BY_IDS,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::PullChattersByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(
            |err| LarkPortError::Upstream {
                message: format!("failed to decode PullChattersByIdsResponse: {err}"),
                retryable: false,
            },
        )?;

        let mut out = Vec::with_capacity(resp.chatters.len());
        for id in chatter_ids {
            if let Some(chatter) = resp.chatters.get(id) {
                out.push(normalize_chatter(chatter));
            }
        }
        for (id, chatter) in &resp.chatters {
            if !chatter_ids.iter().any(|requested| requested == id) {
                out.push(normalize_chatter(chatter));
            }
        }
        Ok(out)
    }

    async fn pull_messages_by_positions(
        &self,
        chat_id: &str,
        start_pos: i64,
        end_pos: i64,
    ) -> Result<Vec<NormalizedMessage>> {
        if chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id must not be empty".to_owned(),
            ));
        }
        let start = start_pos.max(1);
        if end_pos < start {
            return Ok(Vec::new());
        }

        let all_positions: Vec<i32> = (start..=end_pos)
            .filter_map(|p| i32::try_from(p).ok())
            .collect();
        let mut by_id: HashMap<String, NormalizedMessage> = HashMap::new();

        for chunk in all_positions.chunks(POSITIONS_BATCH_SIZE) {
            let req = im::PullMessagesByPositionsRequest {
                chat_id: chat_id.to_owned(),
                positions: chunk.to_vec(),
            };
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PULL_MESSAGES_BY_POSITIONS,
                req.encode_to_vec(),
                None,
            )
            .await?;
            let resp = im::PullMessagesByPositionsResponse::decode(resp_pkt.payload.as_slice())
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("failed to decode PullMessagesByPositionsResponse: {err}"),
                    retryable: false,
                })?;

            for raw in resp.messages.values() {
                let chat = resp.chats.get(&raw.chat_id);
                let sender = resp.chatters.get(&raw.from_id);
                let norm = normalize_message_with_entities(
                    raw,
                    false,
                    false,
                    chat,
                    sender,
                    &self.credentials.user_id,
                );
                by_id.insert(norm.msg_id.clone(), norm);
            }
        }

        let mut messages: Vec<NormalizedMessage> = by_id.into_values().collect();
        messages.sort_by_key(|m| (m.position.unwrap_or(i64::MAX), m.created_at));
        Ok(messages)
    }

    async fn pull_messages_by_ids(&self, msg_ids: &[String]) -> Result<Vec<NormalizedMessage>> {
        if msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        let req = im::PullMessagesByIdsRequest {
            message_ids: msg_ids.to_vec(),
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PULL_MESSAGES_BY_IDS,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::PullMessagesByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(
            |err| LarkPortError::Upstream {
                message: format!("failed to decode PullMessagesByIdsResponse: {err}"),
                retryable: false,
            },
        )?;

        let mut messages: Vec<NormalizedMessage> = resp
            .messages
            .values()
            .map(|raw| {
                let chat = resp.chats.get(&raw.chat_id);
                let sender = resp.chatters.get(&raw.from_id);
                normalize_message_with_entities(
                    raw,
                    false,
                    false,
                    chat,
                    sender,
                    &self.credentials.user_id,
                )
            })
            .collect();
        messages.sort_by_key(|m| (m.position.unwrap_or(i64::MAX), m.created_at));
        Ok(messages)
    }

    async fn search(
        &self,
        query: &str,
        scope: SearchScope,
        limit: usize,
    ) -> Result<SearchResponse> {
        let scope_enum = match scope {
            SearchScope::All => "SEARCH_SCOPE_ALL",
            SearchScope::Users => "SEARCH_SCOPE_USERS",
            SearchScope::Chats => "SEARCH_SCOPE_CHATS",
            SearchScope::Messages => "SEARCH_SCOPE_MESSAGES",
        };
        let req_json = serde_json::json!({
            "query": query,
            "scope": scope_enum,
            "begin": 0,
            "end": i32::try_from(limit.max(1)).unwrap_or(50),
        });
        let (cmd, payload) = self.registry.encode_json_request("Search", &req_json)?;
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            cmd,
            payload,
            None,
        )
        .await?;
        let resp_json = self
            .registry
            .decode_json_response("Search", &resp_pkt.payload)?;

        Ok(parse_search_response(&resp_json, &self.credentials.user_id))
    }

    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail> {
        if user_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "user_id must not be empty".to_owned(),
            ));
        }
        let req = im::CreateP2pChatRequest {
            chatter_id: user_id.trim().to_owned(),
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_CREATE_CHAT,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::CreateP2pChatResponse::decode(resp_pkt.payload.as_slice()).map_err(
            |err| LarkPortError::Upstream {
                message: format!("failed to decode CreateP2pChatResponse: {err}"),
                retryable: false,
            },
        )?;
        let chat = resp.chat.ok_or_else(|| LarkPortError::Upstream {
            message: "CreateP2pChatResponse missing chat entity".to_owned(),
            retryable: false,
        })?;
        Ok(normalize_chat(&chat))
    }

    async fn send_message(
        &self,
        req: &SendMessageRequest,
        cid: &str,
        resolved_root_id: Option<&str>,
        resolved_parent_id: Option<&str>,
    ) -> Result<SendMessageResponse> {
        // Respect per-account rate limit + randomized send jitter before sending.
        self.rate_limiter.acquire().await;

        let is_thread_hint = resolved_root_id.is_some_and(|s| !s.trim().is_empty())
            || req
                .reply
                .as_ref()
                .is_some_and(|r| r.mode == larkport_types::ReplyMode::Thread);
        let put_req = encode_send_message_request(
            &req.chat_id,
            &req.content,
            cid,
            resolved_root_id,
            resolved_parent_id,
            is_thread_hint,
        )?;
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PUT_MESSAGE,
            put_req.encode_to_vec(),
            Some(cid),
        )
        .await?;

        let resp = im::PutMessageResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
            LarkPortError::Upstream {
                message: format!("failed to decode PutMessageResponse: {err}"),
                retryable: false,
            }
        })?;

        let (msg_id, sent_at) = match resp.message {
            Some(m) => (m.id, ts_to_utc(m.create_time)),
            None => (String::new(), Utc::now()),
        };

        if msg_id.is_empty() {
            return Err(LarkPortError::Upstream {
                message: "PutMessageResponse did not return a message ID".to_owned(),
                retryable: false,
            });
        }

        let resp_cid = if resp.cid.trim().is_empty() {
            cid.to_owned()
        } else {
            resp.cid
        };

        Ok(SendMessageResponse {
            msg_id,
            cid: resp_cid,
            sent_at,
        })
    }

    async fn recall_message(&self, msg_id: &str) -> Result<()> {
        if msg_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_id must not be empty".to_owned(),
            ));
        }
        let req = im::RecallMessageRequest {
            message_id: msg_id.trim().to_owned(),
        };
        let _ = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_DELETE_MESSAGE,
            req.encode_to_vec(),
            None,
        )
        .await?;
        Ok(())
    }

    async fn add_reaction(&self, msg_id: &str, reaction: &str) -> Result<()> {
        if msg_id.trim().is_empty() || reaction.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_id and reaction must not be empty".to_owned(),
            ));
        }
        let req = im::PutReactionRequest {
            message_id: msg_id.trim().to_owned(),
            reaction_type: reaction.trim().to_owned(),
        };
        let _ = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PUT_REACTION,
            req.encode_to_vec(),
            None,
        )
        .await?;
        Ok(())
    }

    async fn remove_reaction(&self, msg_id: &str, reaction: &str) -> Result<()> {
        if msg_id.trim().is_empty() || reaction.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_id and reaction must not be empty".to_owned(),
            ));
        }
        let req = im::DeleteReactionRequest {
            message_id: msg_id.trim().to_owned(),
            reaction_type: reaction.trim().to_owned(),
        };
        let _ = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_DELETE_REACTION,
            req.encode_to_vec(),
            None,
        )
        .await?;
        Ok(())
    }

    async fn forward_messages(
        &self,
        msg_ids: &[String],
        to_chat_id: &str,
        merge: bool,
    ) -> Result<ForwardResponse> {
        if msg_ids.is_empty() || to_chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_ids and to_chat_id must not be empty".to_owned(),
            ));
        }
        self.rate_limiter.acquire().await;

        let req = im::BatchTransmitRequest {
            message_ids: msg_ids.to_vec(),
            chat_ids: vec![to_chat_id.trim().to_owned()],
            is_merge_forward: merge,
        };
        let cmd = if merge {
            CMD_PUT_MERGE_FORWARD_MESSAGE
        } else {
            CMD_PUT_TRANSMIT_MESSAGE
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            cmd,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::BatchTransmitResponse::decode(resp_pkt.payload.as_slice()).map_err(
            |err| LarkPortError::Upstream {
                message: format!("failed to decode BatchTransmitResponse: {err}"),
                retryable: false,
            },
        )?;
        Ok(ForwardResponse {
            msg_ids: resp.message_ids,
            sent_at: Utc::now(),
        })
    }

    async fn mark_read(
        &self,
        chat_id: &str,
        max_position: Option<i64>,
        msg_ids: &[String],
    ) -> Result<()> {
        if chat_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "chat_id must not be empty".to_owned(),
            ));
        }
        let req = im::PutReadMessagesRequest {
            chat_id: chat_id.trim().to_owned(),
            message_ids: msg_ids.to_vec(),
            max_position: max_position
                .and_then(|p| i32::try_from(p).ok())
                .unwrap_or(0),
        };
        let _ = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PUT_READ_MESSAGES,
            req.encode_to_vec(),
            None,
        )
        .await?;
        Ok(())
    }

    async fn upload_media(
        &self,
        kind: MediaUploadKind,
        filename: &str,
        mime: &str,
        data: Bytes,
    ) -> Result<MediaUploadResponse> {
        let ctx = MediaContext {
            client: &self.http_media,
            endpoints: &self.endpoints,
            credentials: &self.credentials,
            account_id: &self.account_id,
            default_chunk_size: self.upload_chunk_size,
        };
        upload_media(&ctx, kind, filename, mime, data).await
    }

    async fn download_media(
        &self,
        chat_id: &str,
        msg_id: &str,
        media_key: &str,
    ) -> Result<MediaDownloadData> {
        let ctx = MediaContext {
            client: &self.http_media,
            endpoints: &self.endpoints,
            credentials: &self.credentials,
            account_id: &self.account_id,
            default_chunk_size: self.upload_chunk_size,
        };
        download_media(&ctx, chat_id, msg_id, media_key).await
    }

    async fn raw_rpc(&self, command: &str, payload: serde_json::Value) -> Result<RawRpcResponse> {
        let (cmd, req_bytes) = self.registry.encode_json_request(command, &payload)?;
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            cmd,
            req_bytes,
            None,
        )
        .await?;
        let decoded = self
            .registry
            .decode_json_response(command, &resp_pkt.payload)?;
        Ok(RawRpcResponse {
            command: command.to_owned(),
            status: resp_pkt.status,
            payload: decoded,
        })
    }
}

fn chat_detail_from_dynamic_json(chat_id: &str, obj: &serde_json::Value) -> ChatDetail {
    let chat_type = parse_dynamic_chat_type(obj.get("type"));
    let chat_mode_thread = obj
        .get("chatMode")
        .or_else(|| obj.get("chat_mode"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| s.contains("THREAD"));
    let is_thread_chat = matches!(chat_type, ChatType::TopicGroup) || chat_mode_thread;
    let is_self_chat = obj
        .get("isSelfChat")
        .or_else(|| obj.get("is_self_chat"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let name = obj
        .get("name")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let last_position = obj
        .get("lastMessagePosition")
        .or_else(|| obj.get("last_message_position"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let update_time = obj
        .get("updateTime")
        .or_else(|| obj.get("update_time"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);

    ChatDetail {
        summary: ChatSummary {
            chat_id: obj
                .get("id")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(chat_id)
                .to_owned(),
            chat_type,
            is_thread_chat,
            is_self_chat,
            name,
        },
        last_position,
        updated_at: ts_to_utc(update_time),
    }
}

fn parse_search_response(json: &serde_json::Value, self_user_id: &str) -> SearchResponse {
    let mut users = Vec::new();
    let mut chats = Vec::new();
    let mut messages = Vec::new();

    let entity_chatters = json
        .pointer("/entity/chatters")
        .and_then(serde_json::Value::as_object);
    let entity_chats = json
        .pointer("/entity/chats")
        .and_then(serde_json::Value::as_object);

    if let Some(results) = json.get("results").and_then(serde_json::Value::as_array) {
        for item in results {
            let id = item
                .get("id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            if id.is_empty() {
                continue;
            }
            let kind = item
                .get("kind")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let title = item
                .get("title")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_owned();
            let summary = item
                .get("summary")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_owned();
            let chat_id = item
                .get("chatId")
                .or_else(|| item.get("chat_id"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_owned();
            let ts = item
                .get("timestamp")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0);

            match kind {
                "SEARCH_SCOPE_USERS" => {
                    let chatter_type = entity_chatters
                        .and_then(|m| m.get(id))
                        .and_then(|c| c.get("type"))
                        .map(parse_dynamic_chatter_type)
                        .unwrap_or(ChatterType::User);
                    users.push(SearchUserHit {
                        user_id: id.to_owned(),
                        name: title,
                        chatter_type,
                    });
                }
                "SEARCH_SCOPE_CHATS" => {
                    let detail = if let Some(chat_obj) = entity_chats.and_then(|m| m.get(id)) {
                        chat_detail_from_dynamic_json(id, chat_obj)
                    } else {
                        ChatDetail {
                            summary: ChatSummary {
                                chat_id: id.to_owned(),
                                chat_type: ChatType::Group,
                                is_thread_chat: false,
                                is_self_chat: false,
                                name: (!title.is_empty()).then_some(title),
                            },
                            last_position: 0,
                            updated_at: ts_to_utc(ts),
                        }
                    };
                    chats.push(detail);
                }
                "SEARCH_SCOPE_MESSAGES" => {
                    let chat_summary = entity_chats
                        .and_then(|m| m.get(&chat_id))
                        .map(|obj| chat_detail_from_dynamic_json(&chat_id, obj).summary)
                        .unwrap_or(ChatSummary {
                            chat_id: chat_id.clone(),
                            chat_type: ChatType::Unknown,
                            is_thread_chat: false,
                            is_self_chat: false,
                            name: None,
                        });
                    messages.push(NormalizedMessage {
                        msg_id: id.to_owned(),
                        position: None,
                        created_at: ts_to_utc(ts),
                        msg_type: MessageType::Text,
                        chat: chat_summary,
                        sender: SenderSummary {
                            user_id: String::new(),
                            name: (!title.is_empty()).then_some(title),
                            chatter_type: ChatterType::Unknown,
                            is_self: false,
                        },
                        flags: MessageFlags::default(),
                        thread: ThreadInfo::default(),
                        content: MessageContent {
                            text: summary,
                            ..Default::default()
                        },
                    });
                }
                _ => {
                    let _ = self_user_id;
                }
            }
        }
    }

    SearchResponse {
        users,
        chats,
        messages,
    }
}

fn parse_dynamic_chat_type(val: Option<&serde_json::Value>) -> ChatType {
    match val.and_then(serde_json::Value::as_str) {
        Some("CHAT_TYPE_P2P") => ChatType::P2p,
        Some("CHAT_TYPE_GROUP") => ChatType::Group,
        Some("CHAT_TYPE_TOPIC_GROUP") => ChatType::TopicGroup,
        _ => match val.and_then(serde_json::Value::as_i64) {
            Some(1) => ChatType::P2p,
            Some(2) => ChatType::Group,
            Some(3) => ChatType::TopicGroup,
            _ => ChatType::Unknown,
        },
    }
}

fn parse_dynamic_chatter_type(val: &serde_json::Value) -> ChatterType {
    match val.as_str() {
        Some("CHATTER_TYPE_USER") => ChatterType::User,
        Some("CHATTER_TYPE_BOT") => ChatterType::Bot,
        Some("CHATTER_TYPE_AI") => ChatterType::Ai,
        _ => ChatterType::Unknown,
    }
}

fn ts_to_utc(raw_ts: i64) -> DateTime<Utc> {
    if raw_ts <= 0 {
        return Utc::now();
    }
    if raw_ts >= 100_000_000_000 {
        DateTime::from_timestamp_millis(raw_ts).unwrap_or_else(Utc::now)
    } else {
        DateTime::from_timestamp(raw_ts, 0).unwrap_or_else(Utc::now)
    }
}
