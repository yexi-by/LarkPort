use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt as _};
use larkport_proto::{
    DynamicRegistry, encode_send_message_request, im, map_message_type, normalize_chat,
    normalize_chatter, normalize_contact_chatter, normalize_message_with_entities,
    normalize_user_profile, raw_message_created_ts,
};
use larkport_types::{
    AccountCredentials, ChatDetail, ChatSummary, ChatType, ChatterInfo, ChatterType,
    ContactsResponse, FeishuAccountClient, FeishuClientFactory, ForwardResponse,
    InboundFeishuEvent, LarkPortError, MediaDownloadData, MediaUploadKind, MediaUploadResponse,
    MessageContent, MessageFlags, MessageType, NormalizedMessage, RawRpcResponse, Region, Result,
    SearchResponse, SearchScope, SearchUserHit, SendMessageRequest, SendMessageResponse,
    SenderSummary, ThreadInfo, UserProfileDetail, async_trait,
};
use prost::Message as _;
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

use crate::FeishuConfig;
use crate::endpoints::{EndpointOverrides, build_isolated_http_client};
use crate::gateway::{
    CMD_DELETE_MESSAGE, CMD_DELETE_REACTION, CMD_PATCH_USER_MEMO, CMD_PULL_CHAT_CHATTERS,
    CMD_PULL_CHATS_BY_IDS, CMD_PULL_CHATTERS_BY_IDS, CMD_PULL_CONTACTS, CMD_PULL_FEED_CARDS,
    CMD_PULL_MESSAGES_BY_IDS, CMD_PULL_MESSAGES_BY_POSITIONS, CMD_PULL_USER_PROFILE,
    CMD_PUT_MERGE_FORWARD_MESSAGE, CMD_PUT_MESSAGE, CMD_PUT_P2P_CHATS, CMD_PUT_REACTION,
    CMD_PUT_READ_MESSAGES, CMD_PUT_TRANSMIT_MESSAGE, CMD_PUT_USER_ALIAS, CMD_UNIVERSAL_SEARCH,
    call_gateway_packet,
};
use crate::media::{DEFAULT_UPLOAD_CHUNK_SIZE, MediaContext, download_media, upload_media};
use crate::rate_limit::SendRateLimiter;
use crate::ws::{DEFAULT_HEARTBEAT_INTERVAL, FrontierSessionContext, run_frontier_session};
use crate::ws_proxy::{WsProxyConfig, parse_ws_proxy_config};

const GATEWAY_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MEDIA_HTTP_TIMEOUT: Duration = Duration::from_secs(120);
const POSITIONS_BATCH_SIZE: usize = 100;
const MAX_FOLDED_BOX_EXPANSIONS: usize = 5;
const MAX_P2P_CHATTERS_LOOKUPS: usize = 50;
const P2P_CHATTERS_CONCURRENCY: usize = 8;

// 线上 `entities.FeedCard.Type` 枚举常量
const FEED_CARD_TYPE_CHAT: i32 = 1;
const FEED_CARD_TYPE_THREAD: i32 = 4;
const FEED_CARD_TYPE_BOX: i32 = 5;
const FEED_CARD_TYPE_TOPIC: i32 = 7;

// 线上 `usearch.SearchEntityType` 枚举常量
const SEARCH_ENTITY_USER: i32 = 1;
const SEARCH_ENTITY_BOT: i32 = 2;
const SEARCH_ENTITY_GROUP_CHAT: i32 = 3;
const SEARCH_ENTITY_MESSAGE: i32 = 5;

/// 为受管账号创建区域隔离 [`FeishuWebClient`] 实例的工厂。
pub struct FeishuGatewayFactory {
    config: FeishuConfig,
    registry: Arc<DynamicRegistry>,
    overrides: HashMap<Region, EndpointOverrides>,
    heartbeat_interval: Duration,
    upload_chunk_size: usize,
}

impl FeishuGatewayFactory {
    /// 基于 `config` 与 `registry` 创建新的客户端工厂。
    pub fn new(config: FeishuConfig, registry: Arc<DynamicRegistry>) -> Result<Self> {
        // 若配置了代理 URL，提前校验 HTTP 与 Frontier WebSocket 代理配置有效性。
        let _ = build_isolated_http_client(&config, false, GATEWAY_HTTP_TIMEOUT)?;
        let _ = parse_ws_proxy_config(config.proxy_url.as_deref())?;
        Ok(Self {
            config,
            registry,
            overrides: HashMap::new(),
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            upload_chunk_size: DEFAULT_UPLOAD_CHUNK_SIZE,
        })
    }

    /// 覆写指定区域的上游端点（主要用于测试）。
    #[must_use]
    pub fn with_endpoints_override(mut self, region: Region, overrides: EndpointOverrides) -> Self {
        self.overrides.insert(region, overrides);
        self
    }

    /// 覆写 Frontier WebSocket 心跳间隔（默认 25 秒，便于测试）。
    #[must_use]
    pub const fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// 覆写分片文件上传的默认分片大小（默认 4 MiB）。
    #[must_use]
    pub const fn with_upload_chunk_size(mut self, chunk_size: usize) -> Self {
        self.upload_chunk_size = chunk_size;
        self
    }

    /// 直接构造具体的 [`FeishuWebClient`] 实例。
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
        // 防止分片大小为 0 的非法配置混入。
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

/// 实现 [`FeishuAccountClient`] 的单账号已认证飞书 / Lark Web 客户端。
pub struct FeishuWebClient {
    account_id: String,
    credentials: AccountCredentials,
    endpoints: EndpointOverrides,
    http_no_redirect: reqwest::Client,
    http_gateway: reqwest::Client,
    http_media: reqwest::Client,
    ws_proxy: Option<WsProxyConfig>,
    registry: Arc<DynamicRegistry>,
    rate_limiter: SendRateLimiter,
    heartbeat_interval: Duration,
    upload_chunk_size: usize,
}

impl FeishuWebClient {
    /// 创建严格绑定到 `credentials.region` 的隔离客户端。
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
        let ws_proxy = parse_ws_proxy_config(config.proxy_url.as_deref())?;
        let rate_limiter =
            SendRateLimiter::new(config.send_rate_limit_per_min, config.send_jitter_ms);

        Ok(Self {
            account_id,
            credentials,
            endpoints,
            http_no_redirect,
            http_gateway,
            http_media,
            ws_proxy,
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

    /// 直接探测当前账号的 `frontier_ticket` 端点。
    pub async fn probe_ticket(&self) -> Result<crate::FrontierTicket> {
        crate::ticket::fetch_frontier_ticket(
            &self.http_no_redirect,
            &self.endpoints.frontier_ticket_url,
            &self.endpoints.web_origin,
            &self.credentials.cookie_header(),
            Some(self.credentials.device_id.as_str()),
            &self.account_id,
        )
        .await
    }

    /// 为名称为空的 P2P 单聊解析对端联系人昵称：
    /// 1. 优先利用 feed 内联末条消息发送者或会话 `owner_id`（非本人时即为对端 UID），一次性批量走 `cmd=46`；
    /// 2. 剩余少数“本人建聊且末条消息由本人发出”的 P2P 会话，以有界并发调用 `cmd=44` 补查成员。
    async fn resolve_p2p_chat_names(
        &self,
        chats: &mut [ChatDetail],
        embedded_messages: &HashMap<String, im::Message>,
        last_msg_by_chat: &HashMap<String, String>,
        p2p_owner_by_chat: &HashMap<String, String>,
    ) {
        let self_uid = self.credentials.user_id.as_str();
        let mut partner_uid_by_chat: HashMap<String, String> = HashMap::new();
        let mut need_member_lookup: Vec<String> = Vec::new();

        for chat in chats.iter_mut() {
            if chat.summary.chat_type != ChatType::P2p {
                continue;
            }
            if chat.summary.is_self_chat {
                if chat.summary.name.is_none() {
                    chat.summary.name = self
                        .credentials
                        .user_name
                        .clone()
                        .or_else(|| Some("文件传输助手（自聊）".to_owned()));
                }
                continue;
            }
            if chat.summary.name.is_some() {
                continue;
            }
            let cid = &chat.summary.chat_id;
            if let Some(msg_id) = last_msg_by_chat.get(cid)
                && let Some(msg) = embedded_messages.get(msg_id)
                && !msg.from_id.trim().is_empty()
                && msg.from_id != self_uid
            {
                partner_uid_by_chat.insert(cid.clone(), msg.from_id.clone());
                continue;
            }
            if let Some(owner_id) = p2p_owner_by_chat.get(cid)
                && !owner_id.trim().is_empty()
                && owner_id != self_uid
            {
                partner_uid_by_chat.insert(cid.clone(), owner_id.clone());
                continue;
            }
            if need_member_lookup.len() < MAX_P2P_CHATTERS_LOOKUPS {
                need_member_lookup.push(cid.clone());
            }
        }

        let mut resolved_names: HashMap<String, String> = HashMap::new();

        // 1. 批量按已知对端 user_id 查询昵称（cmd=46）
        if !partner_uid_by_chat.is_empty() {
            let unique_uids: Vec<String> = partner_uid_by_chat
                .values()
                .cloned()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            if let Ok(chatters) = self.pull_chatters_by_ids(&unique_uids).await {
                let by_uid: HashMap<String, String> = chatters
                    .into_iter()
                    .filter_map(|c| c.name.map(|n| (c.chatter_id, n)))
                    .collect();
                for (cid, uid) in &partner_uid_by_chat {
                    if let Some(name) = by_uid.get(uid) {
                        resolved_names.insert(cid.clone(), name.clone());
                    }
                }
            }
        }

        // 2. 对无法直接推断对端的 P2P 会话，以有界并发调用 cmd=44 补查成员
        if !need_member_lookup.is_empty() {
            let fetched: Vec<(String, Option<String>)> = stream::iter(need_member_lookup)
                .map(|cid| async move {
                    let req = im::PullChatChattersRequest {
                        chat_id: cid.clone(),
                        need_chatters: true,
                        cursor: 0,
                        offset: String::new(),
                        limit: 5,
                    };
                    let Ok(resp_pkt) = call_gateway_packet(
                        &self.http_gateway,
                        &self.endpoints,
                        &self.credentials,
                        &self.account_id,
                        CMD_PULL_CHAT_CHATTERS,
                        req.encode_to_vec(),
                        None,
                    )
                    .await
                    else {
                        return (cid, None);
                    };
                    let Ok(resp) =
                        im::PullChatChattersResponse::decode(resp_pkt.payload.as_slice())
                    else {
                        return (cid, None);
                    };
                    let partner = resp
                        .chatters
                        .values()
                        .find(|c| c.id != self_uid)
                        .or_else(|| resp.chatters.values().next());
                    let name = partner.and_then(|chatter| normalize_chatter(chatter).name);
                    (cid, name)
                })
                .buffer_unordered(P2P_CHATTERS_CONCURRENCY)
                .collect()
                .await;

            for (cid, name) in fetched {
                if let Some(name) = name {
                    resolved_names.insert(cid, name);
                }
            }
        }

        for chat in chats.iter_mut() {
            if chat.summary.name.is_none()
                && let Some(name) = resolved_names.get(&chat.summary.chat_id)
            {
                chat.summary.name = Some(name.clone());
            }
        }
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
            ws_proxy: self.ws_proxy.as_ref(),
        };
        run_frontier_session(&ctx, inbound_tx, shutdown).await
    }

    async fn pull_recent_chats(&self, limit: usize) -> Result<Vec<ChatDetail>> {
        let max_items = limit.max(1);
        let mut cursor: i64 = 0;
        let mut chats_by_id: HashMap<String, ChatDetail> = HashMap::new();
        let mut ordered_ids: Vec<String> = Vec::new();
        let mut missing_metadata_ids: Vec<String> = Vec::new();
        let mut folded_box_ids: Vec<i64> = Vec::new();
        let mut embedded_messages: HashMap<String, im::Message> = HashMap::new();
        let mut last_msg_by_chat: HashMap<String, String> = HashMap::new();
        let mut p2p_owner_by_chat: HashMap<String, String> = HashMap::new();

        // 步骤 1：分页调用 `feed.PullFeedCardsRequest`（cmd=1000）拉取收件箱会话卡片。
        for page in 0..10 {
            let remaining = max_items.saturating_sub(ordered_ids.len());
            if remaining == 0 {
                break;
            }
            let req = im::PullFeedCardsRequest {
                feed_type: 1, // INBOX
                pull_type: if page == 0 { 1 } else { 2 },
                cursor,
                count: i32::try_from(remaining.min(100)).unwrap_or(50),
                parent_card_id: 0,
                use_ms_cursor: true,
                pull_feed_type: 1, // ALL
                business_type: 1,  // LARK
                with_message_entity: true,
            };
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PULL_FEED_CARDS,
                req.encode_to_vec(),
                None,
            )
            .await?;
            let resp =
                im::PullFeedCardsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                    LarkPortError::Upstream {
                        message: format!("解码 PullFeedCardsResponse 失败：{err}"),
                        retryable: false,
                    }
                })?;

            absorb_feed_cards_response(
                &resp,
                max_items,
                &mut chats_by_id,
                &mut ordered_ids,
                &mut missing_metadata_ids,
                &mut folded_box_ids,
                &mut embedded_messages,
                &mut last_msg_by_chat,
                &mut p2p_owner_by_chat,
            );

            let next_cursor = resp.next_cursor;
            if resp.cards.is_empty() || next_cursor <= 0 || next_cursor == cursor {
                break;
            }
            cursor = next_cursor;
        }

        // 步骤 2：展开折叠消息盒（BOX, entity_type=5）中的会话卡片。
        for box_id in folded_box_ids.into_iter().take(MAX_FOLDED_BOX_EXPANSIONS) {
            if ordered_ids.len() >= max_items {
                break;
            }
            let req = im::PullFeedCardsRequest {
                feed_type: 1,
                pull_type: 1,
                cursor: 0,
                count: i32::try_from(max_items.saturating_sub(ordered_ids.len()).min(50))
                    .unwrap_or(20),
                parent_card_id: box_id,
                use_ms_cursor: true,
                pull_feed_type: 1,
                business_type: 1,
                with_message_entity: true,
            };
            if let Ok(resp_pkt) = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PULL_FEED_CARDS,
                req.encode_to_vec(),
                None,
            )
            .await
                && let Ok(resp) = im::PullFeedCardsResponse::decode(resp_pkt.payload.as_slice())
            {
                let mut ignored_nested_boxes = Vec::new();
                absorb_feed_cards_response(
                    &resp,
                    max_items,
                    &mut chats_by_id,
                    &mut ordered_ids,
                    &mut missing_metadata_ids,
                    &mut ignored_nested_boxes,
                    &mut embedded_messages,
                    &mut last_msg_by_chat,
                    &mut p2p_owner_by_chat,
                );
            }
        }

        // 步骤 3：对未内联携带会话实体的卡片，通过 PullChatsByIds（cmd=64）补全元数据。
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

        // 步骤 4：为线上默认返回空 name 的 P2P 单聊与自聊补齐可读展示名。
        self.resolve_p2p_chat_names(
            &mut out,
            &embedded_messages,
            &last_msg_by_chat,
            &p2p_owner_by_chat,
        )
        .await;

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
        let resp =
            im::PullChatsByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                LarkPortError::Upstream {
                    message: format!("解码 PullChatsByIdsResponse 失败：{err}"),
                    retryable: false,
                }
            })?;

        let mut out = Vec::with_capacity(resp.chats.len());
        for id in chat_ids {
            if let Some(chat) = resp.chats.get(id) {
                out.push(normalize_chat(chat));
            }
        }
        // 追加响应中存在但键名与请求顺序不完全一致的会话项。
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
        let resp =
            im::PullChattersByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                LarkPortError::Upstream {
                    message: format!("解码 PullChattersByIdsResponse 失败：{err}"),
                    retryable: false,
                }
            })?;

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
                "chat_id 不能为空".to_owned(),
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
                pull_type: 1, // CHAT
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
                    message: format!("解码 PullMessagesByPositionsResponse 失败：{err}"),
                    retryable: false,
                })?;

            for raw in resp.messages.values() {
                let mut norm = normalize_message_with_entities(
                    raw,
                    false,
                    false,
                    None,
                    None,
                    &self.credentials.user_id,
                );
                if norm.chat.chat_id.is_empty() {
                    norm.chat.chat_id = if !resp.channel_id.trim().is_empty() {
                        resp.channel_id.clone()
                    } else {
                        chat_id.to_owned()
                    };
                }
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
        let resp =
            im::PullMessagesByIdsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                LarkPortError::Upstream {
                    message: format!("解码 PullMessagesByIdsResponse 失败：{err}"),
                    retryable: false,
                }
            })?;

        let mut messages: Vec<NormalizedMessage> = resp
            .messages
            .values()
            .map(|raw| {
                normalize_message_with_entities(
                    raw,
                    false,
                    false,
                    None,
                    None,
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
        let (tag_name, entity_types): (&str, &[i32]) = match scope {
            SearchScope::Users => (
                "SPOTLIGHT_CHATTER",
                &[SEARCH_ENTITY_USER, SEARCH_ENTITY_BOT],
            ),
            SearchScope::Chats => ("SPOTLIGHT_CHAT", &[SEARCH_ENTITY_GROUP_CHAT]),
            SearchScope::Messages => ("SEARCH_MESSAGES", &[SEARCH_ENTITY_MESSAGE]),
            SearchScope::All => (
                "SPOTLIGHT",
                &[
                    SEARCH_ENTITY_USER,
                    SEARCH_ENTITY_BOT,
                    SEARCH_ENTITY_GROUP_CHAT,
                    SEARCH_ENTITY_MESSAGE,
                ],
            ),
        };

        let req = im::UniversalSearchRequest {
            header: Some(im::SearchCommonRequestHeader {
                search_session: Uuid::new_v4().to_string(),
                session_seq_id: 1,
                query: query.to_owned(),
                pagination_token: String::new(),
                search_context: Some(im::SearchContext {
                    tag_name: tag_name.to_owned(),
                    entity_items: entity_types
                        .iter()
                        .map(|&t| im::SearchEntityItem { entity_type: t })
                        .collect(),
                }),
                locale: self.credentials.region.default_locale().to_owned(),
                page_size: i32::try_from(limit.clamp(1, 50)).unwrap_or(20),
                clustering_type: 1,
            }),
        };

        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_UNIVERSAL_SEARCH,
            req.encode_to_vec(),
            None,
        )
        .await?;

        let resp =
            im::UniversalSearchResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                LarkPortError::Upstream {
                    message: format!("解码 UniversalSearchResponse 失败：{err}"),
                    retryable: false,
                }
            })?;

        Ok(parse_universal_search_response(
            &resp,
            &self.credentials.user_id,
        ))
    }

    async fn create_p2p_chat(&self, user_id: &str) -> Result<ChatDetail> {
        let uid = user_id.trim();
        if uid.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "user_id 不能为空".to_owned(),
            ));
        }
        let req = im::PutP2pChatsRequest {
            chatter_ids: vec![uid.to_owned()],
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PUT_P2P_CHATS,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp = im::PutP2pChatsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
            LarkPortError::Upstream {
                message: format!("解码 PutP2PChatsResponse 失败：{err}"),
                retryable: false,
            }
        })?;
        let chat = resp
            .chats
            .get(uid)
            .or_else(|| resp.chats.values().next())
            .ok_or_else(|| LarkPortError::Upstream {
                message: "PutP2PChatsResponse 缺少 chat 实体".to_owned(),
                retryable: false,
            })?;
        let mut detail = normalize_chat(chat);
        if uid == self.credentials.user_id {
            detail.summary.is_self_chat = true;
            if detail.summary.name.is_none()
                && let Some(name) = self
                    .credentials
                    .user_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                detail.summary.name = Some(name.to_owned());
            }
        } else if detail.summary.name.is_none()
            && let Ok(chatters) = self.pull_chatters_by_ids(&[uid.to_owned()]).await
            && let Some(name) = chatters
                .into_iter()
                .find_map(|c| c.name)
                .filter(|s| !s.trim().is_empty())
        {
            detail.summary.name = Some(name);
        }
        Ok(detail)
    }

    async fn send_message(
        &self,
        req: &SendMessageRequest,
        cid: &str,
        resolved_root_id: Option<&str>,
        resolved_parent_id: Option<&str>,
        is_thread_chat: bool,
    ) -> Result<SendMessageResponse> {
        // 发送前执行账号级限流并施加随机发送抖动。
        self.rate_limiter.acquire().await;

        let is_reply_in_thread = is_thread_chat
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
            is_thread_chat,
            is_reply_in_thread,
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
                message: format!("解码 PutMessageResponse 失败：{err}"),
                retryable: false,
            }
        })?;

        let (msg_id, resp_cid, sent_at) = match resp.message {
            Some(m) => {
                let ts = raw_message_created_ts(&m);
                let c = if m.cid.trim().is_empty() {
                    cid.to_owned()
                } else {
                    m.cid
                };
                (m.id, c, ts_to_utc(ts))
            }
            None => (String::new(), cid.to_owned(), Utc::now()),
        };

        if msg_id.is_empty() {
            return Err(LarkPortError::Upstream {
                message: "PutMessageResponse 未返回消息 ID".to_owned(),
                retryable: false,
            });
        }

        Ok(SendMessageResponse {
            msg_id,
            cid: resp_cid,
            sent_at,
        })
    }

    async fn recall_message(&self, msg_id: &str) -> Result<()> {
        if msg_id.trim().is_empty() {
            return Err(LarkPortError::InvalidArgument("msg_id 不能为空".to_owned()));
        }
        let req = im::DeleteMessageRequest {
            id: msg_id.trim().to_owned(),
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
                "msg_id 与 reaction 均不能为空".to_owned(),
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
                "msg_id 与 reaction 均不能为空".to_owned(),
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
        let target_chat = to_chat_id.trim();
        if msg_ids.is_empty() || target_chat.is_empty() {
            return Err(LarkPortError::InvalidArgument(
                "msg_ids 与 to_chat_id 均不能为空".to_owned(),
            ));
        }

        if merge {
            self.rate_limiter.acquire().await;
            let mut cids = HashMap::new();
            cids.insert(target_chat.to_owned(), Uuid::new_v4().to_string());
            let req = im::PutMergeForwardMessageRequest {
                message_ids: msg_ids.to_vec(),
                to_chat_ids: vec![target_chat.to_owned()],
                cids,
                locale: self.credentials.region.default_locale().to_owned(),
                forward_type: 1, // MESSAGE
            };
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PUT_MERGE_FORWARD_MESSAGE,
                req.encode_to_vec(),
                None,
            )
            .await?;
            let resp = im::PutMergeForwardMessageResponse::decode(resp_pkt.payload.as_slice())
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("解码 PutMergeForwardMessageResponse 失败：{err}"),
                    retryable: false,
                })?;
            let out_ids = extract_forwarded_ids(&resp.messages);
            return Ok(ForwardResponse {
                msg_ids: out_ids,
                sent_at: Utc::now(),
            });
        }

        // 逐条转发（cmd=51 PutTransmitMessageRequest 每次接收单条 message_id）
        let mut all_out_ids = Vec::with_capacity(msg_ids.len());
        for mid in msg_ids {
            self.rate_limiter.acquire().await;
            let mut cids = HashMap::new();
            cids.insert(target_chat.to_owned(), Uuid::new_v4().to_string());
            let req = im::PutTransmitMessageRequest {
                chat_ids: vec![target_chat.to_owned()],
                message_id: mid.clone(),
                cids,
                version: 1,
            };
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PUT_TRANSMIT_MESSAGE,
                req.encode_to_vec(),
                None,
            )
            .await?;
            let resp = im::PutTransmitMessageResponse::decode(resp_pkt.payload.as_slice())
                .map_err(|err| LarkPortError::Upstream {
                    message: format!("解码 PutTransmitMessageResponse 失败：{err}"),
                    retryable: false,
                })?;
            all_out_ids.extend(extract_forwarded_ids(&resp.messages));
        }

        Ok(ForwardResponse {
            msg_ids: all_out_ids,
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
                "chat_id 不能为空".to_owned(),
            ));
        }
        let req = im::PutReadMessagesRequest {
            chat_id: chat_id.trim().to_owned(),
            message_ids: msg_ids.to_vec(),
            max_position: max_position
                .and_then(|p| i32::try_from(p).ok())
                .unwrap_or(-1),
            thread_id: String::new(),
            thread_max_position: 0,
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

    async fn pull_contacts(&self, limit: usize) -> Result<ContactsResponse> {
        let max_items = limit.clamp(1, 2000);
        let mut cursor: i64 = 0;
        let mut has_more = false;
        let mut seen_ids = HashSet::new();
        let mut contacts = Vec::new();

        for _page in 0..50 {
            let remaining = max_items.saturating_sub(contacts.len());
            if remaining == 0 {
                break;
            }
            let req = im::PullContactsRequest {
                count: i32::try_from(remaining.min(100)).unwrap_or(100),
                cursor,
                in_chat_id: String::new(),
            };
            let resp_pkt = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PULL_CONTACTS,
                req.encode_to_vec(),
                None,
            )
            .await?;
            let resp =
                im::PullContactsResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                    LarkPortError::Upstream {
                        message: format!("解码 PullContactsResponse 失败：{err}"),
                        retryable: false,
                    }
                })?;

            let mut next_cursor = cursor;
            for item in &resp.contacts {
                if item.id > 0 {
                    next_cursor = item.id;
                }
                if item.is_deleted {
                    continue;
                }
                let Some(chatter) = item.chatter.as_ref() else {
                    continue;
                };
                if chatter.id.trim().is_empty() || !seen_ids.insert(chatter.id.clone()) {
                    continue;
                }
                contacts.push(normalize_contact_chatter(chatter));
                if contacts.len() >= max_items {
                    break;
                }
            }

            has_more = resp.has_more;
            if !has_more || resp.contacts.is_empty() || next_cursor == cursor {
                break;
            }
            cursor = next_cursor;
        }

        Ok(ContactsResponse { contacts, has_more })
    }

    async fn pull_user_profile(&self, user_id: &str) -> Result<UserProfileDetail> {
        let uid = user_id.trim();
        let target_user_id = uid.parse::<i64>().map_err(|_| {
            LarkPortError::InvalidArgument(format!("无效的 user_id '{uid}'：须为数字 ID"))
        })?;
        let req = im::PullUserProfileRequest {
            target_user_id,
            contact_token: String::new(),
            is_self: uid == self.credentials.user_id,
        };
        let resp_pkt = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PULL_USER_PROFILE,
            req.encode_to_vec(),
            None,
        )
        .await?;
        let resp =
            im::PullUserProfileResponse::decode(resp_pkt.payload.as_slice()).map_err(|err| {
                LarkPortError::Upstream {
                    message: format!("解码 PullUserProfileResponse 失败：{err}"),
                    retryable: false,
                }
            })?;
        Ok(normalize_user_profile(uid, &resp))
    }

    async fn set_user_alias(
        &self,
        user_id: &str,
        alias: &str,
        memo_text: Option<&str>,
        contact_token: Option<&str>,
    ) -> Result<()> {
        let uid = user_id.trim();
        let target_id = uid.parse::<i64>().map_err(|_| {
            LarkPortError::InvalidArgument(format!("无效的 user_id '{uid}'：须为数字 ID"))
        })?;

        if let Some(memo) = memo_text {
            let req = im::PatchUserMemoRequest {
                target_user_id: uid.to_owned(),
                alias: Some(alias.to_owned()),
                memo_text: Some(memo.to_owned()),
                memo_picture_key: String::new(),
                memo_text_v2: None,
                memo_picture_key_v2: Vec::new(),
            };
            let _ = call_gateway_packet(
                &self.http_gateway,
                &self.endpoints,
                &self.credentials,
                &self.account_id,
                CMD_PATCH_USER_MEMO,
                req.encode_to_vec(),
                None,
            )
            .await?;
            return Ok(());
        }

        let req = im::PutUserAliasRequest {
            target_id,
            name: Some(alias.to_owned()),
            target_token: contact_token.unwrap_or_default().trim().to_owned(),
        };
        let _ = call_gateway_packet(
            &self.http_gateway,
            &self.endpoints,
            &self.credentials,
            &self.account_id,
            CMD_PUT_USER_ALIAS,
            req.encode_to_vec(),
            None,
        )
        .await?;
        Ok(())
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

#[allow(clippy::too_many_arguments)]
fn absorb_feed_cards_response(
    resp: &im::PullFeedCardsResponse,
    max_items: usize,
    chats_by_id: &mut HashMap<String, ChatDetail>,
    ordered_ids: &mut Vec<String>,
    missing_metadata_ids: &mut Vec<String>,
    folded_box_ids: &mut Vec<i64>,
    embedded_messages: &mut HashMap<String, im::Message>,
    last_msg_by_chat: &mut HashMap<String, String>,
    p2p_owner_by_chat: &mut HashMap<String, String>,
) {
    for (mid, msg) in &resp.messages {
        embedded_messages.insert(mid.clone(), msg.clone());
    }

    for card in &resp.cards {
        let card_id = card.id.trim();
        if card_id.is_empty() {
            continue;
        }
        if card.entity_type == FEED_CARD_TYPE_BOX {
            if let Ok(bid) = card_id.parse::<i64>()
                && bid > 0
                && !folded_box_ids.contains(&bid)
            {
                folded_box_ids.push(bid);
            }
            continue;
        }

        let is_chat_card = matches!(
            card.entity_type,
            0 | FEED_CARD_TYPE_CHAT | FEED_CARD_TYPE_THREAD | FEED_CARD_TYPE_TOPIC
        ) || resp.chats.contains_key(card_id);
        if !is_chat_card {
            continue;
        }

        let card_ts = if card.update_time_ms > 0 {
            card.update_time_ms
        } else if card.update_time > 0 {
            card.update_time
        } else if card.rank_time_ms > 0 {
            card.rank_time_ms
        } else {
            card.rank_time
        };

        let detail = if let Some(raw_chat) = resp.chats.get(card_id) {
            if !raw_chat.last_message_id.trim().is_empty() {
                last_msg_by_chat.insert(card_id.to_owned(), raw_chat.last_message_id.clone());
            }
            if raw_chat.chat_type == im::ChatType::P2p as i32
                && !raw_chat.owner_id.trim().is_empty()
            {
                p2p_owner_by_chat.insert(card_id.to_owned(), raw_chat.owner_id.trim().to_owned());
            }
            normalize_chat(raw_chat)
        } else {
            missing_metadata_ids.push(card_id.to_owned());
            let is_thread = matches!(
                card.entity_type,
                FEED_CARD_TYPE_THREAD | FEED_CARD_TYPE_TOPIC
            );
            ChatDetail {
                summary: ChatSummary {
                    chat_id: card_id.to_owned(),
                    chat_type: if is_thread {
                        ChatType::TopicGroup
                    } else {
                        ChatType::Unknown
                    },
                    is_thread_chat: is_thread,
                    is_self_chat: false,
                    name: None,
                },
                last_position: 0,
                updated_at: ts_to_utc(card_ts),
            }
        };

        if !chats_by_id.contains_key(card_id) {
            ordered_ids.push(card_id.to_owned());
        }
        chats_by_id.insert(card_id.to_owned(), detail);
        if ordered_ids.len() >= max_items {
            break;
        }
    }

    // 兜底：若响应仅返回 chats 映射而 cards 为空，也吸收其中的会话实体。
    if resp.cards.is_empty() {
        let mut keys: Vec<&String> = resp.chats.keys().collect();
        keys.sort();
        for cid in keys {
            if ordered_ids.len() >= max_items {
                break;
            }
            if let Some(raw_chat) = resp.chats.get(cid) {
                if !raw_chat.last_message_id.trim().is_empty() {
                    last_msg_by_chat.insert(cid.clone(), raw_chat.last_message_id.clone());
                }
                if raw_chat.chat_type == im::ChatType::P2p as i32
                    && !raw_chat.owner_id.trim().is_empty()
                {
                    p2p_owner_by_chat.insert(cid.clone(), raw_chat.owner_id.trim().to_owned());
                }
                if !chats_by_id.contains_key(cid) {
                    ordered_ids.push(cid.clone());
                }
                chats_by_id.insert(cid.clone(), normalize_chat(raw_chat));
            }
        }
    }
}

fn parse_universal_search_response(
    resp: &im::UniversalSearchResponse,
    self_user_id: &str,
) -> SearchResponse {
    let mut users = Vec::new();
    let mut chats = Vec::new();
    let mut messages = Vec::new();

    for item in &resp.results {
        let id = item.id.trim();
        if id.is_empty() {
            continue;
        }
        let title = strip_search_highlights(&item.title_highlighted);
        let summary = strip_search_highlights(&item.summary_highlighted);

        match item.entity_type {
            SEARCH_ENTITY_USER | SEARCH_ENTITY_BOT => {
                let chatter_type = if item.entity_type == SEARCH_ENTITY_BOT {
                    ChatterType::Bot
                } else {
                    ChatterType::User
                };
                users.push(SearchUserHit {
                    user_id: id.to_owned(),
                    name: title,
                    chatter_type,
                });
            }
            SEARCH_ENTITY_GROUP_CHAT => {
                let gm = item
                    .result_meta
                    .as_ref()
                    .and_then(|m| m.group_chat_meta.as_ref());
                let is_thread_chat = gm.is_some_and(|g| {
                    matches!(
                        im::ChatMode::try_from(g.mode).ok(),
                        Some(im::ChatMode::Thread | im::ChatMode::ThreadV2)
                    )
                });
                let ts = gm.map_or(0, |g| g.last_message_time);
                chats.push(ChatDetail {
                    summary: ChatSummary {
                        chat_id: id.to_owned(),
                        chat_type: if is_thread_chat {
                            ChatType::TopicGroup
                        } else {
                            ChatType::Group
                        },
                        is_thread_chat,
                        is_self_chat: false,
                        name: (!title.is_empty()).then_some(title),
                    },
                    last_position: 0,
                    updated_at: ts_to_utc(ts),
                });
            }
            SEARCH_ENTITY_MESSAGE => {
                let mm = item
                    .result_meta
                    .as_ref()
                    .and_then(|m| m.message_meta.as_ref());
                let chat_id = mm.map(|m| m.chat_id.clone()).unwrap_or_default();
                let from_id = mm.map(|m| m.from_id.clone()).unwrap_or_default();
                let pos = mm.and_then(|m| (m.position > 0).then(|| i64::from(m.position)));
                let ts = mm.map_or(0, |m| {
                    if m.create_time > 0 {
                        m.create_time
                    } else {
                        m.update_time
                    }
                });
                let msg_type = mm
                    .map(|m| map_message_type(m.message_type))
                    .unwrap_or(MessageType::Text);
                let is_self = !self_user_id.is_empty() && from_id == self_user_id;

                messages.push(NormalizedMessage {
                    updated_at: None,
                    msg_id: id.to_owned(),
                    position: pos,
                    created_at: ts_to_utc(ts),
                    msg_type,
                    chat: ChatSummary {
                        chat_id,
                        chat_type: ChatType::Unknown,
                        is_thread_chat: false,
                        is_self_chat: false,
                        name: (!title.is_empty()).then_some(title),
                    },
                    sender: SenderSummary {
                        user_id: from_id,
                        name: None,
                        chatter_type: ChatterType::Unknown,
                        is_self,
                    },
                    flags: MessageFlags::default(),
                    thread: ThreadInfo::default(),
                    content: MessageContent {
                        text: summary,
                        ..Default::default()
                    },
                });
            }
            _ => {}
        }
    }

    SearchResponse {
        users,
        chats,
        messages,
    }
}

/// 去除飞书搜索高亮标签 `<h>` / `</h>`。
pub(crate) fn strip_search_highlights(raw: &str) -> String {
    raw.replace("<h>", "").replace("</h>", "").trim().to_owned()
}

fn extract_forwarded_ids(map: &HashMap<String, im::Message>) -> Vec<String> {
    let mut ids: Vec<String> = map
        .iter()
        .map(|(k, msg)| {
            if !msg.id.trim().is_empty() {
                msg.id.clone()
            } else {
                k.clone()
            }
        })
        .filter(|id| !id.trim().is_empty())
        .collect();
    ids.sort();
    ids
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
