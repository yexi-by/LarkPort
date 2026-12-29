use std::collections::BTreeMap;

use larkport_types::{
    ChatDetail, ChatSummary, ChatType, ChatterInfo, ChatterType, ContactDetail, MessageContent,
    MessageFlags, NormalizedMessage, SenderSummary, ThreadInfo, ThreadScope, UserProfileDetail,
};
use tracing::warn;

use crate::content::{
    decode_message_content_full, map_chatter_type, map_message_type, timestamp_to_utc,
};
use crate::im;

/// 提取原始消息所属会话 ID（优先 `chat_id`，为空时回退至线上常用的 `channel_id`）。
#[must_use]
pub fn raw_message_chat_id(raw: &im::Message) -> &str {
    if !raw.chat_id.trim().is_empty() {
        raw.chat_id.trim()
    } else {
        raw.channel_id.trim()
    }
}

/// 判断原始消息是否已被撤回或删除。
#[must_use]
pub const fn is_raw_message_recalled(raw: &im::Message) -> bool {
    raw.is_removed || raw.is_no_trace_removed || raw.status == im::MessageStatus::Deleted as i32
}

/// 提取原始消息的创建时间（优先毫秒字段 `create_time_ms`）。
#[must_use]
pub const fn raw_message_created_ts(raw: &im::Message) -> i64 {
    if raw.create_time_ms > 0 {
        raw.create_time_ms
    } else {
        raw.create_time
    }
}

/// 提取原始消息的更新时间（优先毫秒字段 `update_time_ms`）。
#[must_use]
pub const fn raw_message_updated_ts(raw: &im::Message) -> i64 {
    if raw.update_time_ms > 0 {
        raw.update_time_ms
    } else {
        raw.update_time
    }
}

/// 将原始 Protobuf [`im::Message`] 规范化为标准 [`NormalizedMessage`]。
#[must_use]
pub fn normalize_message(
    raw: &im::Message,
    at_me: bool,
    is_thread_chat: bool,
    self_user_id: &str,
) -> NormalizedMessage {
    normalize_message_with_entities(raw, at_me, is_thread_chat, None, None, self_user_id)
}

/// 将原始 Protobuf [`im::Message`] 规范化为标准消息，
/// 并可选地使用推送或拉取响应附带的实体映射补全 `chat` 与 `sender` 信息。
#[must_use]
pub fn normalize_message_with_entities(
    raw: &im::Message,
    at_me: bool,
    is_thread_chat_hint: bool,
    chat_entity: Option<&im::Chat>,
    sender_entity: Option<&im::Chatter>,
    self_user_id: &str,
) -> NormalizedMessage {
    let recalled = is_raw_message_recalled(raw);
    let (msg_type, content) = if recalled {
        (
            map_message_type(raw.message_type),
            MessageContent::recalled(),
        )
    } else {
        match decode_message_content_full(
            raw.message_type,
            &raw.content,
            self_user_id,
            raw.is_encrypted,
        ) {
            Ok(decoded) => decoded,
            Err(err) => {
                warn!(
                    msg_id = %raw.id,
                    raw_msg_type = raw.message_type,
                    error = %err,
                    "解码飞书原始消息内容失败，将使用降级摘要"
                );
                (
                    map_message_type(raw.message_type),
                    MessageContent {
                        text: format!("[消息解码失败: type={}]", raw.message_type),
                        ..Default::default()
                    },
                )
            }
        }
    };

    let resolved_chat_id = raw_message_chat_id(raw).to_owned();
    let is_thread_chat = chat_entity
        .map(chat_is_thread_mode)
        .unwrap_or(is_thread_chat_hint);

    let chat = if let Some(c) = chat_entity {
        let mut summary = normalize_chat(c).summary;
        if summary.chat_id.is_empty() {
            summary.chat_id = resolved_chat_id;
        }
        summary
    } else {
        let raw_ct = match im::ChatType::try_from(raw.chat_type).ok() {
            Some(im::ChatType::P2p) => ChatType::P2p,
            Some(im::ChatType::Group) => ChatType::Group,
            Some(im::ChatType::TopicGroup) => ChatType::TopicGroup,
            _ if is_thread_chat => ChatType::TopicGroup,
            _ => ChatType::Unknown,
        };
        ChatSummary {
            chat_id: resolved_chat_id,
            chat_type: raw_ct,
            is_thread_chat,
            is_self_chat: false,
            name: None,
        }
    };

    let sender = SenderSummary {
        user_id: raw.from_id.clone(),
        name: sender_entity.and_then(chatter_display_name),
        chatter_type: sender_entity
            .map(|s| map_chatter_type(s.chatter_type))
            .unwrap_or_else(|| match raw.from_type {
                1 => ChatterType::User,
                2 => ChatterType::Bot,
                _ => ChatterType::Unknown,
            }),
        is_self: !self_user_id.is_empty() && raw.from_id == self_user_id,
    };

    let self_uid_i64 = self_user_id.trim().parse::<i64>().ok();
    let at_me_computed = at_me
        || content
            .mentions
            .iter()
            .any(|m| m.is_me || m.user_id.eq_ignore_ascii_case("all"))
        || (!self_user_id.is_empty()
            && (raw.at_out_chatter_ids.iter().any(|id| id == self_user_id)
                || self_uid_i64.is_some_and(|uid| raw.at_user_id_list.contains(&uid))));

    let root_id = non_empty(&raw.root_id);
    let parent_id = non_empty(&raw.parent_id);
    let thread_id = non_empty(&raw.thread_id);
    let distinct_thread_id = thread_id
        .as_deref()
        .filter(|t| *t != raw.id.trim())
        .map(str::to_owned);

    // 飞书线上会给每条普通消息写入 `thread_id == msg.id`，且普通会话的主时间线引用回复携带
    // `position > 0` 与 `root_id`/`parent_id`；真正的子话题回复位于话题群（`is_thread_chat`）
    // 或在普通会话中 `position <= 0`（不占主时间线位置）并挂载在某个根话题下。
    let (scope, reply_anchor) = if is_thread_chat {
        let anchor = root_id
            .clone()
            .or_else(|| distinct_thread_id.clone())
            .or_else(|| thread_id.clone())
            .or_else(|| non_empty(&raw.id));
        (ThreadScope::Topic, anchor)
    } else if raw.position <= 0
        && (root_id.is_some() || raw.thread_position > 0 || distinct_thread_id.is_some())
    {
        let anchor = root_id.clone().or(distinct_thread_id).or(thread_id);
        (ThreadScope::Topic, anchor)
    } else {
        (ThreadScope::Chat, None)
    };

    NormalizedMessage {
        cid: non_empty(&raw.cid),
        msg_id: raw.id.clone(),
        position: if raw.position > 0 {
            Some(i64::from(raw.position))
        } else {
            None
        },
        created_at: timestamp_to_utc(raw_message_created_ts(raw)),
        updated_at: (raw_message_updated_ts(raw) > 0)
            .then(|| timestamp_to_utc(raw_message_updated_ts(raw))),
        msg_type,
        chat,
        sender,
        flags: MessageFlags {
            at_me: !recalled && at_me_computed,
            sent_by_larkport: false,
            recalled,
        },
        thread: ThreadInfo {
            scope,
            reply_anchor,
            root_id,
            parent_id,
        },
        content,
    }
}

/// 将 Protobuf [`im::Chat`] 转换为 [`ChatDetail`]。
#[must_use]
pub fn normalize_chat(raw: &im::Chat) -> ChatDetail {
    let chat_type = match im::ChatType::try_from(raw.chat_type).ok() {
        Some(im::ChatType::P2p) => ChatType::P2p,
        Some(im::ChatType::Group) => ChatType::Group,
        Some(im::ChatType::TopicGroup) => ChatType::TopicGroup,
        _ => ChatType::Unknown,
    };
    let is_thread_chat = chat_is_thread_mode(raw);
    let is_self_chat = matches!(chat_type, ChatType::P2p) && raw.member_count == 1;
    let last_position = i64::from(
        raw.last_message_position
            .max(raw.last_visible_message_position)
            .max(0),
    );
    let update_ts = if raw.update_time_ms > 0 {
        raw.update_time_ms
    } else {
        raw.update_time
    };
    ChatDetail {
        summary: ChatSummary {
            chat_id: raw.id.clone(),
            chat_type,
            is_thread_chat,
            is_self_chat,
            name: non_empty(&raw.name),
        },
        last_position,
        updated_at: timestamp_to_utc(update_ts),
    }
}

/// 将 Protobuf [`im::Chatter`] 转换为 [`ChatterInfo`]。
#[must_use]
pub fn normalize_chatter(raw: &im::Chatter) -> ChatterInfo {
    ChatterInfo {
        chatter_id: raw.id.clone(),
        name: chatter_display_name(raw),
        chatter_type: map_chatter_type(raw.chatter_type),
    }
}

/// 将 Protobuf [`im::Chatter`] 转换为完整联系人摘要 [`ContactDetail`]。
#[must_use]
pub fn normalize_contact_chatter(raw: &im::Chatter) -> ContactDetail {
    let email = non_empty(&raw.email).or_else(|| non_empty(&raw.enterprise_email));
    ContactDetail {
        user_id: raw.id.clone(),
        chatter_type: map_chatter_type(raw.chatter_type),
        name: non_empty(&raw.name),
        en_name: non_empty(&raw.en_us_name),
        alias: non_empty(&raw.alias),
        another_name: non_empty(&raw.another_name),
        description: non_empty(&raw.description),
        email,
        tenant_id: non_empty(&raw.tenant_id),
    }
}

/// 将 Protobuf [`im::PullUserProfileResponse`] 转换为 [`UserProfileDetail`]。
#[must_use]
pub fn normalize_user_profile(
    fallback_user_id: &str,
    raw: &im::PullUserProfileResponse,
) -> UserProfileDetail {
    let user_id = if raw.target_user_id > 0 {
        raw.target_user_id.to_string()
    } else {
        fallback_user_id.trim().to_owned()
    };
    let tenant_name = non_empty(&raw.tenant_name).or_else(|| {
        raw.tenant_i18n_name
            .as_ref()
            .and_then(|v| non_empty(&v.default_val))
    });
    let city = non_empty(&raw.city).or_else(|| {
        raw.city_i18n_name
            .as_ref()
            .and_then(|v| non_empty(&v.default_val))
    });
    let international_name: BTreeMap<String, String> = raw
        .i18n_info
        .as_ref()
        .map(|info| {
            info.international_name
                .iter()
                .filter_map(|(k, v)| non_empty(v).map(|val| (k.clone(), val)))
                .collect()
        })
        .unwrap_or_default();
    let custom_fields: BTreeMap<String, String> = raw
        .custom_fields
        .iter()
        .filter_map(|(k, v)| non_empty(v).map(|val| (k.clone(), val)))
        .collect();

    UserProfileDetail {
        user_id,
        name: non_empty(&raw.name),
        en_name: non_empty(&raw.en_name),
        alias: non_empty(&raw.alias),
        department_name: non_empty(&raw.department_name),
        tenant_id: non_empty(&raw.tenant_id),
        tenant_name,
        description: non_empty(&raw.description),
        email: non_empty(&raw.email),
        city,
        employee_id: non_empty(&raw.employee_id),
        is_friend: raw.is_friend,
        is_resigned: raw.is_resigned,
        contact_token: non_empty(&raw.contact_token),
        international_name,
        custom_fields,
    }
}

fn chat_is_thread_mode(raw: &im::Chat) -> bool {
    raw.chat_type == im::ChatType::TopicGroup as i32
        || matches!(
            im::ChatMode::try_from(raw.chat_mode).ok(),
            Some(im::ChatMode::Thread | im::ChatMode::ThreadV2)
        )
}

fn chatter_display_name(raw: &im::Chatter) -> Option<String> {
    non_empty(&raw.name)
        .or_else(|| non_empty(&raw.alias))
        .or_else(|| non_empty(&raw.another_name))
        .or_else(|| non_empty(&raw.en_us_name))
}

fn non_empty(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}
