use larkport_types::{
    ChatDetail, ChatSummary, ChatType, ChatterInfo, ChatterType, MessageContent, MessageFlags,
    NormalizedMessage, SenderSummary, ThreadInfo, ThreadScope,
};
use tracing::warn;

use crate::content::{decode_message_content_with_self, map_chatter_type, map_message_type, timestamp_to_utc};
use crate::im;

/// Normalizes a raw protobuf [`im::Message`] into a canonical [`NormalizedMessage`].
#[must_use]
pub fn normalize_message(
    raw: &im::Message,
    at_me: bool,
    is_thread_chat: bool,
    self_user_id: &str,
) -> NormalizedMessage {
    normalize_message_with_entities(raw, at_me, is_thread_chat, None, None, self_user_id)
}

/// Normalizes a raw protobuf [`im::Message`] while optionally enriching `chat` and `sender`
/// from sidecar entity maps included in push/pull responses.
#[must_use]
pub fn normalize_message_with_entities(
    raw: &im::Message,
    at_me: bool,
    is_thread_chat_hint: bool,
    chat_entity: Option<&im::Chat>,
    sender_entity: Option<&im::Chatter>,
    self_user_id: &str,
) -> NormalizedMessage {
    let (msg_type, content) =
        match decode_message_content_with_self(raw.message_type, &raw.content, self_user_id) {
            Ok(decoded) => decoded,
            Err(err) => {
                warn!(
                    msg_id = %raw.id,
                    raw_msg_type = raw.message_type,
                    error = %err,
                    "failed to decode raw Feishu message content; using fallback summary"
                );
                (
                    map_message_type(raw.message_type),
                    MessageContent {
                        text: format!("[消息解码失败: type={}]", raw.message_type),
                        ..Default::default()
                    },
                )
            }
        };

    let is_thread_chat = chat_entity
        .map(|c| c.is_thread_chat || c.chat_type == im::ChatType::TopicGroup as i32)
        .unwrap_or(is_thread_chat_hint);

    let chat = if let Some(c) = chat_entity {
        let mut summary = normalize_chat(c).summary;
        if summary.chat_id.is_empty() {
            summary.chat_id = raw.chat_id.clone();
        }
        summary
    } else {
        ChatSummary {
            chat_id: raw.chat_id.clone(),
            chat_type: if is_thread_chat {
                ChatType::TopicGroup
            } else {
                ChatType::Unknown
            },
            is_thread_chat,
            is_self_chat: false,
            name: None,
        }
    };

    let sender = SenderSummary {
        user_id: raw.from_id.clone(),
        name: sender_entity.and_then(|s| non_empty(&s.name)),
        chatter_type: sender_entity
            .map(|s| map_chatter_type(s.chatter_type))
            .unwrap_or(ChatterType::Unknown),
        is_self: !self_user_id.is_empty() && raw.from_id == self_user_id,
    };

    let at_me_computed = at_me
        || raw.is_at_all
        || (!self_user_id.is_empty()
            && (raw.at_out_chatter_ids.iter().any(|id| id == self_user_id)
                || content.mentions.iter().any(|m| m.is_me)));

    let root_id = non_empty(&raw.root_id);
    let parent_id = non_empty(&raw.parent_id);
    let thread_id = non_empty(&raw.thread_id);

    let (scope, reply_anchor) = if is_thread_chat {
        let anchor = root_id
            .clone()
            .or_else(|| thread_id.clone())
            .or_else(|| non_empty(&raw.id));
        (ThreadScope::Topic, anchor)
    } else if root_id.is_some() || thread_id.is_some() {
        let anchor = root_id.clone().or_else(|| thread_id.clone());
        (ThreadScope::Topic, anchor)
    } else {
        (ThreadScope::Chat, None)
    };

    NormalizedMessage {
        msg_id: raw.id.clone(),
        position: if raw.position > 0 {
            Some(i64::from(raw.position))
        } else {
            None
        },
        created_at: timestamp_to_utc(raw.create_time),
        msg_type,
        chat,
        sender,
        flags: MessageFlags {
            at_me: at_me_computed,
            sent_by_larkport: false,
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

/// Converts a protobuf [`im::Chat`] into a [`ChatDetail`].
#[must_use]
pub fn normalize_chat(raw: &im::Chat) -> ChatDetail {
    let chat_type = match im::ChatType::try_from(raw.chat_type).ok() {
        Some(im::ChatType::P2p) => ChatType::P2p,
        Some(im::ChatType::Group) => ChatType::Group,
        Some(im::ChatType::TopicGroup) => ChatType::TopicGroup,
        _ => ChatType::Unknown,
    };
    let is_thread_chat = raw.is_thread_chat || matches!(chat_type, ChatType::TopicGroup);
    ChatDetail {
        summary: ChatSummary {
            chat_id: raw.id.clone(),
            chat_type,
            is_thread_chat,
            is_self_chat: raw.is_self_chat,
            name: non_empty(&raw.name),
        },
        last_position: i64::from(raw.last_message_position.max(0)),
        updated_at: timestamp_to_utc(raw.update_time),
    }
}

/// Converts a protobuf [`im::Chatter`] into a [`ChatterInfo`].
#[must_use]
pub fn normalize_chatter(raw: &im::Chatter) -> ChatterInfo {
    ChatterInfo {
        chatter_id: raw.id.clone(),
        name: non_empty(&raw.name),
        chatter_type: map_chatter_type(raw.chatter_type),
    }
}

fn non_empty(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}
