use chrono::{DateTime, Utc};
use larkport_types::{
    Attachment, AttachmentKind, CardSummary, ChatterType, LarkPortError, MergeForwardItem,
    MergeForwardSummary, MessageContent, MessageType, Result, SenderSummary,
};
use prost::Message as _;

use crate::im;
use crate::richtext::decode_rich_text_with_self;

const MAX_MERGE_FORWARD_DEPTH: usize = 8;

/// Wire helper supporting Image v1 (`ImageSet`), Image v2 (`image_v2`), and encrypted images.
#[derive(Clone, PartialEq, prost::Message)]
struct RawImageSet {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(message, optional, tag = "2")]
    origin: Option<im::ImageMeta>,
    #[prost(message, optional, tag = "3")]
    thumbnail: Option<im::ImageMeta>,
    #[prost(message, optional, tag = "4")]
    middle: Option<im::ImageMeta>,
    #[prost(bytes = "vec", tag = "5")]
    crypto: Vec<u8>,
    #[prost(bool, tag = "6")]
    encrypted: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawImageContent {
    #[prost(message, optional, tag = "1")]
    image: Option<RawImageSet>,
    #[prost(message, optional, tag = "2")]
    image_v2: Option<RawImageSet>,
    #[prost(bool, tag = "3")]
    encrypted: bool,
    #[prost(bytes = "vec", tag = "4")]
    crypto: Vec<u8>,
    #[prost(string, tag = "5")]
    key: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawSystemContent {
    #[prost(string, tag = "1")]
    template: String,
    #[prost(map = "string, string", tag = "2")]
    values: std::collections::HashMap<String, String>,
    #[prost(string, tag = "3")]
    text: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawEmailContent {
    #[prost(string, tag = "1")]
    subject: String,
    #[prost(string, tag = "2")]
    from: String,
    #[prost(string, tag = "3")]
    snippet: String,
    #[prost(string, tag = "4")]
    body: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawShareGroupChatContent {
    #[prost(string, tag = "1")]
    chat_id: String,
    #[prost(string, tag = "2")]
    chat_name: String,
    #[prost(string, tag = "3")]
    description: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawShareUserCardContent {
    #[prost(string, tag = "1")]
    user_id: String,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, tag = "3")]
    department: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawCalendarContent {
    #[prost(string, tag = "1")]
    summary: String,
    #[prost(int64, tag = "2")]
    start_time: i64,
    #[prost(int64, tag = "3")]
    end_time: i64,
    #[prost(string, tag = "4")]
    location: String,
    #[prost(string, tag = "5")]
    event_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawHongbaoContent {
    #[prost(string, tag = "1")]
    subject: String,
    #[prost(string, tag = "2")]
    id: String,
    #[prost(int32, tag = "3")]
    hongbao_type: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawVideoChatContent {
    #[prost(string, tag = "1")]
    topic: String,
    #[prost(string, tag = "2")]
    meeting_id: String,
    #[prost(string, tag = "3")]
    meeting_no: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RawLocationContent {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    description: String,
    #[prost(double, tag = "3")]
    latitude: f64,
    #[prost(double, tag = "4")]
    longitude: f64,
}

/// Maps a Feishu / `im::MessageType` wire integer to a normalized [`MessageType`].
#[must_use]
pub fn map_message_type(msg_type: i32) -> MessageType {
    match msg_type {
        2 => MessageType::Post,
        3 => MessageType::File,
        4 => MessageType::Text,
        5 => MessageType::Image,
        6 => MessageType::System,
        7 => MessageType::Audio,
        9 => MessageType::ShareChat,
        10 => MessageType::Sticker,
        11 => MessageType::MergeForward,
        14 => MessageType::Card,
        15 => MessageType::Media,
        19 | 20 => MessageType::Location,
        21 | 23 => MessageType::ShareUser,
        _ => MessageType::Unknown,
    }
}

/// Decodes raw Feishu message content bytes for `msg_type` into normalized [`MessageContent`].
///
/// Covers Text(4), Post(2), Image(5, v1+v2+encrypted), File(3), Media(15), Audio(7),
/// Sticker(10), Card(14), MergeForward(11, recursive), Location(19/20), System(6),
/// ShareUserCard(21/23), ShareGroupChat(9), Calendar(12/16), VideoChat(18/19),
/// Email(8), and Hongbao(17).
pub fn decode_message_content(msg_type: i32, content_bytes: &[u8]) -> Result<MessageContent> {
    decode_message_content_inner(msg_type, content_bytes, "", 0)
}

/// Variant of [`decode_message_content`] aware of `self_user_id` for `Mention::is_me`.
pub fn decode_message_content_with_self(
    msg_type: i32,
    content_bytes: &[u8],
    self_user_id: &str,
) -> Result<(MessageType, MessageContent)> {
    let mut normalized_type = map_message_type(msg_type);
    // Disambiguate wire ID 19 (Location in im_core vs VideoChat in alternate Feishu mapping).
    if msg_type == 19 && looks_like_video_chat(content_bytes) {
        normalized_type = MessageType::Unknown;
    }
    let content = decode_message_content_inner(msg_type, content_bytes, self_user_id, 0)?;
    Ok((normalized_type, content))
}

fn decode_message_content_inner(
    msg_type: i32,
    content_bytes: &[u8],
    self_user_id: &str,
    depth: usize,
) -> Result<MessageContent> {
    match msg_type {
        // Post (2)
        2 => decode_post_content(content_bytes, self_user_id),
        // File (3)
        3 => decode_file_content(content_bytes),
        // Text (4)
        4 => decode_text_content(content_bytes, self_user_id),
        // Image (5): v1 + v2 + encrypted
        5 => decode_image_content(content_bytes),
        // System (6)
        6 => decode_system_content(content_bytes),
        // Audio (7)
        7 => decode_audio_content(content_bytes),
        // Email (8)
        8 => decode_email_content(content_bytes),
        // ShareGroupChat (9)
        9 => decode_share_group_chat_content(content_bytes),
        // Sticker (10)
        10 => decode_sticker_content(content_bytes),
        // MergeForward (11, recursive)
        11 => decode_merge_forward_content(content_bytes, self_user_id, depth),
        // Calendar (12) / ShareCalendarEvent (16)
        12 | 16 => decode_calendar_content(content_bytes),
        // Card (14)
        14 => decode_card_content(content_bytes, self_user_id),
        // Media / Video (15)
        15 => decode_media_content(content_bytes),
        // Hongbao (17) or GeneralCalendar (17)
        17 => decode_hongbao_or_calendar_content(content_bytes),
        // VideoChat (18)
        18 => decode_video_chat_content(content_bytes),
        // Location (19 in im_core) OR VideoChat (19 in alternate wire mapping)
        19 => {
            if looks_like_video_chat(content_bytes) {
                decode_video_chat_content(content_bytes)
            } else {
                decode_location_content(content_bytes)
            }
        }
        // Location (20)
        20 => decode_location_content(content_bytes),
        // ShareUserCard (21 in im_core, 23 in alternate wire mapping)
        21 | 23 => decode_share_user_card_content(content_bytes),
        other => {
            let fallback = extract_fallback_text(content_bytes)
                .unwrap_or_else(|| format!("[暂不支持的消息类型 #{other}]"));
            Ok(MessageContent {
                text: fallback,
                ..Default::default()
            })
        }
    }
}

fn decode_text_content(content_bytes: &[u8], self_user_id: &str) -> Result<MessageContent> {
    if let Ok(decoded) = im::TextContent::decode(content_bytes) {
        if let Some(rt) = &decoded.rich_text {
            let parsed = decode_rich_text_with_self(rt, self_user_id);
            let text = if parsed.text.is_empty() {
                decoded.text
            } else {
                parsed.text
            };
            return Ok(MessageContent {
                text,
                mentions: parsed.mentions,
                attachments: parsed.attachments,
                ..Default::default()
            });
        }
        if !decoded.text.is_empty() {
            return Ok(MessageContent {
                text: decoded.text,
                ..Default::default()
            });
        }
    }

    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes)
        && let Some(text) = json.get("text").and_then(serde_json::Value::as_str)
    {
        return Ok(MessageContent {
            text: text.to_owned(),
            ..Default::default()
        });
    }

    if let Ok(utf8) = std::str::from_utf8(content_bytes) {
        return Ok(MessageContent {
            text: utf8.to_owned(),
            ..Default::default()
        });
    }

    Err(LarkPortError::InvalidArgument(
        "failed to decode TextContent payload".to_owned(),
    ))
}

fn decode_post_content(content_bytes: &[u8], self_user_id: &str) -> Result<MessageContent> {
    let decoded = im::PostContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode PostContent: {err}"))
    })?;
    let title = non_empty(&decoded.title);
    let parsed = decoded
        .rich_text
        .as_ref()
        .map(|rt| decode_rich_text_with_self(rt, self_user_id))
        .unwrap_or_default();

    Ok(MessageContent {
        title,
        text: parsed.text,
        mentions: parsed.mentions,
        attachments: parsed.attachments,
        ..Default::default()
    })
}

fn decode_image_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes)
        && let Some(key) = json
            .get("image_key")
            .or_else(|| json.get("key"))
            .or_else(|| json.get("origin_key"))
            .and_then(serde_json::Value::as_str)
    {
        let encrypted = json
            .get("encrypted")
            .or_else(|| json.get("is_encrypted"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
            || json.get("crypto").is_some_and(|v| !v.is_null());
        let width = json
            .get("width")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let height = json
            .get("height")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u32::try_from(v).ok());
        let mime = json
            .get("mime")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let size = json.get("size").and_then(serde_json::Value::as_u64);
        let label = if encrypted {
            "[加密图片 #1]"
        } else {
            "[图片 #1]"
        };
        return Ok(MessageContent {
            text: label.to_owned(),
            attachments: vec![Attachment {
                index: 1,
                kind: AttachmentKind::Image,
                media_key: key.to_owned(),
                mime,
                width,
                height,
                size,
                filename: None,
                encrypted,
            }],
            ..Default::default()
        });
    }

    let raw = RawImageContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode ImageContent: {err}"))
    })?;

    // Prefer v2 if present, otherwise v1.
    let selected_set = raw.image_v2.as_ref().or(raw.image.as_ref());
    let (media_key, meta, set_encrypted) = if let Some(set) = selected_set {
        let meta = set
            .origin
            .as_ref()
            .or(set.middle.as_ref())
            .or(set.thumbnail.as_ref());
        let key = meta
            .and_then(|m| non_empty(&m.key))
            .or_else(|| non_empty(&set.key))
            .or_else(|| non_empty(&raw.key))
            .unwrap_or_default();
        let enc = set.encrypted || !set.crypto.is_empty();
        (key, meta, enc)
    } else {
        (raw.key.trim().to_owned(), None, false)
    };

    let encrypted = raw.encrypted
        || !raw.crypto.is_empty()
        || set_encrypted
        || media_key.starts_with("enc_");
    let label = if encrypted {
        "[加密图片 #1]"
    } else {
        "[图片 #1]"
    };

    let mut attachments = Vec::new();
    if !media_key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Image,
            media_key,
            mime: meta.and_then(|m| non_empty(&m.mime)),
            width: meta.and_then(|m| positive_u32(m.width)),
            height: meta.and_then(|m| positive_u32(m.height)),
            size: meta.and_then(|m| positive_u64(m.size)),
            filename: None,
            encrypted,
        });
    }

    Ok(MessageContent {
        text: label.to_owned(),
        attachments,
        ..Default::default()
    })
}

fn decode_file_content(content_bytes: &[u8]) -> Result<MessageContent> {
    let decoded = im::FileContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode FileContent: {err}"))
    })?;
    let filename = non_empty(&decoded.name);
    let summary = match &filename {
        Some(name) => format!("[文件 #1: {name}]"),
        None => "[文件 #1]".to_owned(),
    };
    let mut attachments = Vec::new();
    if !decoded.key.trim().is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::File,
            media_key: decoded.key.trim().to_owned(),
            mime: non_empty(&decoded.mime),
            width: None,
            height: None,
            size: positive_u64(decoded.size),
            filename,
            encrypted: decoded.encrypted,
        });
    }
    Ok(MessageContent {
        text: summary,
        attachments,
        ..Default::default()
    })
}

fn decode_media_content(content_bytes: &[u8]) -> Result<MessageContent> {
    let decoded = im::MediaContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode MediaContent: {err}"))
    })?;
    let filename = non_empty(&decoded.name);
    let summary = match &filename {
        Some(name) => format!("[视频 #1: {name}]"),
        None => "[视频 #1]".to_owned(),
    };
    let cover_meta = decoded
        .image
        .as_ref()
        .and_then(|img| img.origin.as_ref().or(img.middle.as_ref()));
    let mut attachments = Vec::new();
    if !decoded.key.trim().is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Media,
            media_key: decoded.key.trim().to_owned(),
            mime: non_empty(&decoded.mime),
            width: cover_meta.and_then(|m| positive_u32(m.width)),
            height: cover_meta.and_then(|m| positive_u32(m.height)),
            size: positive_u64(decoded.size),
            filename,
            encrypted: decoded.encrypted,
        });
    }
    Ok(MessageContent {
        text: summary,
        attachments,
        ..Default::default()
    })
}

fn decode_audio_content(content_bytes: &[u8]) -> Result<MessageContent> {
    let decoded = im::AudioContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode AudioContent: {err}"))
    })?;
    let text = if !decoded.recognized_text.trim().is_empty() {
        format!("[语音 #1] {}", decoded.recognized_text.trim())
    } else if decoded.duration_ms > 0 {
        let secs = (decoded.duration_ms + 500) / 1000;
        format!("[语音 #1: {secs}s]")
    } else {
        "[语音 #1]".to_owned()
    };
    let mut attachments = Vec::new();
    if !decoded.key.trim().is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Audio,
            media_key: decoded.key.trim().to_owned(),
            mime: non_empty(&decoded.mime),
            width: None,
            height: None,
            size: positive_u64(decoded.size),
            filename: None,
            encrypted: false,
        });
    }
    Ok(MessageContent {
        text,
        attachments,
        ..Default::default()
    })
}

fn decode_sticker_content(content_bytes: &[u8]) -> Result<MessageContent> {
    let decoded = im::StickerContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode StickerContent: {err}"))
    })?;
    let key = non_empty(&decoded.key)
        .or_else(|| non_empty(&decoded.sticker_id))
        .unwrap_or_default();
    let desc = non_empty(&decoded.description);
    let text = match &desc {
        Some(d) => format!("[表情包 #1: {d}]"),
        None => "[表情包 #1]".to_owned(),
    };
    let mut attachments = Vec::new();
    if !key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Sticker,
            media_key: key,
            mime: None,
            width: positive_u32(decoded.width),
            height: positive_u32(decoded.height),
            size: None,
            filename: desc,
            encrypted: false,
        });
    }
    Ok(MessageContent {
        text,
        attachments,
        ..Default::default()
    })
}

fn decode_card_content(content_bytes: &[u8], self_user_id: &str) -> Result<MessageContent> {
    let mut title = None;
    let mut summary = None;
    let mut raw_json: Option<serde_json::Value> = None;
    let mut mentions = Vec::new();
    let mut attachments = Vec::new();

    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        raw_json = Some(json);
    } else {
        let decoded = im::CardContent::decode(content_bytes).map_err(|err| {
            LarkPortError::InvalidArgument(format!("failed to decode CardContent: {err}"))
        })?;
        title = non_empty(&decoded.header_title);
        summary = non_empty(&decoded.summary);
        if !decoded.json_payload.trim().is_empty()
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&decoded.json_payload)
        {
            raw_json = Some(val);
        }
        if let Some(rt) = &decoded.rich_text {
            let parsed = decode_rich_text_with_self(rt, self_user_id);
            mentions.extend(parsed.mentions);
            attachments.extend(parsed.attachments);
            if summary.is_none() && !parsed.text.is_empty() {
                summary = Some(parsed.text);
            }
        }
    }

    if let Some(json) = &raw_json {
        if title.is_none() {
            title = extract_card_title(json);
        }
        let mut extracted_lines = Vec::new();
        extract_card_elements(json, &mut extracted_lines, &mut attachments);
        if summary.is_none() && !extracted_lines.is_empty() {
            summary = Some(extracted_lines.join("\n"));
        }
    }

    let text = match (&title, &summary) {
        (Some(t), Some(s)) if t != s => format!("[卡片] {t}\n{s}"),
        (Some(t), _) => format!("[卡片] {t}"),
        (None, Some(s)) => format!("[卡片] {s}"),
        (None, None) => "[卡片]".to_owned(),
    };

    Ok(MessageContent {
        title: title.clone(),
        text,
        mentions,
        attachments,
        card: Some(CardSummary {
            title,
            summary,
            raw_json,
        }),
        merge_forward: None,
    })
}

fn decode_merge_forward_content(
    content_bytes: &[u8],
    self_user_id: &str,
    depth: usize,
) -> Result<MessageContent> {
    if depth >= MAX_MERGE_FORWARD_DEPTH {
        return Ok(MessageContent {
            text: "[合并转发 (嵌套层级已截断)]".to_owned(),
            ..Default::default()
        });
    }

    let decoded = im::MergeForwardContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode MergeForwardContent: {err}"))
    })?;

    let title = non_empty(&decoded.group_chat_name).or_else(|| {
        decoded
            .chats
            .values()
            .find_map(|c| non_empty(&c.name))
            .map(|n| format!("{n} 的聊天记录"))
    });

    let mut items = Vec::with_capacity(decoded.messages.len());
    let mut summary_lines = Vec::new();
    let header = match &title {
        Some(t) => format!("[合并转发] {t}"),
        None => "[合并转发]".to_owned(),
    };
    summary_lines.push(header);

    for nested in &decoded.messages {
        let nested_content = decode_message_content_inner(
            nested.message_type,
            &nested.content,
            self_user_id,
            depth + 1,
        )
        .unwrap_or_else(|_| MessageContent {
            text: "[子消息解码失败]".to_owned(),
            ..Default::default()
        });

        let chatter = decoded.chatters.get(&nested.from_id);
        let sender_name = chatter.and_then(|c| non_empty(&c.name));
        let chatter_type = chatter
            .map(|c| map_chatter_type(c.chatter_type))
            .unwrap_or(ChatterType::Unknown);
        let display_sender = sender_name
            .clone()
            .unwrap_or_else(|| nested.from_id.clone());

        if !nested_content.text.is_empty() {
            summary_lines.push(format!("{display_sender}: {}", nested_content.text));
        }

        items.push(MergeForwardItem {
            msg_id: nested.id.clone(),
            sender: SenderSummary {
                user_id: nested.from_id.clone(),
                name: sender_name,
                chatter_type,
                is_self: !self_user_id.is_empty() && nested.from_id == self_user_id,
            },
            created_at: timestamp_to_utc(nested.create_time),
            msg_type: map_message_type(nested.message_type),
            text: nested_content.text,
            attachments: nested_content.attachments,
        });
    }

    Ok(MessageContent {
        title: title.clone(),
        text: summary_lines.join("\n"),
        mentions: Vec::new(),
        attachments: Vec::new(),
        card: None,
        merge_forward: Some(MergeForwardSummary {
            title,
            messages: items,
        }),
    })
}

fn decode_system_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let text = json
            .get("text")
            .or_else(|| json.get("template"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("[系统消息]");
        return Ok(MessageContent {
            text: format_system_template(text, json.get("values").and_then(|v| v.as_object())),
            ..Default::default()
        });
    }

    let raw = RawSystemContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode SystemContent: {err}"))
    })?;
    let mut rendered = if !raw.text.trim().is_empty() {
        raw.text
    } else if !raw.template.trim().is_empty() {
        raw.template
    } else {
        "[系统消息]".to_owned()
    };
    for (k, v) in &raw.values {
        rendered = rendered.replace(&format!("{{{k}}}"), v);
    }
    Ok(MessageContent {
        text: rendered,
        ..Default::default()
    })
}

fn decode_email_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let subject = json
            .get("subject")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let snippet = json
            .get("snippet")
            .or_else(|| json.get("body"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(subject),
            text: format_titled_tag("[邮件]", subject, snippet),
            ..Default::default()
        });
    }
    let raw = RawEmailContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode EmailContent: {err}"))
    })?;
    let detail = if !raw.snippet.trim().is_empty() {
        raw.snippet.as_str()
    } else {
        raw.body.as_str()
    };
    Ok(MessageContent {
        title: non_empty(&raw.subject),
        text: format_titled_tag("[邮件]", &raw.subject, detail),
        ..Default::default()
    })
}

fn decode_share_group_chat_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let name = json
            .get("chat_name")
            .or_else(|| json.get("name"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let chat_id = json
            .get("chat_id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(name),
            text: format_titled_tag("[群名片]", name, chat_id),
            ..Default::default()
        });
    }
    let raw = RawShareGroupChatContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode ShareGroupChatContent: {err}"))
    })?;
    let detail = if !raw.description.trim().is_empty() {
        raw.description.as_str()
    } else {
        raw.chat_id.as_str()
    };
    Ok(MessageContent {
        title: non_empty(&raw.chat_name),
        text: format_titled_tag("[群名片]", &raw.chat_name, detail),
        ..Default::default()
    })
}

fn decode_share_user_card_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let name = json
            .get("name")
            .or_else(|| json.get("user_name"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let uid = json
            .get("user_id")
            .or_else(|| json.get("chatter_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(name),
            text: format_titled_tag("[个人名片]", name, uid),
            ..Default::default()
        });
    }
    let raw = RawShareUserCardContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode ShareUserCardContent: {err}"))
    })?;
    let detail = if !raw.department.trim().is_empty() {
        raw.department.as_str()
    } else {
        raw.user_id.as_str()
    };
    Ok(MessageContent {
        title: non_empty(&raw.name),
        text: format_titled_tag("[个人名片]", &raw.name, detail),
        ..Default::default()
    })
}

fn decode_calendar_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let summary = json
            .get("summary")
            .or_else(|| json.get("title"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let location = json
            .get("location")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(summary),
            text: format_titled_tag("[日程]", summary, location),
            ..Default::default()
        });
    }
    let raw = RawCalendarContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode CalendarContent: {err}"))
    })?;
    Ok(MessageContent {
        title: non_empty(&raw.summary),
        text: format_titled_tag("[日程]", &raw.summary, &raw.location),
        ..Default::default()
    })
}

fn decode_hongbao_or_calendar_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        if json.get("start_time").is_some() || json.get("event_id").is_some() {
            return decode_calendar_content(content_bytes);
        }
        let subject = json
            .get("subject")
            .or_else(|| json.get("title"))
            .or_else(|| json.get("greeting"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(subject),
            text: format_titled_tag("[红包]", subject, ""),
            ..Default::default()
        });
    }
    if let Ok(cal) = RawCalendarContent::decode(content_bytes)
        && (cal.start_time > 0 || !cal.event_id.is_empty())
    {
        return Ok(MessageContent {
            title: non_empty(&cal.summary),
            text: format_titled_tag("[日程]", &cal.summary, &cal.location),
            ..Default::default()
        });
    }
    let raw = RawHongbaoContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode HongbaoContent: {err}"))
    })?;
    Ok(MessageContent {
        title: non_empty(&raw.subject),
        text: format_titled_tag("[红包]", &raw.subject, &raw.id),
        ..Default::default()
    })
}

fn decode_video_chat_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let topic = json
            .get("topic")
            .or_else(|| json.get("title"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let meeting_no = json
            .get("meeting_no")
            .or_else(|| json.get("meeting_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(topic),
            text: format_titled_tag("[视频会议]", topic, meeting_no),
            ..Default::default()
        });
    }
    let raw = RawVideoChatContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode VideoChatContent: {err}"))
    })?;
    let detail = if !raw.meeting_no.trim().is_empty() {
        raw.meeting_no.as_str()
    } else {
        raw.meeting_id.as_str()
    };
    Ok(MessageContent {
        title: non_empty(&raw.topic),
        text: format_titled_tag("[视频会议]", &raw.topic, detail),
        ..Default::default()
    })
}

fn decode_location_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let name = json
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let desc = json
            .get("description")
            .or_else(|| json.get("address"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let lat = json.get("latitude").and_then(serde_json::Value::as_f64);
        let lng = json.get("longitude").and_then(serde_json::Value::as_f64);
        let coord = match (lat, lng) {
            (Some(la), Some(lo)) => format!("({la:.6}, {lo:.6})"),
            _ => String::new(),
        };
        let detail = if !desc.is_empty() && !coord.is_empty() {
            format!("{desc} {coord}")
        } else if !desc.is_empty() {
            desc.to_owned()
        } else {
            coord
        };
        return Ok(MessageContent {
            title: non_empty(name),
            text: format_titled_tag("[位置]", name, &detail),
            ..Default::default()
        });
    }
    let raw = RawLocationContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("failed to decode LocationContent: {err}"))
    })?;
    let coord = if raw.latitude != 0.0 || raw.longitude != 0.0 {
        format!("({:.6}, {:.6})", raw.latitude, raw.longitude)
    } else {
        String::new()
    };
    let detail = if !raw.description.trim().is_empty() && !coord.is_empty() {
        format!("{} {coord}", raw.description.trim())
    } else if !raw.description.trim().is_empty() {
        raw.description.trim().to_owned()
    } else {
        coord
    };
    Ok(MessageContent {
        title: non_empty(&raw.name),
        text: format_titled_tag("[位置]", &raw.name, &detail),
        ..Default::default()
    })
}

fn looks_like_video_chat(content_bytes: &[u8]) -> bool {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        return json.get("meeting_id").is_some()
            || json.get("meeting_no").is_some()
            || json.get("topic").is_some();
    }
    if let Ok(loc) = RawLocationContent::decode(content_bytes)
        && (loc.latitude != 0.0 || loc.longitude != 0.0)
    {
        return false;
    }
    if let Ok(vc) = RawVideoChatContent::decode(content_bytes)
        && !vc.meeting_no.trim().is_empty()
    {
        return true;
    }
    false
}

fn extract_card_title(json: &serde_json::Value) -> Option<String> {
    json.pointer("/header/title/content")
        .or_else(|| json.pointer("/header/title/i18n/zh_cn"))
        .or_else(|| json.pointer("/header/title/i18n/en_us"))
        .or_else(|| json.pointer("/header/title/text"))
        .or_else(|| json.get("title"))
        .and_then(serde_json::Value::as_str)
        .and_then(non_empty)
}

fn extract_card_elements(
    value: &serde_json::Value,
    lines: &mut Vec<String>,
    attachments: &mut Vec<Attachment>,
) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(tag) = map.get("tag").and_then(serde_json::Value::as_str) {
                match tag {
                    "markdown" | "lark_md" | "plain_text" => {
                        if let Some(c) = map.get("content").and_then(serde_json::Value::as_str)
                            && let Some(t) = non_empty(c)
                        {
                            lines.push(t);
                        }
                    }
                    "img" => {
                        if let Some(key) = map
                            .get("img_key")
                            .or_else(|| map.get("image_key"))
                            .and_then(serde_json::Value::as_str)
                            && let Some(clean_key) = non_empty(key)
                            && !attachments.iter().any(|a| a.media_key == clean_key)
                        {
                            let idx = (attachments.len() as u32) + 1;
                            attachments.push(Attachment {
                                index: idx,
                                kind: AttachmentKind::Image,
                                media_key: clean_key,
                                mime: None,
                                width: None,
                                height: None,
                                size: None,
                                filename: map
                                    .get("alt")
                                    .and_then(|v| v.get("content"))
                                    .and_then(serde_json::Value::as_str)
                                    .and_then(non_empty),
                                encrypted: false,
                            });
                            lines.push(format!("[图片 #{idx}]"));
                        }
                    }
                    _ => {}
                }
            }
            for (k, v) in map {
                if k == "header" {
                    continue;
                }
                extract_card_elements(v, lines, attachments);
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                extract_card_elements(item, lines, attachments);
            }
        }
        _ => {}
    }
}

fn format_system_template(
    template: &str,
    values: Option<&serde_json::Map<String, serde_json::Value>>,
) -> String {
    let mut rendered = template.to_owned();
    if let Some(map) = values {
        for (k, v) in map {
            let val_str = match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            rendered = rendered.replace(&format!("{{{k}}}"), &val_str);
        }
    }
    rendered
}

fn format_titled_tag(tag: &str, title: &str, detail: &str) -> String {
    match (non_empty(title), non_empty(detail)) {
        (Some(t), Some(d)) if t != d => format!("{tag} {t} - {d}"),
        (Some(t), _) => format!("{tag} {t}"),
        (None, Some(d)) => format!("{tag} {d}"),
        (None, None) => tag.to_owned(),
    }
}

fn extract_fallback_text(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    if let Ok(s) = std::str::from_utf8(bytes)
        && s.chars().all(|c| !c.is_control() || c.is_whitespace())
    {
        return non_empty(s);
    }
    None
}

pub(crate) fn map_chatter_type(raw: i32) -> ChatterType {
    match im::ChatterType::try_from(raw).ok() {
        Some(im::ChatterType::User) => ChatterType::User,
        Some(im::ChatterType::Bot) => ChatterType::Bot,
        Some(im::ChatterType::Ai) => ChatterType::Ai,
        _ => ChatterType::Unknown,
    }
}

pub(crate) fn timestamp_to_utc(raw_ts: i64) -> DateTime<Utc> {
    if raw_ts <= 0 {
        return Utc::now();
    }
    // Distinguish milliseconds (>= 10^11) vs seconds.
    if raw_ts >= 100_000_000_000 {
        DateTime::from_timestamp_millis(raw_ts).unwrap_or_else(Utc::now)
    } else {
        DateTime::from_timestamp(raw_ts, 0).unwrap_or_else(Utc::now)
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

fn positive_u32(v: i32) -> Option<u32> {
    u32::try_from(v).ok().filter(|&n| n > 0)
}

fn positive_u64(v: i64) -> Option<u64> {
    u64::try_from(v).ok().filter(|&n| n > 0)
}
