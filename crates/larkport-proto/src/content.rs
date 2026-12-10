use chrono::{DateTime, Utc};
use larkport_types::{
    Attachment, AttachmentKind, CardSummary, ChatterType, LarkPortError, MergeForwardItem,
    MergeForwardSummary, MessageContent, MessageType, Result, SenderSummary,
};
use prost::Message as _;

use crate::im;
use crate::richtext::decode_rich_text_full;

const MAX_MERGE_FORWARD_DEPTH: usize = 8;

/// 日程消息的通用线协议辅助结构（支持 Protobuf 与 JSON 回退）。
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

/// 将飞书线上 `entities.Message.Type` 整型值映射为规范化 [`MessageType`]。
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
        20 => MessageType::Location,
        23 => MessageType::ShareUser,
        _ => MessageType::Unknown,
    }
}

/// 按 `msg_type` 将飞书原始消息内容字节解码为规范化 [`MessageContent`]。
///
/// 覆盖 Text(4)、Post(2)、Image(5，含 ImageSet/ImageSetV2/加密图)、File(3)、Media(15)、
/// Audio(7)、Sticker(10)、Card(14)、MergeForward(11，递归解析)、Location(20)、System(6)、
/// ShareUserCard(23)、ShareGroupChat(9)、Calendar(12/16/18)、VideoChat(19)、Email(8) 与 Hongbao(17/22)。
pub fn decode_message_content(msg_type: i32, content_bytes: &[u8]) -> Result<MessageContent> {
    decode_message_content_inner(msg_type, content_bytes, "", false, 0)
}

/// [`decode_message_content`] 的变体，传入 `self_user_id` 以正确标记 `Mention::is_me`。
pub fn decode_message_content_with_self(
    msg_type: i32,
    content_bytes: &[u8],
    self_user_id: &str,
) -> Result<(MessageType, MessageContent)> {
    decode_message_content_full(msg_type, content_bytes, self_user_id, false)
}

/// [`decode_message_content`] 的完整变体，额外接收消息级端到端加密标记 `is_msg_encrypted`。
pub fn decode_message_content_full(
    msg_type: i32,
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> Result<(MessageType, MessageContent)> {
    let normalized_type = map_message_type(msg_type);
    let content = decode_message_content_inner(
        msg_type,
        content_bytes,
        self_user_id,
        is_msg_encrypted,
        0,
    )?;
    Ok((normalized_type, content))
}

fn decode_message_content_inner(
    msg_type: i32,
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
    depth: usize,
) -> Result<MessageContent> {
    match msg_type {
        // 富文本帖子 (2)
        2 => decode_post_content(content_bytes, self_user_id, is_msg_encrypted),
        // 文件 (3)
        3 => decode_file_content(content_bytes, is_msg_encrypted),
        // 文本 (4)
        4 => decode_text_content(content_bytes, self_user_id, is_msg_encrypted),
        // 图片 (5)：兼容 ImageSet、ImageSetV2 与加密图片
        5 => decode_image_content(content_bytes, is_msg_encrypted),
        // 系统消息 (6)
        6 => decode_system_content(content_bytes),
        // 语音 (7)
        7 => decode_audio_content(content_bytes),
        // 邮件 (8)
        8 => decode_email_content(content_bytes, self_user_id, is_msg_encrypted),
        // 群名片分享 (9)
        9 => decode_share_group_chat_content(content_bytes),
        // 表情包 (10)
        10 => decode_sticker_content(content_bytes),
        // 合并转发 (11，递归解析)
        11 => decode_merge_forward_content(content_bytes, self_user_id, depth),
        // 日程 (12) / 分享日程 (16) / 通用日程 (18)
        12 | 16 | 18 => decode_calendar_content(content_bytes),
        // 交互卡片 (14)
        14 => decode_card_content(content_bytes, self_user_id, is_msg_encrypted),
        // 视频 / 媒体 (15)
        15 => decode_media_content(content_bytes, is_msg_encrypted),
        // 红包 (17 / 22)
        17 | 22 => decode_hongbao_content(content_bytes),
        // 视频会议 (19)
        19 => decode_video_chat_content(content_bytes),
        // 位置 (20)
        20 => decode_location_content(content_bytes),
        // 个人名片 (23)
        23 => decode_share_user_card_content(content_bytes),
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

fn decode_text_content(
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> Result<MessageContent> {
    if let Ok(decoded) = im::TextContent::decode(content_bytes) {
        if let Some(rt) = &decoded.rich_text {
            let parsed = decode_rich_text_full(rt, self_user_id, is_msg_encrypted);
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
        "解码 TextContent 载荷失败".to_owned(),
    ))
}

fn decode_post_content(
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> Result<MessageContent> {
    let decoded = im::PostContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 PostContent 失败：{err}"))
    })?;
    let title = non_empty(&decoded.title);
    let rt_ref = decoded
        .rich_text
        .as_ref()
        .or(decoded.rich_text_with_md.as_ref());
    let mut parsed = rt_ref
        .map(|rt| decode_rich_text_full(rt, self_user_id, is_msg_encrypted))
        .unwrap_or_default();

    // 保留 PostContent 附带的独立文件附件（field 17）。
    for file in &decoded.file_attachments {
        let key = file.key.trim();
        if !key.is_empty()
            && !parsed
                .attachments
                .iter()
                .any(|a| a.kind == AttachmentKind::File && a.media_key == key)
        {
            let idx = (parsed.attachments.len() as u32) + 1;
            parsed.attachments.push(Attachment {
                index: idx,
                kind: AttachmentKind::File,
                media_key: key.to_owned(),
                mime: non_empty(&file.mime),
                width: None,
                height: None,
                size: positive_u64(file.size),
                filename: non_empty(&file.name),
                encrypted: false,
            });
        }
    }

    let text = if parsed.text.is_empty() {
        decoded.text
    } else {
        parsed.text
    };

    Ok(MessageContent {
        title,
        text,
        mentions: parsed.mentions,
        attachments: parsed.attachments,
        ..Default::default()
    })
}

fn decode_image_content(content_bytes: &[u8], is_msg_encrypted: bool) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes)
        && let Some(key) = json
            .get("image_key")
            .or_else(|| json.get("key"))
            .or_else(|| json.get("origin_key"))
            .and_then(serde_json::Value::as_str)
    {
        let encrypted = is_msg_encrypted
            || json
                .get("encrypted")
                .or_else(|| json.get("is_encrypted"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            || key.starts_with("enc_");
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

    let raw = im::ImageContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 ImageContent 失败：{err}"))
    })?;

    let v1_meta = raw.image.as_ref().and_then(|set| {
        set.origin
            .as_ref()
            .or(set.intact.as_ref())
            .or(set.middle.as_ref())
            .or(set.thumbnail.as_ref())
    });

    // 优先使用 image_v2.image_key，缺失时回退至 image.origin.key / image.image_key / image.key。
    let media_key = raw
        .image_v2
        .as_ref()
        .and_then(|v2| non_empty(&v2.image_key))
        .or_else(|| v1_meta.and_then(|m| non_empty(&m.key).or_else(|| non_empty(&m.secure_key))))
        .or_else(|| {
            raw.image
                .as_ref()
                .and_then(|set| non_empty(&set.image_key).or_else(|| non_empty(&set.key)))
        })
        .unwrap_or_default();

    // 飞书 V3 CDN 普通图片会在 `ImageSetV2.crypto` 携带标准传输加密参数（服务端透明解密下载），
    // 因此仅对端到端密聊消息（`is_msg_encrypted`）、旧版 `secure_key` 或 `enc_` 键标记为加密图片。
    let encrypted = is_msg_encrypted
        || v1_meta.is_some_and(|m| !m.secure_key.trim().is_empty())
        || media_key.starts_with("enc_");

    let label = if encrypted {
        "[加密图片 #1]"
    } else {
        "[图片 #1]"
    };

    let (v2_width, v2_height) = raw
        .image_v2
        .as_ref()
        .map(crate::richtext::image_set_v2_dimensions)
        .unwrap_or((None, None));
    let width = v2_width
        .or_else(|| v1_meta.and_then(|m| positive_u32(m.width).or_else(|| positive_u32(m.secure_width))));
    let height = v2_height
        .or_else(|| v1_meta.and_then(|m| positive_u32(m.height).or_else(|| positive_u32(m.secure_height))));
    let size = if raw.origin_size > 0 {
        Some(raw.origin_size)
    } else {
        v1_meta.and_then(|m| positive_u64(i64::from(m.size)))
    };

    let mut attachments = Vec::new();
    if !media_key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Image,
            media_key,
            mime: None,
            width,
            height,
            size,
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

fn decode_file_content(content_bytes: &[u8], is_msg_encrypted: bool) -> Result<MessageContent> {
    let decoded = im::FileContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 FileContent 失败：{err}"))
    })?;
    let filename = non_empty(&decoded.name);
    let summary = match &filename {
        Some(name) => format!("[文件 #1: {name}]"),
        None => "[文件 #1]".to_owned(),
    };
    let mut attachments = Vec::new();
    let key = decoded.key.trim();
    if !key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::File,
            media_key: key.to_owned(),
            mime: non_empty(&decoded.mime),
            width: None,
            height: None,
            size: positive_u64(decoded.size),
            filename,
            encrypted: is_msg_encrypted || key.starts_with("enc_"),
        });
    }
    Ok(MessageContent {
        text: summary,
        attachments,
        ..Default::default()
    })
}

fn decode_media_content(content_bytes: &[u8], is_msg_encrypted: bool) -> Result<MessageContent> {
    let decoded = im::MediaContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 MediaContent 失败：{err}"))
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
    let key = decoded.key.trim();
    if !key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Media,
            media_key: key.to_owned(),
            mime: non_empty(&decoded.mime),
            width: cover_meta.and_then(|m| positive_u32(m.width)),
            height: cover_meta.and_then(|m| positive_u32(m.height)),
            size: positive_u64(decoded.size),
            filename,
            encrypted: is_msg_encrypted || key.starts_with("enc_"),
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
        LarkPortError::InvalidArgument(format!("解码 AudioContent 失败：{err}"))
    })?;
    let recognized = decoded
        .audio_recognition
        .as_ref()
        .and_then(|rec| non_empty(&rec.recognition_result));
    let text = if let Some(rec_text) = recognized {
        format!("[语音 #1] {rec_text}")
    } else if decoded.duration > 0 {
        let secs = (decoded.duration + 500) / 1000;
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
            mime: None,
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
        LarkPortError::InvalidArgument(format!("解码 StickerContent 失败：{err}"))
    })?;
    let key = non_empty(&decoded.key)
        .or_else(|| decoded.image.as_ref().and_then(|img| non_empty(&img.key)))
        .or_else(|| non_empty(&decoded.sticker_id))
        .unwrap_or_default();
    let width = positive_u32(decoded.width)
        .or_else(|| decoded.image.as_ref().and_then(|i| positive_u32(i.width)));
    let height = positive_u32(decoded.height)
        .or_else(|| decoded.image.as_ref().and_then(|i| positive_u32(i.height)));
    let mut attachments = Vec::new();
    if !key.is_empty() {
        attachments.push(Attachment {
            index: 1,
            kind: AttachmentKind::Sticker,
            media_key: key,
            mime: None,
            width,
            height,
            size: None,
            filename: non_empty(&decoded.sticker_id),
            encrypted: false,
        });
    }
    Ok(MessageContent {
        text: "[表情包 #1]".to_owned(),
        attachments,
        ..Default::default()
    })
}

fn decode_card_content(
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> Result<MessageContent> {
    let mut title = None;
    let mut summary = None;
    let mut raw_json: Option<serde_json::Value> = None;
    let mut mentions = Vec::new();
    let mut attachments = Vec::new();

    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        raw_json = Some(json);
    } else {
        let decoded = im::CardContent::decode(content_bytes).map_err(|err| {
            LarkPortError::InvalidArgument(format!("解码 CardContent 失败：{err}"))
        })?;
        title = decoded.card_header.as_ref().and_then(|h| {
            non_empty(&h.title)
                .or_else(|| non_empty(&h.main_title))
                .or_else(|| non_empty(&h.subtitle))
        });
        summary = non_empty(&decoded.card_desc);
        if !decoded.json_card.trim().is_empty()
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&decoded.json_card)
        {
            raw_json = Some(val);
        }
        if let Some(rt) = &decoded.richtext {
            let parsed = decode_rich_text_full(rt, self_user_id, is_msg_encrypted);
            mentions.extend(parsed.mentions);
            attachments.extend(parsed.attachments);
            if summary.is_none() && !parsed.text.is_empty() {
                summary = Some(parsed.text);
            }
        }
        if summary.is_none()
            && let Some(pack) = &decoded.card_pack_info
        {
            let lines: Vec<&str> = pack
                .card_text
                .iter()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .collect();
            if !lines.is_empty() {
                summary = Some(lines.join("\n"));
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
        LarkPortError::InvalidArgument(format!("解码 MergeForwardContent 失败：{err}"))
    })?;

    let title = non_empty(&decoded.group_chat_name).or_else(|| {
        match (
            non_empty(&decoded.p2p_creator_name),
            non_empty(&decoded.p2p_partner_name),
        ) {
            (Some(a), Some(b)) => Some(format!("{a} 和 {b} 的聊天记录")),
            (Some(a), None) => Some(format!("{a} 的聊天记录")),
            (None, Some(b)) => Some(format!("{b} 的聊天记录")),
            (None, None) => None,
        }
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
            nested.is_encrypted,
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

        let created_ts = if nested.create_time_ms > 0 {
            nested.create_time_ms
        } else {
            nested.create_time
        };

        items.push(MergeForwardItem {
            msg_id: nested.id.clone(),
            sender: SenderSummary {
                user_id: nested.from_id.clone(),
                name: sender_name,
                chatter_type,
                is_self: !self_user_id.is_empty() && nested.from_id == self_user_id,
            },
            created_at: timestamp_to_utc(created_ts),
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

    let raw = im::SystemContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 SystemContent 失败：{err}"))
    })?;
    let mut rendered = if !raw.message_template.trim().is_empty() {
        raw.message_template
    } else {
        "[系统消息]".to_owned()
    };
    for (k, v) in &raw.contents {
        rendered = rendered.replace(&format!("{{{k}}}"), v);
    }
    Ok(MessageContent {
        text: rendered,
        ..Default::default()
    })
}

fn decode_email_content(
    content_bytes: &[u8],
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
        let subject = json
            .get("subject")
            .or_else(|| json.get("title"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let snippet = json
            .get("snippet")
            .or_else(|| json.get("body"))
            .or_else(|| json.get("text"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(subject),
            text: format_titled_tag("[邮件]", subject, snippet),
            ..Default::default()
        });
    }
    let raw = im::EmailContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 EmailContent 失败：{err}"))
    })?;
    let rich_body = raw
        .rich_text
        .as_ref()
        .map(|rt| decode_rich_text_full(rt, self_user_id, is_msg_encrypted).text)
        .unwrap_or_default();
    let detail = if !raw.text.trim().is_empty() {
        raw.text.as_str()
    } else {
        rich_body.as_str()
    };
    Ok(MessageContent {
        title: non_empty(&raw.title),
        text: format_titled_tag("[邮件]", &raw.title, detail),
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
    let raw = im::ShareGroupChatContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 ShareGroupChatContent 失败：{err}"))
    })?;
    let name = raw
        .chat
        .as_ref()
        .map(|c| c.name.as_str())
        .unwrap_or_default();
    let chat_id = if !raw.chat_id.trim().is_empty() {
        raw.chat_id.as_str()
    } else {
        raw.chat
            .as_ref()
            .map(|c| c.id.as_str())
            .unwrap_or_default()
    };
    Ok(MessageContent {
        title: non_empty(name),
        text: format_titled_tag("[群名片]", name, chat_id),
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
    let raw = im::ShareUserCardContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 ShareUserCardContent 失败：{err}"))
    })?;
    let name = if !raw.name.trim().is_empty() {
        raw.name.as_str()
    } else {
        raw.en_us_name.as_str()
    };
    Ok(MessageContent {
        title: non_empty(name),
        text: format_titled_tag("[个人名片]", name, &raw.user_id),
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
        LarkPortError::InvalidArgument(format!("解码 CalendarContent 失败：{err}"))
    })?;
    Ok(MessageContent {
        title: non_empty(&raw.summary),
        text: format_titled_tag("[日程]", &raw.summary, &raw.location),
        ..Default::default()
    })
}

fn decode_hongbao_content(content_bytes: &[u8]) -> Result<MessageContent> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(content_bytes) {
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
    let raw = im::HongbaoContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 HongbaoContent 失败：{err}"))
    })?;
    let id_str = if raw.id > 0 {
        raw.id.to_string()
    } else {
        String::new()
    };
    Ok(MessageContent {
        title: non_empty(&raw.subject),
        text: format_titled_tag("[红包]", &raw.subject, &id_str),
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
            .or_else(|| json.get("meet_number"))
            .or_else(|| json.get("meeting_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        return Ok(MessageContent {
            title: non_empty(topic),
            text: format_titled_tag("[视频会议]", topic, meeting_no),
            ..Default::default()
        });
    }
    let raw = im::VideoChatContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 VideoChatContent 失败：{err}"))
    })?;
    let (topic, detail) = if let Some(card) = &raw.meeting_card {
        let d = if !card.meet_number.trim().is_empty() {
            card.meet_number.as_str()
        } else {
            card.meeting_id.as_str()
        };
        (card.topic.as_str(), d)
    } else {
        ("", "")
    };
    Ok(MessageContent {
        title: non_empty(topic),
        text: format_titled_tag("[视频会议]", topic, detail),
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
    let raw = im::LocationContent::decode(content_bytes).map_err(|err| {
        LarkPortError::InvalidArgument(format!("解码 LocationContent 失败：{err}"))
    })?;
    let (name, desc) = raw
        .location_description
        .as_ref()
        .map(|d| (d.name.as_str(), d.description.trim()))
        .unwrap_or(("", ""));
    let coord = match (non_empty(&raw.latitude), non_empty(&raw.longitude)) {
        (Some(la), Some(lo)) => format!("({la}, {lo})"),
        _ => String::new(),
    };
    let detail = if !desc.is_empty() && !coord.is_empty() {
        format!("{desc} {coord}")
    } else if !desc.is_empty() {
        desc.to_owned()
    } else {
        coord
    };
    Ok(MessageContent {
        title: non_empty(name),
        text: format_titled_tag("[位置]", name, &detail),
        ..Default::default()
    })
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
        Some(im::ChatterType::Ai | im::ChatterType::Doubao) => ChatterType::Ai,
        _ => ChatterType::Unknown,
    }
}

pub(crate) fn timestamp_to_utc(raw_ts: i64) -> DateTime<Utc> {
    if raw_ts <= 0 {
        return Utc::now();
    }
    // 区分毫秒级时间戳（>= 10^11）与秒级时间戳。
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
