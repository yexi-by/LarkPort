use std::collections::{HashMap, HashSet};

use larkport_types::{Attachment, AttachmentKind, Mention};
use prost::Message as _;

use crate::im;

/// [`im::RichText`] 树形或扁平元素图的解码结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedRichText {
    pub text: String,
    pub mentions: Vec<Mention>,
    pub attachments: Vec<Attachment>,
    pub has_at_all: bool,
}

/// 将 [`im::RichText`] 解码为纯文本、提及列表及全部内嵌图片/视频/表情
/// （保留多图顺序，不遗漏任何媒体项）。
#[must_use]
pub fn decode_rich_text(rich_text: &im::RichText) -> DecodedRichText {
    decode_rich_text_with_self(rich_text, "")
}

/// [`decode_rich_text`] 的变体，当提及用户匹配 `self_user_id` 时标记 `Mention::is_me`。
#[must_use]
pub fn decode_rich_text_with_self(
    rich_text: &im::RichText,
    self_user_id: &str,
) -> DecodedRichText {
    decode_rich_text_full(rich_text, self_user_id, false)
}

/// [`decode_rich_text`] 的完整变体，额外接收消息级端到端加密标识 `is_msg_encrypted`。
#[must_use]
pub fn decode_rich_text_full(
    rich_text: &im::RichText,
    self_user_id: &str,
    is_msg_encrypted: bool,
) -> DecodedRichText {
    let Some(dict) = rich_text
        .elements
        .as_ref()
        .map(|wrapper| &wrapper.dictionary)
        .filter(|d| !d.is_empty())
    else {
        return DecodedRichText {
            text: rich_text.inner_text().trim().to_owned(),
            ..Default::default()
        };
    };

    let mut ctx = DecodeCtx {
        elements: dict,
        self_user_id,
        is_msg_encrypted,
        visited: HashSet::new(),
        seen_mentions: HashSet::new(),
        text: String::new(),
        mentions: Vec::new(),
        attachments: Vec::new(),
        has_at_all: false,
    };

    // 1. 按文档顺序遍历声明的根节点 element_ids。
    if !rich_text.element_ids.is_empty() {
        for id in &rich_text.element_ids {
            ctx.visit(id);
        }
    } else {
        // 当 element_ids 为空时回退：按确定性排序遍历未被其他节点引用的顶层键。
        let child_set: HashSet<&str> = dict
            .values()
            .flat_map(|el| el.child_ids.iter().map(String::as_str))
            .collect();
        let mut roots: Vec<&String> = dict
            .keys()
            .filter(|k| !child_set.contains(k.as_str()))
            .collect();
        roots.sort();
        if roots.is_empty() {
            roots = dict.keys().collect();
            roots.sort();
        }
        for id in roots {
            ctx.visit(id);
        }
    }

    // 2. 扫描索引数组，确保扁平结构或未挂入树中的内嵌媒体、Markdown 与提及绝不遗漏。
    for id in rich_text
        .image_ids
        .iter()
        .chain(&rich_text.media_ids)
        .chain(&rich_text.at_ids)
        .chain(&rich_text.anchor_ids)
        .chain(&rich_text.docs_ids)
        .chain(&rich_text.mention_ids)
        .chain(&rich_text.at_user_group_ids)
        .chain(&rich_text.markdown_ids)
    {
        if !ctx.visited.contains(id.as_str()) {
            ctx.visit(id);
        }
    }

    // 3. 最后兜底扫描 `dictionary` 中尚未访问到的媒体/附件节点。
    let mut remaining: Vec<&String> = dict
        .keys()
        .filter(|k| !ctx.visited.contains(k.as_str()))
        .collect();
    remaining.sort();
    for id in remaining {
        if let Some(el) = dict.get(id)
            && is_media_element(el)
        {
            ctx.visit(id);
        }
    }

    let cleaned_text = clean_whitespace(&ctx.text);
    let final_text = if cleaned_text.is_empty() {
        rich_text.inner_text().trim().to_owned()
    } else {
        cleaned_text
    };

    DecodedRichText {
        text: final_text,
        mentions: ctx.mentions,
        attachments: ctx.attachments,
        has_at_all: ctx.has_at_all,
    }
}

struct DecodeCtx<'a> {
    elements: &'a HashMap<String, im::RichTextElement>,
    self_user_id: &'a str,
    is_msg_encrypted: bool,
    visited: HashSet<String>,
    seen_mentions: HashSet<(String, String)>,
    text: String,
    mentions: Vec<Mention>,
    attachments: Vec<Attachment>,
    has_at_all: bool,
}

impl DecodeCtx<'_> {
    fn visit(&mut self, id: &str) {
        if !self.visited.insert(id.to_owned()) {
            return;
        }
        let Some(el) = self.elements.get(id) else {
            return;
        };

        let tag = el.tag();
        let prop_bytes = el.property();

        match tag {
            im::RichTextElementTag::RichTextTagText
            | im::RichTextElementTag::RichTextTagB
            | im::RichTextElementTag::RichTextTagI
            | im::RichTextElementTag::RichTextTagU => {
                if let Some(prop) = decode_text_property(prop_bytes) {
                    self.text.push_str(prop.content());
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagImg => {
                if let Some(prop) = decode_image_property(prop_bytes) {
                    let key = resolve_image_property_key(&prop);
                    let (v2_w, v2_h) = prop
                        .image
                        .as_ref()
                        .map(image_set_v2_dimensions)
                        .unwrap_or((None, None));
                    let width = positive_u32(prop.origin_width)
                        .or_else(|| positive_u32(prop.width))
                        .or(v2_w);
                    let height = positive_u32(prop.origin_height)
                        .or_else(|| positive_u32(prop.height))
                        .or(v2_h);
                    // 飞书 V3 CDN 普通图片均自带 `ImageSetV2.crypto` 传输元数据且服务端可透明解密，
                    // 因此仅对端到端密聊（`is_msg_encrypted`）、显式 `cipher` 或 `enc_` 键标记为加密图片。
                    let encrypted = self.is_msg_encrypted
                        || !prop.cipher.is_empty()
                        || prop.cipher_type > 0
                        || key.starts_with("enc_");
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Image,
                        media_key: key,
                        mime: None,
                        width,
                        height,
                        size: positive_u64(prop.origin_size),
                        filename: non_empty(&prop.alt),
                        encrypted,
                    });
                    if encrypted {
                        self.push_inline_token(&format!("[加密图片 #{idx}]"));
                    } else {
                        self.push_inline_token(&format!("[图片 #{idx}]"));
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagMedia => {
                if let Some(prop) = decode_media_property(prop_bytes) {
                    let cover = prop
                        .image
                        .as_ref()
                        .and_then(|c| c.origin.as_ref().or(c.middle.as_ref()));
                    let key = prop.key.trim();
                    let encrypted = self.is_msg_encrypted || key.starts_with("enc_");
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Media,
                        media_key: key.to_owned(),
                        mime: non_empty(&prop.mime),
                        width: cover.and_then(|o| positive_u32(o.width)),
                        height: cover.and_then(|o| positive_u32(o.height)),
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.name),
                        encrypted,
                    });
                    self.push_inline_token(&format!("[视频 #{idx}]"));
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagEmotion => {
                if let Some(prop) = decode_emotion_property(prop_bytes) {
                    let key = prop.key.trim().to_owned();
                    if !key.is_empty() {
                        let idx = self.push_attachment(Attachment {
                            index: 0,
                            kind: AttachmentKind::Sticker,
                            media_key: key.clone(),
                            mime: None,
                            width: None,
                            height: None,
                            size: None,
                            filename: Some(key.clone()),
                            encrypted: false,
                        });
                        self.push_inline_token(&format!("[表情 #{idx}: {key}]"));
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagAt => {
                if let Some(prop) = decode_at_property(prop_bytes) {
                    let user_id = prop.user_id().trim();
                    let is_all = user_id.eq_ignore_ascii_case("all");
                    let raw_name = prop.content().trim().trim_start_matches('@').trim();
                    let display_name = if raw_name.is_empty() {
                        if is_all {
                            "所有人".to_owned()
                        } else {
                            user_id.to_owned()
                        }
                    } else {
                        raw_name.to_owned()
                    };
                    if is_all {
                        self.has_at_all = true;
                    }
                    let is_me = !self.self_user_id.is_empty() && user_id == self.self_user_id;
                    if !user_id.is_empty() {
                        let dedup_key = (user_id.to_owned(), display_name.clone());
                        if self.seen_mentions.insert(dedup_key) {
                            self.mentions.push(Mention {
                                user_id: user_id.to_owned(),
                                name: display_name.clone(),
                                is_me,
                            });
                        }
                    }
                    self.text.push('@');
                    self.text.push_str(&display_name);
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagMention => {
                if let Some(prop) = decode_mention_property(prop_bytes) {
                    let raw_name = prop.content.trim().trim_start_matches('@').trim();
                    let uid = prop
                        .item
                        .as_ref()
                        .map(|i| i.id.trim())
                        .unwrap_or_default();
                    let display_name = if raw_name.is_empty() {
                        uid.to_owned()
                    } else {
                        raw_name.to_owned()
                    };
                    if !uid.is_empty() {
                        let is_me = !self.self_user_id.is_empty() && uid == self.self_user_id;
                        let dedup_key = (uid.to_owned(), display_name.clone());
                        if self.seen_mentions.insert(dedup_key) {
                            self.mentions.push(Mention {
                                user_id: uid.to_owned(),
                                name: display_name.clone(),
                                is_me,
                            });
                        }
                    }
                    if !display_name.is_empty() {
                        self.text.push('@');
                        self.text.push_str(&display_name);
                    }
                } else if let Some(prop) = decode_at_property(prop_bytes) {
                    let raw_name = prop.content().trim().trim_start_matches('@').trim();
                    if !raw_name.is_empty() {
                        self.text.push('@');
                        self.text.push_str(raw_name);
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagAtUserGroup => {
                if let Some(prop) = decode_at_user_group_property(prop_bytes) {
                    let name = prop.default_group_name.trim();
                    if !name.is_empty() {
                        self.text.push('@');
                        self.text.push_str(name);
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagA | im::RichTextElementTag::RichTextTagDocs => {
                if let Some(prop) = decode_anchor_property(prop_bytes) {
                    let label = non_empty(&prop.text_content)
                        .or_else(|| non_empty(prop.content()))
                        .unwrap_or_default();
                    let href = prop.href().trim();
                    match (label.is_empty(), href.is_empty()) {
                        (false, false) if label != href => {
                            self.text.push_str(&label);
                            self.text.push_str(" (");
                            self.text.push_str(href);
                            self.text.push(')');
                        }
                        (false, _) => self.text.push_str(&label),
                        (true, false) => self.text.push_str(href),
                        (true, true) => {}
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagLink => {
                if let Some(prop) = decode_link_property(prop_bytes) {
                    let url = prop.url.trim();
                    if !url.is_empty() {
                        self.text.push_str(url);
                    }
                } else if let Some(prop) = decode_anchor_property(prop_bytes) {
                    let href = prop.href().trim();
                    if !href.is_empty() {
                        self.text.push_str(href);
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagCodeBlock => {
                self.ensure_newline();
                if let Some(prop) = decode_code_block_property(prop_bytes) {
                    self.text.push_str("```");
                    self.text.push_str(code_block_v1_language_name(prop.language));
                    self.text.push('\n');
                    self.text.push_str(&prop.content);
                    if !prop.content.ends_with('\n') {
                        self.text.push('\n');
                    }
                    self.text.push_str("```");
                } else {
                    self.text.push_str("```\n");
                    self.visit_children(el);
                    if !self.text.ends_with('\n') {
                        self.text.push('\n');
                    }
                    self.text.push_str("```");
                }
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagCodeBlockV2 => {
                self.ensure_newline();
                if let Some(prop) = decode_code_block_v2_property(prop_bytes) {
                    self.text.push_str("```");
                    self.text.push_str(code_block_v2_language_name(prop.language));
                    self.text.push('\n');
                    let lines: Vec<String> = prop
                        .contents
                        .iter()
                        .map(|line| {
                            line.contents
                                .iter()
                                .map(|seg| seg.content.as_str())
                                .collect::<String>()
                        })
                        .collect();
                    let joined = lines.join("\n");
                    self.text.push_str(&joined);
                    if !joined.ends_with('\n') {
                        self.text.push('\n');
                    }
                    self.text.push_str("```");
                } else {
                    self.text.push_str("```\n");
                    self.visit_children(el);
                    if !self.text.ends_with('\n') {
                        self.text.push('\n');
                    }
                    self.text.push_str("```");
                }
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagMarkdown => {
                if let Some(prop) = decode_markdown_property(prop_bytes) {
                    if prop.is_at_all {
                        self.has_at_all = true;
                    }
                    for uid in &prop.at_user_ids {
                        let uid_str = uid.to_string();
                        let is_me =
                            !self.self_user_id.is_empty() && uid_str == self.self_user_id;
                        let dedup_key = (uid_str.clone(), uid_str.clone());
                        if self.seen_mentions.insert(dedup_key) {
                            self.mentions.push(Mention {
                                user_id: uid_str.clone(),
                                name: uid_str,
                                is_me,
                            });
                        }
                    }
                    let mut img_keys: Vec<(&String, &im::ImageSetV2)> =
                        prop.images.iter().collect();
                    img_keys.sort_by(|(a, _), (b, _)| a.cmp(b));
                    for (_, img_v2) in img_keys {
                        let key = img_v2.image_key.trim();
                        if !key.is_empty() {
                            let (width, height) = image_set_v2_dimensions(img_v2);
                            self.push_attachment(Attachment {
                                index: 0,
                                kind: AttachmentKind::Image,
                                media_key: key.to_owned(),
                                mime: None,
                                width,
                                height,
                                size: None,
                                filename: None,
                                encrypted: self.is_msg_encrypted || key.starts_with("enc_"),
                            });
                        }
                    }
                    if !prop.content.is_empty() {
                        self.ensure_newline();
                        self.text.push_str(&prop.content);
                        self.ensure_newline();
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagCode => {
                if let Some(prop) = decode_text_property(prop_bytes) {
                    self.text.push('`');
                    self.text.push_str(prop.content());
                    self.text.push('`');
                } else if !el.child_ids.is_empty() {
                    self.text.push('`');
                    self.visit_children(el);
                    self.text.push('`');
                }
            }
            im::RichTextElementTag::RichTextTagHr => {
                self.ensure_newline();
                self.text.push_str("---");
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagQuote => {
                self.ensure_newline();
                self.text.push_str("> ");
                self.visit_children(el);
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagLi => {
                self.ensure_newline();
                self.text.push_str("- ");
                self.visit_children(el);
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagP
            | im::RichTextElementTag::RichTextTagFigure
            | im::RichTextElementTag::RichTextTagDiv
            | im::RichTextElementTag::RichTextTagH1
            | im::RichTextElementTag::RichTextTagH2
            | im::RichTextElementTag::RichTextTagH3
            | im::RichTextElementTag::RichTextTagH4
            | im::RichTextElementTag::RichTextTagH5
            | im::RichTextElementTag::RichTextTagH6
            | im::RichTextElementTag::RichTextTagUl
            | im::RichTextElementTag::RichTextTagOl
            | im::RichTextElementTag::RichTextTagTable
            | im::RichTextElementTag::RichTextTagTableRow => {
                self.ensure_newline();
                if let Some(prop) = decode_text_property(prop_bytes) {
                    self.text.push_str(prop.content());
                }
                self.visit_children(el);
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagTableCell => {
                if !self.text.is_empty() && !self.text.ends_with('\n') && !self.text.ends_with(' ') {
                    self.text.push_str(" | ");
                }
                if let Some(prop) = decode_text_property(prop_bytes) {
                    self.text.push_str(prop.content());
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagButton
            | im::RichTextElementTag::RichTextTagTime
            | im::RichTextElementTag::RichTextTagReaction
            | im::RichTextElementTag::RichTextTagUnknown => {
                if let Some(prop) = decode_text_property(prop_bytes) {
                    self.text.push_str(prop.content());
                }
                self.visit_children(el);
            }
        }
    }

    fn visit_children(&mut self, el: &im::RichTextElement) {
        for child_id in &el.child_ids {
            self.visit(child_id);
        }
    }

    fn push_attachment(&mut self, mut attachment: Attachment) -> u32 {
        if !attachment.media_key.is_empty()
            && let Some(existing) = self
                .attachments
                .iter()
                .find(|a| a.kind == attachment.kind && a.media_key == attachment.media_key)
        {
            return existing.index;
        }
        let idx = (self.attachments.len() as u32) + 1;
        attachment.index = idx;
        self.attachments.push(attachment);
        idx
    }

    fn push_inline_token(&mut self, token: &str) {
        if let Some(last) = self.text.chars().last()
            && !last.is_whitespace()
            && last != '\n'
        {
            self.text.push(' ');
        }
        self.text.push_str(token);
    }

    fn ensure_newline(&mut self) {
        if !self.text.is_empty() && !self.text.ends_with('\n') {
            self.text.push('\n');
        }
    }
}

fn is_media_element(el: &im::RichTextElement) -> bool {
    matches!(
        el.tag(),
        im::RichTextElementTag::RichTextTagImg
            | im::RichTextElementTag::RichTextTagMedia
            | im::RichTextElementTag::RichTextTagEmotion
    )
}

pub(crate) fn image_set_v2_dimensions(v2: &im::ImageSetV2) -> (Option<u32>, Option<u32>) {
    // 优先采用 ORIGIN(1) 原始裁剪属性，其次取首个具备有效宽高的条目。
    let preferred = v2
        .images
        .iter()
        .find(|item| {
            item.crop_type == 1
                && item
                    .attribute
                    .as_ref()
                    .is_some_and(|a| a.width > 0 && a.height > 0)
        })
        .or_else(|| {
            v2.images.iter().find(|item| {
                item.attribute
                    .as_ref()
                    .is_some_and(|a| a.width > 0 && a.height > 0)
            })
        });
    match preferred.and_then(|item| item.attribute.as_ref()) {
        Some(attr) => (
            (attr.width > 0).then_some(attr.width),
            (attr.height > 0).then_some(attr.height),
        ),
        None => (None, None),
    }
}

fn resolve_image_property_key(prop: &im::ImageProperty) -> String {
    non_empty(&prop.origin_key)
        .or_else(|| prop.image.as_ref().and_then(|v2| non_empty(&v2.image_key)))
        .or_else(|| non_empty(&prop.middle_key))
        .or_else(|| non_empty(&prop.thumb_key))
        .or_else(|| non_empty(&prop.token))
        .unwrap_or_default()
}

fn decode_text_property(raw: &[u8]) -> Option<im::TextProperty> {
    if raw.is_empty() {
        return None;
    }
    im::TextProperty::decode(raw)
        .ok()
        .filter(|p| !p.content().is_empty())
}

fn decode_at_property(raw: &[u8]) -> Option<im::AtProperty> {
    if raw.is_empty() {
        return None;
    }
    im::AtProperty::decode(raw).ok()
}

fn decode_at_user_group_property(raw: &[u8]) -> Option<im::AtUserGroupProperty> {
    if raw.is_empty() {
        return None;
    }
    im::AtUserGroupProperty::decode(raw).ok()
}

fn decode_mention_property(raw: &[u8]) -> Option<im::MentionProperty> {
    if raw.is_empty() {
        return None;
    }
    im::MentionProperty::decode(raw)
        .ok()
        .filter(|p| p.item.is_some() || !p.content.is_empty())
}

fn decode_image_property(raw: &[u8]) -> Option<im::ImageProperty> {
    if raw.is_empty() {
        return None;
    }
    im::ImageProperty::decode(raw).ok()
}

fn decode_media_property(raw: &[u8]) -> Option<im::MediaProperty> {
    if raw.is_empty() {
        return None;
    }
    im::MediaProperty::decode(raw).ok()
}

fn decode_anchor_property(raw: &[u8]) -> Option<im::AnchorProperty> {
    if raw.is_empty() {
        return None;
    }
    im::AnchorProperty::decode(raw).ok()
}

fn decode_link_property(raw: &[u8]) -> Option<im::LinkProperty> {
    if raw.is_empty() {
        return None;
    }
    im::LinkProperty::decode(raw)
        .ok()
        .filter(|p| !p.url.trim().is_empty())
}

fn decode_emotion_property(raw: &[u8]) -> Option<im::EmotionProperty> {
    if raw.is_empty() {
        return None;
    }
    im::EmotionProperty::decode(raw).ok()
}

fn decode_code_block_property(raw: &[u8]) -> Option<im::CodeBlockProperty> {
    if raw.is_empty() {
        return None;
    }
    im::CodeBlockProperty::decode(raw).ok()
}

fn decode_code_block_v2_property(raw: &[u8]) -> Option<im::CodeBlockV2Property> {
    if raw.is_empty() {
        return None;
    }
    im::CodeBlockV2Property::decode(raw)
        .ok()
        .filter(|p| !p.contents.is_empty())
}

fn decode_markdown_property(raw: &[u8]) -> Option<im::MarkdownProperty> {
    if raw.is_empty() {
        return None;
    }
    im::MarkdownProperty::decode(raw).ok()
}

fn code_block_v1_language_name(lang: i32) -> &'static str {
    match lang {
        0 => "javascript",
        1 => "apache",
        2 => "bash",
        3 => "csharp",
        4 => "cpp",
        5 => "coffeescript",
        6 => "html",
        7 => "xml",
        8 => "http",
        9 => "json",
        10 => "java",
        11 => "makefile",
        12 => "markdown",
        13 => "nginx",
        14 => "objc",
        15 => "php",
        16 => "perl",
        17 => "python",
        18 => "ruby",
        19 => "sql",
        20 => "shell",
        21 => "go",
        22 => "scss",
        23 => "lua",
        24 => "django",
        25 => "kotlin",
        _ => "",
    }
}

fn code_block_v2_language_name(lang: i32) -> &'static str {
    match lang {
        6 => "bash",
        7 => "csharp",
        8 => "cpp",
        9 => "c",
        12 => "css",
        19 => "dockerfile",
        23 => "go",
        26 => "html",
        30 => "json",
        31 => "java",
        32 => "javascript",
        34 => "kotlin",
        40 => "markdown",
        44 => "php",
        46 => "powershell",
        48 => "python",
        51 => "ruby",
        52 => "rust",
        55 => "shell",
        56 => "sql",
        60 => "typescript",
        64 => "xml",
        65 => "yaml",
        _ => "",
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

fn clean_whitespace(input: &str) -> String {
    let mut lines = Vec::new();
    let mut prev_blank = false;
    for raw_line in input.lines() {
        let trimmed = raw_line.trim_end();
        if trimmed.is_empty() {
            if !prev_blank && !lines.is_empty() {
                lines.push(String::new());
                prev_blank = true;
            }
        } else {
            lines.push(trimmed.to_owned());
            prev_blank = false;
        }
    }
    while lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    lines.join("\n")
}
