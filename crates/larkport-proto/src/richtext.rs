use std::collections::{HashMap, HashSet};

use larkport_types::{Attachment, AttachmentKind, Mention};
use prost::Message as _;

use crate::im;

/// Result of decoding an [`im::RichText`] tree/flat element graph.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DecodedRichText {
    pub text: String,
    pub mentions: Vec<Mention>,
    pub attachments: Vec<Attachment>,
    pub has_at_all: bool,
}

/// Decodes a [`im::RichText`] into clean plain text, mentions, and ALL embedded
/// images/videos/files/stickers (preserving multi-image ordering without dropping any media).
#[must_use]
pub fn decode_rich_text(rich_text: &im::RichText) -> DecodedRichText {
    decode_rich_text_with_self(rich_text, "")
}

/// Variant of [`decode_rich_text`] that marks `Mention::is_me` when `self_user_id` matches.
#[must_use]
pub fn decode_rich_text_with_self(
    rich_text: &im::RichText,
    self_user_id: &str,
) -> DecodedRichText {
    if rich_text.elements.is_empty() {
        return DecodedRichText {
            text: rich_text.inner_text.trim().to_owned(),
            ..Default::default()
        };
    }

    let mut ctx = DecodeCtx {
        elements: &rich_text.elements,
        self_user_id,
        visited: HashSet::new(),
        seen_media_keys: HashSet::new(),
        seen_mentions: HashSet::new(),
        text: String::new(),
        mentions: Vec::new(),
        attachments: Vec::new(),
        has_at_all: false,
    };

    // 1. Traverse declared root element_ids in document order.
    if !rich_text.element_ids.is_empty() {
        for id in &rich_text.element_ids {
            ctx.visit(id);
        }
    } else {
        // Fallback when element_ids is empty: visit deterministic sorted keys that are not referenced as children.
        let child_set: HashSet<&str> = rich_text
            .elements
            .values()
            .flat_map(|el| el.child_ids.iter().map(String::as_str))
            .collect();
        let mut roots: Vec<&String> = rich_text
            .elements
            .keys()
            .filter(|k| !child_set.contains(k.as_str()))
            .collect();
        roots.sort();
        if roots.is_empty() {
            roots = rich_text.elements.keys().collect();
            roots.sort();
        }
        for id in roots {
            ctx.visit(id);
        }
    }

    // 2. Sweep index arrays (`image_ids`, `media_ids`, `at_ids`, `anchor_ids`, `docs_ids`)
    //    so flat/unreferenced embedded media or mentions are NEVER dropped.
    for id in rich_text
        .image_ids
        .iter()
        .chain(&rich_text.media_ids)
        .chain(&rich_text.at_ids)
        .chain(&rich_text.anchor_ids)
        .chain(&rich_text.docs_ids)
    {
        if !ctx.visited.contains(id.as_str()) {
            ctx.visit(id);
        }
    }

    // 3. Final sweep over any unvisited elements in `elements` map that hold media/attachments.
    let mut remaining: Vec<&String> = rich_text
        .elements
        .keys()
        .filter(|k| !ctx.visited.contains(k.as_str()))
        .collect();
    remaining.sort();
    for id in remaining {
        if let Some(el) = rich_text.elements.get(id)
            && is_media_element(el)
        {
            ctx.visit(id);
        }
    }

    let cleaned_text = clean_whitespace(&ctx.text);
    let final_text = if cleaned_text.is_empty() {
        rich_text.inner_text.trim().to_owned()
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
    visited: HashSet<String>,
    seen_media_keys: HashSet<String>,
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

        let tag = im::RichTextElementTag::try_from(el.tag)
            .unwrap_or(im::RichTextElementTag::RichTextTagUnknown);

        match tag {
            im::RichTextElementTag::RichTextTagText => {
                if let Some(prop) = resolve_text_property(el) {
                    self.text.push_str(&prop.content);
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagImg => {
                if let Some(prop) = resolve_image_property(el) {
                    let key = prop.origin_key.trim().to_owned();
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Image,
                        media_key: key,
                        mime: non_empty(&prop.mime),
                        width: positive_u32(prop.origin_width),
                        height: positive_u32(prop.origin_height),
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.alt),
                        encrypted: false,
                    });
                    self.push_inline_token(&format!("[图片 #{idx}]"));
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagMedia => {
                if let Some(prop) = resolve_media_property(el) {
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Media,
                        media_key: prop.key.trim().to_owned(),
                        mime: non_empty(&prop.mime),
                        width: prop
                            .cover
                            .as_ref()
                            .and_then(|c| c.origin.as_ref())
                            .and_then(|o| positive_u32(o.width)),
                        height: prop
                            .cover
                            .as_ref()
                            .and_then(|c| c.origin.as_ref())
                            .and_then(|o| positive_u32(o.height)),
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.name),
                        encrypted: prop.encrypted,
                    });
                    self.push_inline_token(&format!("[视频 #{idx}]"));
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagFile => {
                if let Some(prop) = resolve_file_property(el) {
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::File,
                        media_key: prop.key.trim().to_owned(),
                        mime: non_empty(&prop.mime),
                        width: None,
                        height: None,
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.name),
                        encrypted: prop.encrypted,
                    });
                    self.push_inline_token(&format!("[文件 #{idx}]"));
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagEmotion => {
                if let Some(prop) = resolve_emotion_property(el) {
                    let key = prop.key.trim().to_owned();
                    let desc = prop.description.trim();
                    if !key.is_empty() {
                        let idx = self.push_attachment(Attachment {
                            index: 0,
                            kind: AttachmentKind::Sticker,
                            media_key: key,
                            mime: None,
                            width: None,
                            height: None,
                            size: None,
                            filename: non_empty(desc),
                            encrypted: false,
                        });
                        if desc.is_empty() {
                            self.push_inline_token(&format!("[表情 #{idx}]"));
                        } else {
                            self.push_inline_token(&format!("[表情 #{idx}: {desc}]"));
                        }
                    } else if !desc.is_empty() {
                        self.text.push_str(desc);
                    }
                }
                self.visit_children(el);
            }
            im::RichTextElementTag::RichTextTagAt | im::RichTextElementTag::RichTextTagMention => {
                if let Some(prop) = resolve_at_property(el) {
                    let raw_name = prop.at_content.trim().trim_start_matches('@').trim();
                    let display_name = if raw_name.is_empty() {
                        if prop.is_all {
                            "所有人".to_owned()
                        } else {
                            prop.user_id.clone()
                        }
                    } else {
                        raw_name.to_owned()
                    };
                    if prop.is_all || prop.user_id.eq_ignore_ascii_case("all") {
                        self.has_at_all = true;
                    }
                    let is_me =
                        !self.self_user_id.is_empty() && prop.user_id == self.self_user_id;
                    if !prop.user_id.is_empty() || prop.is_all {
                        let uid = if prop.user_id.is_empty() {
                            "all".to_owned()
                        } else {
                            prop.user_id.clone()
                        };
                        let dedup_key = (uid.clone(), display_name.clone());
                        if self.seen_mentions.insert(dedup_key) {
                            self.mentions.push(Mention {
                                user_id: uid,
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
            im::RichTextElementTag::RichTextTagA
            | im::RichTextElementTag::RichTextTagLink
            | im::RichTextElementTag::RichTextTagDocs => {
                if let Some(prop) = resolve_anchor_property(el) {
                    let label = non_empty(&prop.text_content)
                        .or_else(|| non_empty(&prop.content))
                        .unwrap_or_default();
                    let href = prop.href.trim();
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
            im::RichTextElementTag::RichTextTagCodeBlock => {
                self.ensure_newline();
                if let Some(prop) = resolve_code_block_property(el) {
                    self.text.push_str("```");
                    self.text.push_str(prop.language.trim());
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
            im::RichTextElementTag::RichTextTagCode => {
                if let Some(prop) = resolve_text_property(el) {
                    self.text.push('`');
                    self.text.push_str(&prop.content);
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
            | im::RichTextElementTag::RichTextTagUl
            | im::RichTextElementTag::RichTextTagOl => {
                self.ensure_newline();
                if let Some(prop) = resolve_text_property(el) {
                    self.text.push_str(&prop.content);
                }
                self.visit_children(el);
                self.ensure_newline();
            }
            im::RichTextElementTag::RichTextTagB
            | im::RichTextElementTag::RichTextTagI
            | im::RichTextElementTag::RichTextTagU
            | im::RichTextElementTag::RichTextTagUnknown => {
                // Unknown or inline formatting tags: check typed fallback properties first, then traverse children.
                if let Some(prop) = &el.image_property {
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Image,
                        media_key: prop.origin_key.trim().to_owned(),
                        mime: non_empty(&prop.mime),
                        width: positive_u32(prop.origin_width),
                        height: positive_u32(prop.origin_height),
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.alt),
                        encrypted: false,
                    });
                    self.push_inline_token(&format!("[图片 #{idx}]"));
                } else if let Some(prop) = &el.media_property {
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::Media,
                        media_key: prop.key.trim().to_owned(),
                        mime: non_empty(&prop.mime),
                        width: None,
                        height: None,
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.name),
                        encrypted: prop.encrypted,
                    });
                    self.push_inline_token(&format!("[视频 #{idx}]"));
                } else if let Some(prop) = &el.file_property {
                    let idx = self.push_attachment(Attachment {
                        index: 0,
                        kind: AttachmentKind::File,
                        media_key: prop.key.trim().to_owned(),
                        mime: non_empty(&prop.mime),
                        width: None,
                        height: None,
                        size: positive_u64(prop.size),
                        filename: non_empty(&prop.name),
                        encrypted: prop.encrypted,
                    });
                    self.push_inline_token(&format!("[文件 #{idx}]"));
                } else if let Some(prop) = resolve_text_property(el) {
                    self.text.push_str(&prop.content);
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
        if !attachment.media_key.is_empty() {
            self.seen_media_keys.insert(attachment.media_key.clone());
        }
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
        im::RichTextElementTag::try_from(el.tag).ok(),
        Some(
            im::RichTextElementTag::RichTextTagImg
                | im::RichTextElementTag::RichTextTagMedia
                | im::RichTextElementTag::RichTextTagFile
                | im::RichTextElementTag::RichTextTagEmotion
        )
    ) || el.image_property.is_some()
        || el.media_property.is_some()
        || el.file_property.is_some()
        || el.emotion_property.is_some()
}

fn resolve_text_property(el: &im::RichTextElement) -> Option<im::TextProperty> {
    if let Some(prop) = &el.text_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::TextProperty::decode(el.property.as_slice())
        && !prop.content.is_empty()
    {
        return Some(prop);
    }
    None
}

fn resolve_at_property(el: &im::RichTextElement) -> Option<im::AtProperty> {
    if let Some(prop) = &el.at_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::AtProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_image_property(el: &im::RichTextElement) -> Option<im::ImageProperty> {
    if let Some(prop) = &el.image_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::ImageProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_media_property(el: &im::RichTextElement) -> Option<im::MediaProperty> {
    if let Some(prop) = &el.media_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::MediaProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_anchor_property(el: &im::RichTextElement) -> Option<im::AnchorProperty> {
    if let Some(prop) = &el.anchor_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::AnchorProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_emotion_property(el: &im::RichTextElement) -> Option<im::EmotionProperty> {
    if let Some(prop) = &el.emotion_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::EmotionProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_file_property(el: &im::RichTextElement) -> Option<im::FileProperty> {
    if let Some(prop) = &el.file_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::FileProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
}

fn resolve_code_block_property(el: &im::RichTextElement) -> Option<im::CodeBlockProperty> {
    if let Some(prop) = &el.code_block_property {
        return Some(prop.clone());
    }
    if !el.property.is_empty()
        && let Ok(prop) = im::CodeBlockProperty::decode(el.property.as_slice())
    {
        return Some(prop);
    }
    None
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
