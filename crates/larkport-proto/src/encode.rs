use std::collections::{HashMap, HashSet};

use larkport_types::{LarkPortError, Result, SendContent, SendMention};
use prost::Message as _;

use crate::im;

/// Encodes an outbound [`SendContent`] into a protobuf [`im::PutMessageRequest`].
///
/// Supports `Text`, `Markdown` (converted to RichText post with real `@` mentions),
/// `Image` (by `media_key`), and `File` (with filename/size/mime metadata).
pub fn encode_send_message_request(
    chat_id: &str,
    content: &SendContent,
    cid: &str,
    root_id: Option<&str>,
    parent_id: Option<&str>,
    is_thread_chat: bool,
) -> Result<im::PutMessageRequest> {
    let chat_id = chat_id.trim();
    if chat_id.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "chat_id must not be empty".to_owned(),
        ));
    }
    let cid = cid.trim();
    if cid.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "cid must not be empty".to_owned(),
        ));
    }

    let (message_type, content_bytes) = match content {
        SendContent::Text { text, mentions } => {
            let rich_text = build_plain_rich_text(text, mentions);
            let body = im::TextContent {
                rich_text: Some(rich_text),
                text: text.clone(),
            };
            (im::MessageType::Text as i32, body.encode_to_vec())
        }
        SendContent::Markdown {
            text,
            title,
            mentions,
        } => {
            let rich_text = markdown_to_rich_text(text, mentions);
            let body = im::PostContent {
                title: title.clone().unwrap_or_default(),
                rich_text: Some(rich_text),
                is_group_announcement: false,
            };
            (im::MessageType::Post as i32, body.encode_to_vec())
        }
        SendContent::Image { media_key } => {
            let key = media_key.trim();
            if key.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "image media_key must not be empty".to_owned(),
                ));
            }
            let body = im::ImageContent {
                image: Some(im::ImageSet {
                    key: key.to_owned(),
                    origin: Some(im::ImageMeta {
                        key: key.to_owned(),
                        ..Default::default()
                    }),
                    thumbnail: None,
                    middle: None,
                }),
            };
            (im::MessageType::Image as i32, body.encode_to_vec())
        }
        SendContent::File {
            media_key,
            filename,
            size,
            mime,
        } => {
            let key = media_key.trim();
            let name = filename.trim();
            if key.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "file media_key must not be empty".to_owned(),
                ));
            }
            if name.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "file filename must not be empty".to_owned(),
                ));
            }
            let body = im::FileContent {
                key: key.to_owned(),
                name: name.to_owned(),
                size: i64::try_from(size.unwrap_or(0)).unwrap_or(i64::MAX),
                mime: mime
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("application/octet-stream")
                    .to_owned(),
                source: 0,
                encrypted: false,
            };
            (im::MessageType::File as i32, body.encode_to_vec())
        }
    };

    let resolved_root = root_id.map(str::trim).filter(|s| !s.is_empty());
    let resolved_parent = parent_id.map(str::trim).filter(|s| !s.is_empty());
    let thread_id = if is_thread_chat {
        resolved_root.or(resolved_parent).unwrap_or_default()
    } else {
        ""
    };

    Ok(im::PutMessageRequest {
        message_type,
        content: content_bytes,
        chat_id: chat_id.to_owned(),
        root_id: resolved_root.unwrap_or_default().to_owned(),
        parent_id: resolved_parent.unwrap_or_default().to_owned(),
        cid: cid.to_owned(),
        is_anonymous: false,
        thread_id: thread_id.to_owned(),
    })
}

/// Converts plain text + explicit mentions into a structured [`im::RichText`].
#[must_use]
pub fn build_plain_rich_text(text: &str, mentions: &[SendMention]) -> im::RichText {
    let mut builder = RichTextBuilder::new();
    let mut used_mentions = HashSet::new();

    let lines: Vec<&str> = text.split('\n').collect();
    for (idx, line) in lines.iter().enumerate() {
        let mut child_ids = Vec::new();
        if idx == 0 {
            for m in mentions {
                let needle = format!("@{}", m.name);
                if !text.contains(&needle) {
                    child_ids.push(builder.add_at(m));
                    child_ids.push(builder.add_text(" "));
                    used_mentions.insert(m.user_id.clone());
                }
            }
        }
        builder.push_text_with_mentions(line, mentions, &mut used_mentions, &mut child_ids);
        let p_id = builder.add_block(im::RichTextElementTag::RichTextTagP, child_ids);
        builder.root_ids.push(p_id);
    }

    builder.finish()
}

/// Converts Markdown text + explicit mentions into a Feishu [`im::RichText`] tree.
///
/// Supports headings (`#`, `##`, `###`), fenced code blocks, blockquotes, horizontal rules,
/// unordered/ordered lists, inline bold/italic/code/links, and real `@` mention nodes.
#[must_use]
pub fn markdown_to_rich_text(markdown: &str, mentions: &[SendMention]) -> im::RichText {
    let mut builder = RichTextBuilder::new();
    let mut used_mentions = HashSet::new();

    // Prepend any explicit mentions not referenced verbatim as `@name` in markdown.
    let missing_mentions: Vec<&SendMention> = mentions
        .iter()
        .filter(|m| !markdown.contains(&format!("@{}", m.name)))
        .collect();
    if !missing_mentions.is_empty() {
        let mut mention_children = Vec::new();
        for (i, m) in missing_mentions.iter().enumerate() {
            if i > 0 {
                mention_children.push(builder.add_text(" "));
            }
            mention_children.push(builder.add_at(m));
            used_mentions.insert(m.user_id.clone());
        }
        let p_id = builder.add_block(im::RichTextElementTag::RichTextTagP, mention_children);
        builder.root_ids.push(p_id);
    }

    let lines: Vec<&str> = markdown.lines().collect();
    let mut idx = 0;
    while idx < lines.len() {
        let line = lines[idx];
        let trimmed = line.trim();

        if trimmed.is_empty() {
            idx += 1;
            continue;
        }

        // Fenced code block ```lang ... ```
        if let Some(lang) = trimmed.strip_prefix("```") {
            let language = lang.trim().to_owned();
            idx += 1;
            let mut code_lines = Vec::new();
            while idx < lines.len() && !lines[idx].trim_start().starts_with("```") {
                code_lines.push(lines[idx]);
                idx += 1;
            }
            if idx < lines.len() {
                idx += 1; // skip closing fence
            }
            let code_id = builder.add_code_block(&language, &code_lines.join("\n"));
            builder.root_ids.push(code_id);
            continue;
        }

        // Horizontal rule
        if trimmed == "---" || trimmed == "***" || trimmed == "___" {
            let hr_id = builder.add_block(im::RichTextElementTag::RichTextTagHr, Vec::new());
            builder.root_ids.push(hr_id);
            idx += 1;
            continue;
        }

        // Headings
        if let Some(rest) = trimmed.strip_prefix("### ") {
            let children = builder.parse_inline(rest, mentions, &mut used_mentions);
            let h_id = builder.add_block(im::RichTextElementTag::RichTextTagH3, children);
            builder.root_ids.push(h_id);
            idx += 1;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("## ") {
            let children = builder.parse_inline(rest, mentions, &mut used_mentions);
            let h_id = builder.add_block(im::RichTextElementTag::RichTextTagH2, children);
            builder.root_ids.push(h_id);
            idx += 1;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("# ") {
            let children = builder.parse_inline(rest, mentions, &mut used_mentions);
            let h_id = builder.add_block(im::RichTextElementTag::RichTextTagH1, children);
            builder.root_ids.push(h_id);
            idx += 1;
            continue;
        }

        // Blockquote
        if let Some(rest) = trimmed.strip_prefix("> ") {
            let children = builder.parse_inline(rest, mentions, &mut used_mentions);
            let q_id = builder.add_block(im::RichTextElementTag::RichTextTagQuote, children);
            builder.root_ids.push(q_id);
            idx += 1;
            continue;
        }

        // Unordered list
        if is_unordered_list_item(trimmed) {
            let mut list_items = Vec::new();
            while idx < lines.len() && is_unordered_list_item(lines[idx].trim()) {
                let rest = &lines[idx].trim()[2..];
                let children = builder.parse_inline(rest, mentions, &mut used_mentions);
                list_items.push(builder.add_block(im::RichTextElementTag::RichTextTagLi, children));
                idx += 1;
            }
            let ul_id = builder.add_block(im::RichTextElementTag::RichTextTagUl, list_items);
            builder.root_ids.push(ul_id);
            continue;
        }

        // Ordered list
        if strip_ordered_list_prefix(trimmed).is_some() {
            let mut list_items = Vec::new();
            while idx < lines.len()
                && let Some(rest) = strip_ordered_list_prefix(lines[idx].trim())
            {
                let children = builder.parse_inline(rest, mentions, &mut used_mentions);
                list_items.push(builder.add_block(im::RichTextElementTag::RichTextTagLi, children));
                idx += 1;
            }
            let ol_id = builder.add_block(im::RichTextElementTag::RichTextTagOl, list_items);
            builder.root_ids.push(ol_id);
            continue;
        }

        // Standard paragraph line
        let children = builder.parse_inline(line, mentions, &mut used_mentions);
        let p_id = builder.add_block(im::RichTextElementTag::RichTextTagP, children);
        builder.root_ids.push(p_id);
        idx += 1;
    }

    builder.finish()
}

struct RichTextBuilder {
    next_id: u32,
    root_ids: Vec<String>,
    elements: HashMap<String, im::RichTextElement>,
    at_ids: Vec<String>,
    anchor_ids: Vec<String>,
    plain_parts: Vec<String>,
}

impl RichTextBuilder {
    fn new() -> Self {
        Self {
            next_id: 1,
            root_ids: Vec::new(),
            elements: HashMap::new(),
            at_ids: Vec::new(),
            anchor_ids: Vec::new(),
            plain_parts: Vec::new(),
        }
    }

    fn alloc_id(&mut self) -> String {
        let id = format!("el_{}", self.next_id);
        self.next_id += 1;
        id
    }

    fn add_text(&mut self, text: &str) -> String {
        let id = self.alloc_id();
        let prop = im::TextProperty {
            content: text.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(text.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: im::RichTextElementTag::RichTextTagText as i32,
                property: prop_bytes,
                text_property: Some(prop),
                ..Default::default()
            },
        );
        id
    }

    fn add_at(&mut self, mention: &SendMention) -> String {
        let id = self.alloc_id();
        let is_all = mention.user_id.eq_ignore_ascii_case("all");
        let at_content = if mention.name.starts_with('@') {
            mention.name.clone()
        } else {
            format!("@{}", mention.name)
        };
        let prop = im::AtProperty {
            at_content: at_content.clone(),
            user_id: mention.user_id.clone(),
            is_anonymous: false,
            is_all,
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(at_content);
        self.at_ids.push(id.clone());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: im::RichTextElementTag::RichTextTagAt as i32,
                property: prop_bytes,
                at_property: Some(prop),
                ..Default::default()
            },
        );
        id
    }

    fn add_link(&mut self, label: &str, href: &str) -> String {
        let id = self.alloc_id();
        let prop = im::AnchorProperty {
            href: href.to_owned(),
            content: label.to_owned(),
            text_content: label.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(label.to_owned());
        self.anchor_ids.push(id.clone());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: im::RichTextElementTag::RichTextTagA as i32,
                property: prop_bytes,
                anchor_property: Some(prop),
                ..Default::default()
            },
        );
        id
    }

    fn add_inline_code(&mut self, code: &str) -> String {
        let id = self.alloc_id();
        let prop = im::TextProperty {
            content: code.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(code.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: im::RichTextElementTag::RichTextTagCode as i32,
                property: prop_bytes,
                text_property: Some(prop),
                ..Default::default()
            },
        );
        id
    }

    fn add_styled_text(&mut self, tag: im::RichTextElementTag, text: &str) -> String {
        let child = self.add_text(text);
        self.add_block(tag, vec![child])
    }

    fn add_code_block(&mut self, language: &str, content: &str) -> String {
        let id = self.alloc_id();
        let prop = im::CodeBlockProperty {
            language: language.to_owned(),
            content: content.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(content.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: im::RichTextElementTag::RichTextTagCodeBlock as i32,
                property: prop_bytes,
                code_block_property: Some(prop),
                ..Default::default()
            },
        );
        id
    }

    fn add_block(&mut self, tag: im::RichTextElementTag, child_ids: Vec<String>) -> String {
        let id = self.alloc_id();
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: tag as i32,
                child_ids,
                ..Default::default()
            },
        );
        id
    }

    fn push_text_with_mentions(
        &mut self,
        segment: &str,
        mentions: &[SendMention],
        used_mentions: &mut HashSet<String>,
        out: &mut Vec<String>,
    ) {
        if segment.is_empty() {
            return;
        }
        if mentions.is_empty() {
            out.push(self.add_text(segment));
            return;
        }

        let mut remaining = segment;
        while !remaining.is_empty() {
            let mut best: Option<(usize, usize, &SendMention)> = None;
            for m in mentions {
                if m.name.is_empty() {
                    continue;
                }
                let needle = format!("@{}", m.name);
                if let Some(pos) = remaining.find(&needle) {
                    let replace = match best {
                        None => true,
                        Some((best_pos, best_len, _)) => {
                            pos < best_pos || (pos == best_pos && needle.len() > best_len)
                        }
                    };
                    if replace {
                        best = Some((pos, needle.len(), m));
                    }
                }
            }

            let Some((pos, len, mention)) = best else {
                out.push(self.add_text(remaining));
                break;
            };

            if pos > 0 {
                out.push(self.add_text(&remaining[..pos]));
            }
            out.push(self.add_at(mention));
            used_mentions.insert(mention.user_id.clone());
            remaining = &remaining[pos + len..];
        }
    }

    fn parse_inline(
        &mut self,
        input: &str,
        mentions: &[SendMention],
        used_mentions: &mut HashSet<String>,
    ) -> Vec<String> {
        let mut out = Vec::new();
        let mut rest = input;

        while !rest.is_empty() {
            // Find earliest inline markdown token: `code`, **bold**, *italic*, [label](href)
            let next_pos = find_next_inline_token(rest);
            let Some((pos, token)) = next_pos else {
                self.push_text_with_mentions(rest, mentions, used_mentions, &mut out);
                break;
            };

            if pos > 0 {
                self.push_text_with_mentions(&rest[..pos], mentions, used_mentions, &mut out);
            }

            match token {
                InlineToken::Code { content, total_len } => {
                    out.push(self.add_inline_code(content));
                    rest = &rest[pos + total_len..];
                }
                InlineToken::Bold { content, total_len } => {
                    out.push(self.add_styled_text(im::RichTextElementTag::RichTextTagB, content));
                    rest = &rest[pos + total_len..];
                }
                InlineToken::Italic { content, total_len } => {
                    out.push(self.add_styled_text(im::RichTextElementTag::RichTextTagI, content));
                    rest = &rest[pos + total_len..];
                }
                InlineToken::Link {
                    label,
                    href,
                    total_len,
                } => {
                    out.push(self.add_link(label, href));
                    rest = &rest[pos + total_len..];
                }
            }
        }

        out
    }

    fn finish(self) -> im::RichText {
        im::RichText {
            element_ids: self.root_ids,
            inner_text: self.plain_parts.join(""),
            elements: self.elements,
            image_ids: Vec::new(),
            at_ids: self.at_ids,
            anchor_ids: self.anchor_ids,
            media_ids: Vec::new(),
            docs_ids: Vec::new(),
        }
    }
}

enum InlineToken<'a> {
    Code {
        content: &'a str,
        total_len: usize,
    },
    Bold {
        content: &'a str,
        total_len: usize,
    },
    Italic {
        content: &'a str,
        total_len: usize,
    },
    Link {
        label: &'a str,
        href: &'a str,
        total_len: usize,
    },
}

fn find_next_inline_token(s: &str) -> Option<(usize, InlineToken<'_>)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'`' => {
                if let Some(end) = s[i + 1..].find('`')
                    && end > 0
                {
                    let content = &s[i + 1..i + 1 + end];
                    return Some((
                        i,
                        InlineToken::Code {
                            content,
                            total_len: end + 2,
                        },
                    ));
                }
            }
            b'*' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    if let Some(end) = s[i + 2..].find("**")
                        && end > 0
                    {
                        let content = &s[i + 2..i + 2 + end];
                        return Some((
                            i,
                            InlineToken::Bold {
                                content,
                                total_len: end + 4,
                            },
                        ));
                    }
                } else if let Some(end) = s[i + 1..].find('*')
                    && end > 0
                {
                    let content = &s[i + 1..i + 1 + end];
                    return Some((
                        i,
                        InlineToken::Italic {
                            content,
                            total_len: end + 2,
                        },
                    ));
                }
            }
            b'[' => {
                if let Some(mid) = s[i + 1..].find("](") {
                    let href_start = i + 1 + mid + 2;
                    if let Some(close) = s[href_start..].find(')')
                        && mid > 0
                        && close > 0
                    {
                        let label = &s[i + 1..i + 1 + mid];
                        let href = &s[href_start..href_start + close];
                        return Some((
                            i,
                            InlineToken::Link {
                                label,
                                href,
                                total_len: (href_start + close + 1) - i,
                            },
                        ));
                    }
                }
            }
            _ => {}
        }
        // Advance to next UTF-8 char boundary.
        let ch_len = s[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
    }
    None
}

fn is_unordered_list_item(trimmed: &str) -> bool {
    trimmed.starts_with("- ") || trimmed.starts_with("* ")
}

fn strip_ordered_list_prefix(trimmed: &str) -> Option<&str> {
    let dot_idx = trimmed.find(". ")?;
    if dot_idx == 0 || !trimmed[..dot_idx].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(&trimmed[dot_idx + 2..])
}
