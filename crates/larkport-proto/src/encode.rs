use std::collections::{HashMap, HashSet};

use larkport_types::{LarkPortError, Result, SendContent, SendMention};
use prost::Message as _;

use crate::im;

/// 将出站 [`SendContent`] 编码为符合飞书线上线格式的 Protobuf [`im::PutMessageRequest`]。
///
/// 支持 `Text`、`Markdown`（转换为包含真实 `@` 节点的 RichText 富文本帖子）、
/// `Image`（通过 `image_key` + `crypto_token`）与 `File`（携带 `file_key`、文件名、大小及 MIME 元数据）。
///
/// - `is_thread_chat`：目标会话本身是否为话题群（`ChatMode::Thread / ThreadV2`）。
/// - `is_reply_in_thread`：本次回复是否投递进话题子流（`false` 且携带 `root_id`/`parent_id` 时为普通会话主时间线引用回复）。
pub fn encode_send_message_request(
    chat_id: &str,
    content: &SendContent,
    cid: &str,
    root_id: Option<&str>,
    parent_id: Option<&str>,
    is_thread_chat: bool,
    is_reply_in_thread: bool,
) -> Result<im::PutMessageRequest> {
    let chat_id = chat_id.trim();
    if chat_id.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "chat_id 不能为空".to_owned(),
        ));
    }
    let cid = cid.trim();
    if cid.is_empty() {
        return Err(LarkPortError::InvalidArgument(
            "cid 不能为空".to_owned(),
        ));
    }

    let (message_type, put_content, mentions_slice) = match content {
        SendContent::Text { text, mentions } => {
            let rich_text = build_plain_rich_text(text, mentions);
            let body = im::PutMessageContent {
                text: text.clone(),
                rich_text: Some(rich_text),
                is_notified: true,
                ..Default::default()
            };
            (im::MessageType::Text as i32, body, mentions.as_slice())
        }
        SendContent::Markdown {
            text,
            title,
            mentions,
        } => {
            let rich_text = markdown_to_rich_text(text, mentions);
            let body = im::PutMessageContent {
                title: title.clone().unwrap_or_default(),
                text: text.clone(),
                rich_text: Some(rich_text),
                is_notified: true,
                ..Default::default()
            };
            (im::MessageType::Post as i32, body, mentions.as_slice())
        }
        SendContent::Image { media_key } => {
            let key = media_key.trim();
            if key.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "图片消息的 media_key 不能为空".to_owned(),
                ));
            }
            // 飞书 Web 线上发送图片消息时通过 PutMessageContent.crypto_token（tag=10）提交上传凭证，
            // 同时填充 image_key 保持向后兼容。
            let body = im::PutMessageContent {
                image_key: key.to_owned(),
                crypto_token: key.to_owned(),
                is_origin_source: true,
                ..Default::default()
            };
            (im::MessageType::Image as i32, body, &[][..])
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
                    "文件消息的 media_key 不能为空".to_owned(),
                ));
            }
            if name.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "文件消息的 filename 不能为空".to_owned(),
                ));
            }
            let body = im::PutMessageContent {
                file_key: key.to_owned(),
                file_name: name.to_owned(),
                file_size: i64::try_from(size.unwrap_or(0)).unwrap_or(i64::MAX),
                file_mime: mime
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("application/octet-stream")
                    .to_owned(),
                ..Default::default()
            };
            (im::MessageType::File as i32, body, &[][..])
        }
        SendContent::ShareUser { user_id } => {
            let uid = user_id.trim();
            if uid.is_empty() {
                return Err(LarkPortError::InvalidArgument(
                    "分享名片的 user_id 不能为空".to_owned(),
                ));
            }
            let body = im::PutMessageContent {
                share_user_id: uid.to_owned(),
                is_notified: true,
                ..Default::default()
            };
            (im::MessageType::ShareUserCard as i32, body, &[][..])
        }
    };

    let resolved_root = root_id.map(str::trim).filter(|s| !s.is_empty());
    let resolved_parent = parent_id.map(str::trim).filter(|s| !s.is_empty());
    let has_reply_anchor = resolved_root.is_some() || resolved_parent.is_some();
    // 飞书线上协议：普通会话引用回复同样必须同时携带 root_id + parent_id，
    // 由 `is_reply_in_thread = false` 与话题回复（`true`）区分；话题群内发新话题则置 `is_thread_group_topic = true`。
    let effective_reply_in_thread = has_reply_anchor && (is_thread_chat || is_reply_in_thread);
    let is_thread_group_topic = is_thread_chat && !has_reply_anchor;

    let mut at_user_id_list = Vec::new();
    let mut seen_uid = HashSet::new();
    for m in mentions_slice {
        if let Ok(uid) = m.user_id.trim().parse::<i64>()
            && uid > 0
            && seen_uid.insert(uid)
        {
            at_user_id_list.push(uid);
        }
    }

    Ok(im::PutMessageRequest {
        message_type,
        content: Some(put_content),
        chat_id: chat_id.to_owned(),
        root_id: resolved_root.unwrap_or_default().to_owned(),
        parent_id: resolved_parent.unwrap_or_default().to_owned(),
        cid: cid.to_owned(),
        is_notified: true,
        send_to_chat: true,
        version: 1,
        is_thread_group_topic,
        is_anonymous: false,
        is_reply_in_thread: effective_reply_in_thread,
        is_encrypted: false,
        at_user_id_list,
    })
}

/// 将纯文本与显式 `@` 提及项转换为结构化 [`im::RichText`]。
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

/// 将 Markdown 文本与显式 `@` 提及项转换为飞书 [`im::RichText`] 节点树。
///
/// 支持标题（`#`、`##`、`###`）、围栏代码块、引用块、分割线、
/// 无序/有序列表、行内粗体/斜体/代码/链接以及真实 `@` 提及节点。
#[must_use]
pub fn markdown_to_rich_text(markdown: &str, mentions: &[SendMention]) -> im::RichText {
    let mut builder = RichTextBuilder::new();
    let mut used_mentions = HashSet::new();

    // 将未在 Markdown 中以 `@name` 原样出现的显式提及前置补充。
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

        // 围栏代码块 ```lang ... ```
        if let Some(lang) = trimmed.strip_prefix("```") {
            let language = lang.trim().to_owned();
            idx += 1;
            let mut code_lines = Vec::new();
            while idx < lines.len() && !lines[idx].trim_start().starts_with("```") {
                code_lines.push(lines[idx]);
                idx += 1;
            }
            if idx < lines.len() {
                idx += 1; // 跳过结束围栏
            }
            let code_id = builder.add_code_block(&language, &code_lines.join("\n"));
            builder.root_ids.push(code_id);
            continue;
        }

        // 水平分割线
        if trimmed == "---" || trimmed == "***" || trimmed == "___" {
            let hr_id = builder.add_block(im::RichTextElementTag::RichTextTagHr, Vec::new());
            builder.root_ids.push(hr_id);
            idx += 1;
            continue;
        }

        // 标题行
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

        // 引用块
        if let Some(rest) = trimmed.strip_prefix("> ") {
            let children = builder.parse_inline(rest, mentions, &mut used_mentions);
            let q_id = builder.add_block(im::RichTextElementTag::RichTextTagQuote, children);
            builder.root_ids.push(q_id);
            idx += 1;
            continue;
        }

        // 无序列表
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

        // 有序列表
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

        // 普通段落行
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
            content: Some(text.to_owned()),
            i18n_key: String::new(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(text.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(im::RichTextElementTag::RichTextTagText as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_at(&mut self, mention: &SendMention) -> String {
        let id = self.alloc_id();
        let at_content = if mention.name.starts_with('@') {
            mention.name.clone()
        } else {
            format!("@{}", mention.name)
        };
        let prop = im::AtProperty {
            user_id: Some(mention.user_id.clone()),
            content: Some(at_content.clone()),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(at_content);
        self.at_ids.push(id.clone());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(im::RichTextElementTag::RichTextTagAt as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_link(&mut self, label: &str, href: &str) -> String {
        let id = self.alloc_id();
        let prop = im::AnchorProperty {
            href: Some(href.to_owned()),
            content: Some(label.to_owned()),
            text_content: label.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(label.to_owned());
        self.anchor_ids.push(id.clone());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(im::RichTextElementTag::RichTextTagA as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_inline_code(&mut self, code: &str) -> String {
        let id = self.alloc_id();
        let prop = im::TextProperty {
            content: Some(code.to_owned()),
            i18n_key: String::new(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(code.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(im::RichTextElementTag::RichTextTagCode as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_styled_text(&mut self, tag: im::RichTextElementTag, text: &str) -> String {
        let id = self.alloc_id();
        let prop = im::TextProperty {
            content: Some(text.to_owned()),
            i18n_key: String::new(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(text.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(tag as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_code_block(&mut self, language: &str, content: &str) -> String {
        let id = self.alloc_id();
        let prop = im::CodeBlockProperty {
            language: map_code_block_language(language),
            content: content.to_owned(),
        };
        let prop_bytes = prop.encode_to_vec();
        self.plain_parts.push(content.to_owned());
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(im::RichTextElementTag::RichTextTagCodeBlock as i32),
                property: Some(prop_bytes),
                ..Default::default()
            },
        );
        id
    }

    fn add_block(&mut self, tag: im::RichTextElementTag, child_ids: Vec<String>) -> String {
        let id = self.alloc_id();
        // 飞书 proto2 定义中 RichTextElement.property 为 required bytes，
        // 即使段落/标题等块节点属性为空也必须显式写入 0 字节长度（0x1a 0x00）。
        self.elements.insert(
            id.clone(),
            im::RichTextElement {
                tag: Some(tag as i32),
                property: Some(Vec::new()),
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
            // 查找最早出现的行内 Markdown 标记：`code`、**bold**、*italic*、[label](href)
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
            inner_text: Some(self.plain_parts.join("")),
            elements: Some(im::RichTextElements {
                dictionary: self.elements,
            }),
            image_ids: Vec::new(),
            at_ids: self.at_ids,
            anchor_ids: self.anchor_ids,
            i18n_ids: Vec::new(),
            media_ids: Vec::new(),
            docs_ids: Vec::new(),
            mention_ids: Vec::new(),
            version: 1,
            at_user_group_ids: Vec::new(),
            markdown_ids: Vec::new(),
        }
    }
}

fn map_code_block_language(language: &str) -> i32 {
    match language.trim().to_ascii_lowercase().as_str() {
        "js" | "javascript" | "ts" | "typescript" => 0,
        "apache" => 1,
        "bash" => 2,
        "cs" | "csharp" => 3,
        "c" | "cpp" | "c++" | "rust" | "rs" => 4,
        "coffeescript" => 5,
        "html" => 6,
        "xml" => 7,
        "http" => 8,
        "json" => 9,
        "java" => 10,
        "makefile" => 11,
        "md" | "markdown" => 12,
        "nginx" => 13,
        "objc" => 14,
        "php" => 15,
        "perl" => 16,
        "py" | "python" => 17,
        "rb" | "ruby" => 18,
        "sql" => 19,
        "sh" | "shell" | "zsh" | "pwsh" | "powershell" => 20,
        "go" | "golang" => 21,
        "scss" | "css" => 22,
        "lua" => 23,
        "django" => 24,
        "kt" | "kotlin" => 25,
        _ => 0,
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
        // 推进到下一个 UTF-8 字符边界。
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
