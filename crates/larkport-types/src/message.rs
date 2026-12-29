use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// 规范化后的会话类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatType {
    P2p,
    Group,
    TopicGroup,
    #[default]
    Unknown,
}

/// 规范化后的参与者（发送者）类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatterType {
    User,
    Bot,
    Ai,
    #[default]
    Unknown,
}

/// 规范化后的消息类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageType {
    Text,
    Post,
    Image,
    File,
    Media,
    Audio,
    Sticker,
    Card,
    MergeForward,
    System,
    ShareChat,
    ShareUser,
    Location,
    #[default]
    Unknown,
}

/// 消息所属的会话/话题作用域。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadScope {
    #[default]
    Chat,
    Topic,
}

/// 提取到顶层 `attachments[]` 中的附件媒体类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentKind {
    Image,
    File,
    Media,
    Audio,
    Sticker,
}

/// 嵌入在规范化消息与事件信封中的精简会话摘要。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatSummary {
    pub chat_id: String,
    pub chat_type: ChatType,
    #[serde(default)]
    pub is_thread_chat: bool,
    #[serde(default)]
    pub is_self_chat: bool,
    #[serde(default)]
    pub name: Option<String>,
}

/// 由 `/api/v1/chats` 返回并存储于 SQLite 的扩展会话元数据。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatDetail {
    #[serde(flatten)]
    pub summary: ChatSummary,
    #[serde(default)]
    pub last_position: i64,
    pub updated_at: DateTime<Utc>,
}

/// 通过 `PullChattersByIdsRequest` 解析并缓存的参与者元数据。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatterInfo {
    pub chatter_id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub chatter_type: ChatterType,
}

/// 规范化后的联系人摘要（覆盖 `PullContacts` 与群成员/单聊实体）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContactDetail {
    pub user_id: String,
    #[serde(default)]
    pub chatter_type: ChatterType,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub en_name: Option<String>,
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub another_name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<String>,
}

/// 通过 `PullUserProfileRequest` 解析的完整飞书用户资料。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserProfileDetail {
    pub user_id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub en_name: Option<String>,
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub department_name: Option<String>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub tenant_name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub city: Option<String>,
    #[serde(default)]
    pub employee_id: Option<String>,
    #[serde(default)]
    pub is_friend: bool,
    #[serde(default)]
    pub is_resigned: bool,
    #[serde(default)]
    pub contact_token: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub international_name: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub custom_fields: BTreeMap<String, String>,
}

/// 嵌入在规范化消息中的发送者摘要。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SenderSummary {
    pub user_id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub chatter_type: ChatterType,
    #[serde(default)]
    pub is_self: bool,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// 用于防自循环与关注路由的消息处理标记。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageFlags {
    #[serde(default)]
    pub at_me: bool,
    #[serde(default)]
    pub sent_by_larkport: bool,
    /// 历史拉取或回源查询中标识该消息已被撤回/删除（正常未撤回消息序列化时省略以保持 Event Envelope v1 兼容）。
    #[serde(default, skip_serializing_if = "is_false")]
    pub recalled: bool,
}

/// 跨普通群与话题群统一规范化的回复/话题锚点元数据。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInfo {
    #[serde(default)]
    pub scope: ThreadScope,
    #[serde(default)]
    pub reply_anchor: Option<String>,
    #[serde(default)]
    pub root_id: Option<String>,
    #[serde(default)]
    pub parent_id: Option<String>,
}

/// 消息正文中被 `@` 提及的用户信息。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mention {
    pub user_id: String,
    pub name: String,
    #[serde(default)]
    pub is_me: bool,
}

/// 从独立媒体消息或富文本内嵌媒体中提取的统一附件元数据。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub index: u32,
    pub kind: AttachmentKind,
    pub media_key: String,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub encrypted: bool,
}

/// 交互式卡片消息摘要。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CardSummary {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub raw_json: Option<serde_json::Value>,
}

/// 合并转发包内的单条嵌套消息。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeForwardItem {
    pub msg_id: String,
    pub sender: SenderSummary,
    pub created_at: DateTime<Utc>,
    pub msg_type: MessageType,
    pub text: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
}

/// 合并转发消息摘要。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeForwardSummary {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub messages: Vec<MergeForwardItem>,
}

/// 规范化后的消息内容载荷。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MessageContent {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub card: Option<CardSummary>,
    #[serde(default)]
    pub merge_forward: Option<MergeForwardSummary>,
}

impl MessageContent {
    /// 撤回后的快照只保留占位文本，清除附件、提及和卡片内容。
    pub fn recalled() -> Self {
        Self {
            text: "[消息已撤回]".to_owned(),
            ..Self::default()
        }
    }
}

/// 在 `message.received` 事件、SQLite 归档、历史消息查询与搜索结果间复用的标准规范化消息结构。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedMessage {
    /// 飞书回显中的客户端发送标识，供归档时核对出站指纹。
    #[serde(skip)]
    pub cid: Option<String>,
    pub msg_id: String,
    /// 上游消息版本，旧归档缺省时由下次回源补齐。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub position: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub msg_type: MessageType,
    pub chat: ChatSummary,
    pub sender: SenderSummary,
    #[serde(default)]
    pub flags: MessageFlags,
    #[serde(default)]
    pub thread: ThreadInfo,
    pub content: MessageContent,
}
