export type Region = "feishu" | "lark";

export type AccountStatus =
  | "idle"
  | "connecting"
  | "running"
  | "reconnecting"
  | "auth_required"
  | "stopped";

export type QrLoginStatus =
  | "waiting"
  | "scanned"
  | "confirmed"
  | "expired"
  | "canceled";

export type ChatType = "p2p" | "group" | "topic_group" | "unknown";
export type ChatterType = "user" | "bot" | "ai" | "unknown";
export type MessageType =
  | "text"
  | "post"
  | "image"
  | "file"
  | "media"
  | "audio"
  | "sticker"
  | "card"
  | "merge_forward"
  | "system"
  | "share_chat"
  | "share_user"
  | "location"
  | "unknown";

export type DeliveryMode = "realtime" | "backfill" | "system";
export type EventType =
  | "message.received"
  | "message.recalled"
  | "account.status_changed"
  | "heartbeat";

export type AttachmentKind = "image" | "file" | "media" | "audio" | "sticker";
export type ReplyMode = "thread" | "quote";
export type SearchScope = "all" | "users" | "chats" | "messages";
export type HistorySource = "auto" | "local" | "remote";

export interface ApiErrorPayload {
  error: {
    code: string;
    message: string;
    retryable: boolean;
    details?: unknown;
  };
}

export interface HealthResponse {
  ok: boolean;
  version: string;
}

export interface WebSessionResponse {
  authenticated: boolean;
  version: string;
  expires_at?: string | null;
}

export interface AccountSummary {
  account_id: string;
  region: Region;
  user_id?: string | null;
  user_name?: string | null;
  status: AccountStatus;
  last_error?: string | null;
  updated_at: string;
}

export interface StatusResponse {
  version: string;
  uptime_sec: number;
  latest_seq_id: number;
  accounts: AccountSummary[];
}

export interface AccountsResponse {
  accounts: AccountSummary[];
}

export interface QrLoginStartResponse {
  session_id: string;
  qr_content: string;
  expires_in: number;
}

export interface QrLoginPollResponse {
  session_id: string;
  status: QrLoginStatus;
  account?: AccountSummary | null;
  message?: string | null;
}

export interface ChatSummary {
  chat_id: string;
  chat_type: ChatType;
  is_thread_chat: boolean;
  is_self_chat: boolean;
  name?: string | null;
}

export interface ChatDetail extends ChatSummary {
  last_position: number;
  updated_at: string;
}

export interface ChatListResponse {
  chats: ChatDetail[];
}

export interface SenderSummary {
  user_id: string;
  name?: string | null;
  chatter_type: ChatterType;
  is_self: boolean;
}

export interface MessageFlags {
  at_me: boolean;
  sent_by_larkport: boolean;
  recalled?: boolean;
}

export interface ThreadInfo {
  scope: "chat" | "topic";
  reply_anchor?: string | null;
  root_id?: string | null;
  parent_id?: string | null;
}

export interface Mention {
  user_id: string;
  name: string;
  is_me: boolean;
}

export interface Attachment {
  index: number;
  kind: AttachmentKind;
  media_key: string;
  mime?: string | null;
  width?: number | null;
  height?: number | null;
  size?: number | null;
  filename?: string | null;
  encrypted: boolean;
}

export interface CardSummary {
  title?: string | null;
  summary?: string | null;
  raw_json?: unknown;
}

export interface MergeForwardItem {
  msg_id: string;
  sender: SenderSummary;
  created_at: string;
  msg_type: MessageType;
  text: string;
  attachments: Attachment[];
}

export interface MergeForwardSummary {
  title?: string | null;
  messages: MergeForwardItem[];
}

export interface MessageContent {
  title?: string | null;
  text: string;
  mentions: Mention[];
  attachments: Attachment[];
  card?: CardSummary | null;
  merge_forward?: MergeForwardSummary | null;
}

export interface NormalizedMessage {
  msg_id: string;
  updated_at?: string | null;
  position?: number | null;
  created_at: string;
  msg_type: MessageType;
  chat: ChatSummary;
  sender: SenderSummary;
  flags: MessageFlags;
  thread: ThreadInfo;
  content: MessageContent;
}

export interface HistoryResponse {
  chat_id: string;
  messages: NormalizedMessage[];
  has_more: boolean;
}

export interface MessageRecalledData {
  chat_id: string;
  msg_id: string;
  operator_id?: string | null;
  recalled_at: string;
}

export interface AccountStatusChangedData {
  previous_status: AccountStatus;
  status: AccountStatus;
  reason?: string | null;
  action_required: boolean;
}

export interface HeartbeatData {
  server_time: string;
  latest_seq_id: number;
}

interface EventEnvelopeBase {
  schema_version: number;
  seq_id: number;
  event_id: string;
  account_id?: string | null;
  region?: Region | null;
  delivery_mode: DeliveryMode;
  emitted_at: string;
}

export type EventEnvelope =
  | (EventEnvelopeBase & {
      event_type: "message.received";
      data: NormalizedMessage;
    })
  | (EventEnvelopeBase & {
      event_type: "message.recalled";
      data: MessageRecalledData;
    })
  | (EventEnvelopeBase & {
      event_type: "account.status_changed";
      data: AccountStatusChangedData;
    })
  | (EventEnvelopeBase & {
      event_type: "heartbeat";
      data: HeartbeatData;
    });

export interface EventReplayResponse {
  events: EventEnvelope[];
  latest_seq_id: number;
}

export interface ContactDetail {
  user_id: string;
  chatter_type: ChatterType;
  name?: string | null;
  en_name?: string | null;
  alias?: string | null;
  another_name?: string | null;
  description?: string | null;
  email?: string | null;
  tenant_id?: string | null;
}

export interface ContactsResponse {
  contacts: ContactDetail[];
  has_more: boolean;
}

export interface UserProfileDetail {
  user_id: string;
  name?: string | null;
  en_name?: string | null;
  alias?: string | null;
  department_name?: string | null;
  tenant_id?: string | null;
  tenant_name?: string | null;
  description?: string | null;
  email?: string | null;
  city?: string | null;
  employee_id?: string | null;
  is_friend: boolean;
  is_resigned: boolean;
  contact_token?: string | null;
  international_name?: Record<string, string>;
  custom_fields?: Record<string, string>;
}

export interface UserProfileResponse {
  profile: UserProfileDetail;
}

export interface UpdateUserAliasResponse {
  ok: boolean;
  user_id: string;
  alias: string;
}

export interface SearchUserHit {
  user_id: string;
  name: string;
  chatter_type: ChatterType;
}

export interface SearchResponse {
  users: SearchUserHit[];
  chats: ChatDetail[];
  messages: NormalizedMessage[];
}

export interface CreateP2pResponse {
  chat_id: string;
  chat: ChatDetail;
}

export type SendContent =
  | {
      kind: "text";
      text: string;
      mentions?: Array<{ user_id: string; name: string }>;
    }
  | {
      kind: "markdown";
      text: string;
      title?: string | null;
      mentions?: Array<{ user_id: string; name: string }>;
    }
  | {
      kind: "image";
      media_key: string;
    }
  | {
      kind: "file";
      media_key: string;
      filename: string;
      size?: number;
      mime?: string;
    }
  | {
      kind: "share_user";
      user_id: string;
    };

export interface SendMessageRequest {
  account_id: string;
  chat_id: string;
  content: SendContent;
  reply?: {
    mode: ReplyMode;
    target_msg_id: string;
  };
}

export interface SendMessageResponse {
  msg_id: string;
  cid: string;
  sent_at: string;
}

export interface MediaUploadResponse {
  media_key: string;
  filename: string;
  size: number;
  mime: string;
}

export interface RawRpcResponse {
  command: string;
  status: number;
  payload: unknown;
}
