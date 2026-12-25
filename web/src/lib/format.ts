import type {
  AccountStatus,
  ChatType,
  ChatterType,
  DeliveryMode,
  EventEnvelope,
  MessageType,
  Region,
} from "@/types/api";

export function formatUptime(totalSeconds: number): string {
  if (!Number.isFinite(totalSeconds) || totalSeconds < 0) return "0秒";
  const days = Math.floor(totalSeconds / 86400);
  const hours = Math.floor((totalSeconds % 86400) / 3600);
  const mins = Math.floor((totalSeconds % 3600) / 60);
  const secs = Math.floor(totalSeconds % 60);
  if (days > 0) return `${days}天${hours}时`;
  if (hours > 0) return `${hours}时${mins}分`;
  if (mins > 0) return `${mins}分${secs}秒`;
  return `${secs}秒`;
}

export function formatClockTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleTimeString("zh-CN", {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function formatDateTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString("zh-CN", {
    hour12: false,
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function formatRelativeTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const diffSec = Math.floor((Date.now() - date.getTime()) / 1000);
  if (diffSec < 10) return "刚刚";
  if (diffSec < 60) return `${diffSec}秒前`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}分钟前`;
  const diffHour = Math.floor(diffMin / 60);
  if (diffHour < 24) return `${diffHour}小时前`;
  const diffDay = Math.floor(diffHour / 24);
  if (diffDay < 30) return `${diffDay}天前`;
  return formatDateTime(iso);
}

export function formatBytes(bytes?: number | null): string {
  if (!bytes || bytes <= 0) return "未知大小";
  const units = ["B", "KB", "MB", "GB"];
  let value = bytes;
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx += 1;
  }
  return `${value >= 10 || idx === 0 ? value.toFixed(0) : value.toFixed(1)} ${units[idx]}`;
}

export function accountStatusLabel(status: AccountStatus): string {
  switch (status) {
    case "running":
      return "在线运行";
    case "connecting":
      return "连接中";
    case "reconnecting":
      return "重连中";
    case "auth_required":
      return "需重扫登录";
    case "stopped":
      return "已停止";
    case "idle":
    default:
      return "待接入";
  }
}

export function regionLabel(region: Region): string {
  return region === "feishu" ? "飞书国内" : "Lark 国际";
}

export function chatTypeLabel(chatType: ChatType, isSelfChat?: boolean): string {
  if (isSelfChat) return "自聊";
  switch (chatType) {
    case "p2p":
      return "私聊";
    case "group":
      return "群聊";
    case "topic_group":
      return "话题群";
    default:
      return "会话";
  }
}

export function chatterTypeLabel(chatterType: ChatterType): string {
  switch (chatterType) {
    case "bot":
      return "机器人";
    case "ai":
      return "AI";
    case "user":
      return "成员";
    default:
      return "未知";
  }
}

export function messageTypeLabel(msgType: MessageType): string {
  const labels: Record<MessageType, string> = {
    text: "文本",
    post: "富文本",
    image: "图片",
    file: "文件",
    media: "视频",
    audio: "语音",
    sticker: "表情",
    card: "卡片",
    merge_forward: "合并转发",
    system: "系统",
    share_chat: "群名片",
    share_user: "个人名片",
    location: "位置",
    unknown: "消息",
  };
  return labels[msgType] ?? msgType;
}

export function deliveryModeLabel(mode: DeliveryMode): string {
  switch (mode) {
    case "realtime":
      return "实时";
    case "backfill":
      return "补拉";
    case "system":
      return "系统";
  }
}

export function summarizeEvent(event: EventEnvelope): {
  title: string;
  subtitle: string;
} {
  switch (event.event_type) {
    case "message.received": {
      const msg = event.data;
      const chatName = msg.chat.name || msg.chat.chat_id;
      const senderName = msg.sender.name || msg.sender.user_id;
      const text =
        msg.content.text ||
        msg.content.title ||
        msg.content.card?.title ||
        `[${messageTypeLabel(msg.msg_type)}]`;
      return {
        title: `${chatName} · ${senderName}`,
        subtitle: text,
      };
    }
    case "message.recalled":
      return {
        title: `消息已撤回 · ${event.data.chat_id}`,
        subtitle: `消息 ID ${event.data.msg_id}`,
      };
    case "account.status_changed":
      return {
        title: `账号状态变更 · ${accountStatusLabel(event.data.previous_status)} → ${accountStatusLabel(event.data.status)}`,
        subtitle: event.data.reason || (event.data.action_required ? "需要重新扫码确认登录态" : "状态已更新"),
      };
    case "heartbeat":
      return {
        title: "SSE 心跳保活",
        subtitle: `最新序号 #${event.data.latest_seq_id}`,
      };
  }
}

export async function copyToClipboard(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
