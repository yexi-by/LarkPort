import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Bot,
  Check,
  Copy,
  CornerUpLeft,
  Download,
  FileText,
  Image as ImageIcon,
  Loader2,
  MessageSquare,
  Paperclip,
  RefreshCw,
  Reply,
  Search,
  Send,
  SmilePlus,
  Sparkles,
  Trash2,
  User,
  Users,
  X,
} from "lucide-react";
import { type ChangeEvent, useEffect, useMemo, useRef, useState } from "react";
import { NoAccountState } from "@/components/NoAccountState";
import { RegionBadge } from "@/components/StatusBadge";
import { ApiClientError, api } from "@/lib/api";
import { cn } from "@/lib/cn";
import {
  chatTypeLabel,
  copyToClipboard,
  formatBytes,
  formatClockTime,
  formatRelativeTime,
  messageTypeLabel,
} from "@/lib/format";
import { useAppStore } from "@/store/useAppStore";
import type {
  AccountSummary,
  ChatDetail,
  HistorySource,
  NormalizedMessage,
  ReplyMode,
} from "@/types/api";

const QUICK_REACTIONS = [
  { key: "OK", label: "OK" },
  { key: "THUMBSUP", label: "赞" },
  { key: "HEART", label: "心" },
  { key: "DONE", label: "完成" },
];

export function ChatsView({ accounts }: { accounts: AccountSummary[] }) {
  const queryClient = useQueryClient();
  const selectedGlobalAccount = useAppStore((s) => s.selectedAccount);
  const pushToast = useAppStore((s) => s.pushToast);
  const liveEvents = useAppStore((s) => s.liveEvents);
  const pendingChatTarget = useAppStore((s) => s.pendingChatTarget);
  const consumePendingChatTarget = useAppStore((s) => s.consumePendingChatTarget);

  const defaultAccountId = useMemo(() => {
    if (selectedGlobalAccount !== "all") return selectedGlobalAccount;
    return (
      accounts.find((a) => a.status === "running")?.account_id ??
      accounts[0]?.account_id ??
      ""
    );
  }, [accounts, selectedGlobalAccount]);

  const [accountId, setAccountId] = useState(defaultAccountId);
  const [chatSearch, setChatSearch] = useState("");
  const [activeChatId, setActiveChatId] = useState<string | null>(null);
  const [historySource, setHistorySource] = useState<HistorySource>("auto");
  const [olderMessages, setOlderMessages] = useState<NormalizedMessage[]>([]);
  const [loadingOlder, setLoadingOlder] = useState(false);

  // 编辑器状态
  const [composerKind, setComposerKind] = useState<"text" | "markdown">("text");
  const [markdownTitle, setMarkdownTitle] = useState("");
  const [draft, setDraft] = useState("");
  const [replyTarget, setReplyTarget] = useState<{
    mode: ReplyMode;
    msg: NormalizedMessage;
  } | null>(null);
  const [uploading, setUploading] = useState(false);
  const [lightboxUrl, setLightboxUrl] = useState<string | null>(null);
  const [copiedChatId, setCopiedChatId] = useState(false);

  const imageInputRef = useRef<HTMLInputElement | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const messagesEndRef = useRef<HTMLDivElement | null>(null);

  // 同步外部账号切换或待跳转会话
  useEffect(() => {
    if (pendingChatTarget) {
      const target = consumePendingChatTarget();
      if (target) {
        setAccountId(target.accountId);
        setActiveChatId(target.chatId);
        return;
      }
    }
    if (!accountId && defaultAccountId) {
      setAccountId(defaultAccountId);
    } else if (selectedGlobalAccount !== "all" && selectedGlobalAccount !== accountId) {
      setAccountId(selectedGlobalAccount);
      setActiveChatId(null);
    }
  }, [accountId, consumePendingChatTarget, defaultAccountId, pendingChatTarget, selectedGlobalAccount]);

  const chatsQuery = useQuery({
    queryKey: ["chats", accountId, chatSearch.trim()],
    enabled: Boolean(accountId),
    queryFn: () =>
      api.listChats({
        account: accountId,
        query: chatSearch.trim() || undefined,
        limit: 80,
      }),
  });

  const refreshInboxMutation = useMutation({
    mutationFn: () =>
      api.listChats({
        account: accountId,
        query: chatSearch.trim() || undefined,
        limit: 80,
        refresh: true,
      }),
    onSuccess: (data) => {
      queryClient.setQueryData(["chats", accountId, chatSearch.trim()], data);
      pushToast({ tone: "success", title: "已从飞书收件箱刷新最新会话" });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "刷新会话列表失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const chats = chatsQuery.data?.chats ?? [];

  // 自动选中第一条会话
  useEffect(() => {
    if (!activeChatId && chats.length > 0) {
      setActiveChatId(chats[0].chat_id);
    }
  }, [activeChatId, chats]);

  // 切换会话时清空旧翻页缓存和回复目标
  useEffect(() => {
    setOlderMessages([]);
    setReplyTarget(null);
  }, [activeChatId, accountId]);

  const activeChat: ChatDetail | undefined = useMemo(
    () => chats.find((c) => c.chat_id === activeChatId),
    [activeChatId, chats],
  );

  const messagesQuery = useQuery({
    queryKey: ["chat-messages", accountId, activeChatId, historySource],
    enabled: Boolean(accountId && activeChatId),
    queryFn: () =>
      api.getChatMessages(activeChatId!, {
        account: accountId,
        limit: 35,
        source: historySource,
      }),
  });

  // 合并翻页历史、最新历史和来自全局 SSE 的实时消息
  const mergedMessages = useMemo(() => {
    const map = new Map<string, NormalizedMessage>();
    const pushMsg = (m: NormalizedMessage) => {
      map.set(m.msg_id, m);
    };
    for (const m of olderMessages) pushMsg(m);
    for (const m of messagesQuery.data?.messages ?? []) pushMsg(m);

    const recalledIds = new Set<string>();
    for (const ev of liveEvents) {
      if (ev.account_id !== accountId) continue;
      if (ev.event_type === "message.received" && ev.data.chat.chat_id === activeChatId) {
        // 历史同步可能已拿到编辑后的正文，早先的收件事件只补充缺失消息。
        if (!map.has(ev.data.msg_id)) pushMsg(ev.data);
      } else if (ev.event_type === "message.recalled" && ev.data.chat_id === activeChatId) {
        recalledIds.add(ev.data.msg_id);
      }
    }

    const list = Array.from(map.values()).map((m) =>
      recalledIds.has(m.msg_id)
        ? { ...m, flags: { ...m.flags, recalled: true } }
        : m,
    );

    list.sort((a, b) => {
      if (a.position != null && b.position != null && a.position !== b.position) {
        return a.position - b.position;
      }
      return new Date(a.created_at).getTime() - new Date(b.created_at).getTime();
    });
    return list;
  }, [accountId, activeChatId, liveEvents, messagesQuery.data?.messages, olderMessages]);

  // 初次加载完会话消息后滚动到底部
  useEffect(() => {
    if (messagesQuery.isSuccess && olderMessages.length === 0) {
      messagesEndRef.current?.scrollIntoView({ behavior: "auto" });
    }
  }, [activeChatId, messagesQuery.isSuccess, olderMessages.length]);

  const handleLoadOlder = async () => {
    if (!accountId || !activeChatId || mergedMessages.length === 0) return;
    const oldestPos = mergedMessages.find((m) => m.position != null)?.position;
    if (oldestPos == null) return;
    setLoadingOlder(true);
    try {
      const res = await api.getChatMessages(activeChatId, {
        account: accountId,
        limit: 30,
        before_position: oldestPos,
        source: historySource,
      });
      if (res.messages.length === 0) {
        pushToast({ tone: "info", title: "没有更早的历史消息了" });
      } else {
        setOlderMessages((prev) => [...res.messages, ...prev]);
      }
    } catch (err) {
      pushToast({
        tone: "error",
        title: "加载更早消息失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    } finally {
      setLoadingOlder(false);
    }
  };

  const sendMutation = useMutation({
    mutationFn: () => {
      const trimmed = draft.trim();
      return api.sendMessage({
        account_id: accountId,
        chat_id: activeChatId!,
        content:
          composerKind === "markdown"
            ? {
                kind: "markdown",
                text: trimmed,
                title: markdownTitle.trim() || null,
              }
            : {
                kind: "text",
                text: trimmed,
              },
        reply: replyTarget
          ? {
              mode: replyTarget.mode,
              target_msg_id: replyTarget.msg.msg_id,
            }
          : undefined,
      });
    },
    onSuccess: () => {
      setDraft("");
      setMarkdownTitle("");
      setReplyTarget(null);
      void queryClient.invalidateQueries({
        queryKey: ["chat-messages", accountId, activeChatId],
      });
      window.setTimeout(() => {
        messagesEndRef.current?.scrollIntoView({ behavior: "smooth" });
      }, 120);
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "发送消息失败",
        description: err instanceof ApiClientError ? err.message : "请检查账号在线状态",
      });
    },
  });

  const recallMutation = useMutation({
    mutationFn: (msgId: string) => api.recallMessage(msgId, accountId),
    onSuccess: () => {
      pushToast({ tone: "info", title: "消息已撤回" });
      void queryClient.invalidateQueries({
        queryKey: ["chat-messages", accountId, activeChatId],
      });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "撤回失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const reactionMutation = useMutation({
    mutationFn: ({ msgId, reaction }: { msgId: string; reaction: string }) =>
      api.addReaction(msgId, accountId, reaction),
    onSuccess: (_data, { reaction }) => {
      pushToast({ tone: "success", title: `已添加表情回应 ${reaction}` });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "添加表情失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const handleUploadAndSend = async (
    kind: "image" | "file",
    e: ChangeEvent<HTMLInputElement>,
  ) => {
    const file = e.target.files?.[0];
    e.target.value = "";
    if (!file || !accountId || !activeChatId) return;

    setUploading(true);
    try {
      const uploaded = await api.uploadMedia(accountId, kind, file);
      await api.sendMessage({
        account_id: accountId,
        chat_id: activeChatId,
        content:
          kind === "image"
            ? { kind: "image", media_key: uploaded.media_key }
            : {
                kind: "file",
                media_key: uploaded.media_key,
                filename: uploaded.filename,
                size: uploaded.size,
                mime: uploaded.mime,
              },
        reply: replyTarget
          ? { mode: replyTarget.mode, target_msg_id: replyTarget.msg.msg_id }
          : undefined,
      });
      setReplyTarget(null);
      pushToast({
        tone: "success",
        title: kind === "image" ? "图片已发送" : `文件 ${uploaded.filename} 已发送`,
      });
      void queryClient.invalidateQueries({
        queryKey: ["chat-messages", accountId, activeChatId],
      });
    } catch (err) {
      pushToast({
        tone: "error",
        title: "上传并发送失败",
        description: err instanceof ApiClientError ? err.message : "请检查文件大小与网络",
      });
    } finally {
      setUploading(false);
    }
  };

  if (accounts.length === 0) {
    return (
      <NoAccountState
        icon={MessageSquare}
        title="尚未接入任何飞书 / Lark 账号"
        description="扫码接入个人账号后即可在此浏览会话与历史上下文，支持图片预览、附件下载与多格式消息收发。"
      />
    );
  }

  const currentAccountObj = accounts.find((a) => a.account_id === accountId);

  return (
    <div className="flex h-full min-h-0 overflow-hidden">
      {/* 左侧会话列表 */}
      <section className="flex w-[300px] shrink-0 flex-col border-r border-[var(--border-hairline)] bg-[var(--bg-surface)]">
        <div className="space-y-2.5 border-b border-[var(--border-hairline)] p-3.5">
          <div className="flex items-center gap-2">
            <select
              value={accountId}
              onChange={(e) => {
                setAccountId(e.target.value);
                setActiveChatId(null);
              }}
              aria-label="选择会话所属账号"
              className="h-8 flex-1 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-2.5 text-xs font-medium text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
            >
              {accounts.map((acc) => (
                <option key={acc.account_id} value={acc.account_id}>
                  {acc.account_id} · {acc.user_name || acc.region}
                </option>
              ))}
            </select>
            <button
              type="button"
              disabled={refreshInboxMutation.isPending}
              onClick={() => refreshInboxMutation.mutate()}
              title="从飞书收件箱刷新最新会话"
              className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-50"
            >
              <RefreshCw
                className={cn("h-3.5 w-3.5", refreshInboxMutation.isPending && "animate-spin")}
              />
            </button>
          </div>

          <div className="relative">
            <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-muted)]" />
            <input
              value={chatSearch}
              onChange={(e) => setChatSearch(e.target.value)}
              placeholder="搜索群名、私聊名或 chat_id..."
              className="h-8 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] pr-3 pl-8 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
            />
          </div>
        </div>

        <div className="flex-1 overflow-y-auto p-2">
          {chatsQuery.isLoading ? (
            <div className="flex h-40 items-center justify-center text-xs text-[var(--text-muted)]">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              加载会话中...
            </div>
          ) : chats.length === 0 ? (
            <div className="px-4 py-10 text-center text-xs text-[var(--text-muted)]">
              暂无匹配会话，点击右上角刷新按钮从飞书收件箱拉取
            </div>
          ) : (
            <div className="space-y-0.5">
              {chats.map((chat) => {
                const selected = chat.chat_id === activeChatId;
                const Icon = chat.chat_type === "p2p" ? User : Users;
                return (
                  <button
                    key={chat.chat_id}
                    type="button"
                    onClick={() => setActiveChatId(chat.chat_id)}
                    className={cn(
                      "flex w-full items-start gap-2.5 rounded-xl px-2.5 py-2.5 text-left transition",
                      selected
                        ? "bg-[var(--bg-active)] text-[var(--text-primary)]"
                        : "hover:bg-[var(--bg-hover)]",
                    )}
                  >
                    <div
                      className={cn(
                        "mt-0.5 flex h-8 w-8 shrink-0 items-center justify-center rounded-lg border text-xs",
                        selected
                          ? "border-[var(--accent)]/30 bg-[var(--accent-soft)] text-[var(--accent)]"
                          : "border-[var(--border-hairline)] bg-[var(--bg-elevated)] text-[var(--text-muted)]",
                      )}
                    >
                      <Icon className="h-4 w-4" />
                    </div>
                    <div className="min-w-0 flex-1">
                      <div className="flex items-center justify-between gap-1.5">
                        <span className="truncate text-[13px] font-medium text-[var(--text-primary)]">
                          {chat.name || chat.chat_id}
                        </span>
                        <span className="font-mono-num shrink-0 text-[10px] text-[var(--text-muted)]">
                          {formatRelativeTime(chat.updated_at)}
                        </span>
                      </div>
                      <div className="mt-1 flex items-center justify-between text-[11px] text-[var(--text-muted)]">
                        <span>{chatTypeLabel(chat.chat_type, chat.is_self_chat)}</span>
                        <span className="font-mono-num">pos #{chat.last_position}</span>
                      </div>
                    </div>
                  </button>
                );
              })}
            </div>
          )}
        </div>
      </section>

      {/* 右侧主消息流与编辑器 */}
      <section className="flex min-w-0 flex-1 flex-col bg-[var(--bg-canvas)]">
        {!activeChatId ? (
          <div className="flex flex-1 items-center justify-center text-xs text-[var(--text-muted)]">
            从左侧选择一个会话开始查看历史消息或发送测试内容
          </div>
        ) : (
          <>
            {/* 会话顶栏 */}
            <header className="flex items-center justify-between gap-3 border-b border-[var(--border-hairline)] bg-[var(--bg-surface)] px-5 py-3">
              <div className="min-w-0">
                <div className="flex items-center gap-2">
                  <h2 className="truncate text-sm font-semibold text-[var(--text-primary)]">
                    {activeChat?.name || activeChatId}
                  </h2>
                  {activeChat && (
                    <span className="rounded bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-secondary)]">
                      {chatTypeLabel(activeChat.chat_type, activeChat.is_self_chat)}
                    </span>
                  )}
                  {currentAccountObj && <RegionBadge region={currentAccountObj.region} />}
                </div>
                <button
                  type="button"
                  onClick={async () => {
                    if (await copyToClipboard(activeChatId)) {
                      setCopiedChatId(true);
                      window.setTimeout(() => setCopiedChatId(false), 1500);
                    }
                  }}
                  className="font-mono-num mt-0.5 inline-flex items-center gap-1 text-[11px] text-[var(--text-muted)] hover:text-[var(--text-primary)]"
                >
                  chat_id: {activeChatId}
                  {copiedChatId ? (
                    <Check className="h-3 w-3 text-[var(--status-ok)]" />
                  ) : (
                    <Copy className="h-3 w-3 opacity-60" />
                  )}
                </button>
              </div>

              <div className="flex items-center gap-2">
                <select
                  value={historySource}
                  onChange={(e) => setHistorySource(e.target.value as HistorySource)}
                  aria-label="历史消息数据源"
                  className="h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-2 text-xs text-[var(--text-secondary)] outline-none"
                >
                  <option value="auto">自动（在线同步）</option>
                  <option value="remote">直连飞书远端</option>
                  <option value="local">仅本地归档</option>
                </select>
                <button
                  type="button"
                  onClick={() => void messagesQuery.refetch()}
                  className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] px-2.5 text-xs text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
                >
                  <RefreshCw
                    className={cn("h-3.5 w-3.5", messagesQuery.isFetching && "animate-spin")}
                  />
                  同步
                </button>
              </div>
            </header>

            {/* 消息时间线 */}
            <div className="flex-1 overflow-y-auto px-5 py-4">
              {messagesQuery.data?.has_more && (
                <div className="mb-4 flex justify-center">
                  <button
                    type="button"
                    disabled={loadingOlder}
                    onClick={() => void handleLoadOlder()}
                    className="inline-flex h-7 items-center gap-1.5 rounded-full border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-3.5 text-[11.5px] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-50"
                  >
                    {loadingOlder && <Loader2 className="h-3 w-3 animate-spin" />}
                    加载更早消息
                  </button>
                </div>
              )}

              {messagesQuery.isLoading ? (
                <div className="flex h-48 items-center justify-center text-xs text-[var(--text-muted)]">
                  <Loader2 className="mr-2 h-4 w-4 animate-spin" />
                  正在拉取消息时间线...
                </div>
              ) : mergedMessages.length === 0 ? (
                <div className="flex h-48 items-center justify-center text-xs text-[var(--text-muted)]">
                  该会话暂无可展示消息，可在下方发送一条消息或切换数据源为「直连飞书远端」
                </div>
              ) : (
                <div className="mx-auto max-w-[860px] space-y-3">
                  {mergedMessages.map((msg) => {
                    const senderName = msg.sender.name || msg.sender.user_id;
                    const initials = senderName.slice(0, 1).toUpperCase();
                    const isRecalled = Boolean(msg.flags.recalled);
                    return (
                      <div
                        key={msg.msg_id}
                        className={cn(
                          "group relative rounded-2xl border px-4 py-3 transition",
                          msg.sender.is_self
                            ? "border-[var(--accent)]/20 bg-[var(--accent-soft)]/55"
                            : "border-[var(--border-hairline)] bg-[var(--bg-surface)]",
                          isRecalled && "opacity-55",
                        )}
                      >
                        <div className="flex items-start gap-3">
                          <div
                            className={cn(
                              "flex h-8 w-8 shrink-0 items-center justify-center rounded-lg text-xs font-semibold",
                              msg.sender.chatter_type === "bot"
                                ? "bg-indigo-500/15 text-indigo-500 dark:text-indigo-300"
                                : msg.sender.is_self
                                  ? "bg-[var(--accent)] text-[var(--accent-fg)]"
                                  : "bg-[var(--bg-elevated)] text-[var(--text-secondary)]",
                            )}
                          >
                            {msg.sender.chatter_type === "bot" ? (
                              <Bot className="h-4 w-4" />
                            ) : (
                              initials
                            )}
                          </div>

                          <div className="min-w-0 flex-1">
                            <div className="flex flex-wrap items-center gap-1.5">
                              <span className="text-xs font-semibold text-[var(--text-primary)]">
                                {senderName}
                              </span>
                              {msg.sender.is_self && (
                                <span className="rounded bg-[var(--accent-soft)] px-1.5 py-0.2 text-[10px] font-medium text-[var(--accent)]">
                                  本人
                                </span>
                              )}
                              {msg.flags.sent_by_larkport && (
                                <span className="inline-flex items-center gap-0.5 rounded border border-emerald-500/25 bg-emerald-500/10 px-1.5 py-0.2 text-[10px] text-emerald-600 dark:text-emerald-300">
                                  <Sparkles className="h-2.5 w-2.5" />
                                  LarkPort
                                </span>
                              )}
                              {msg.flags.at_me && (
                                <span className="rounded bg-amber-500/15 px-1.5 py-0.2 text-[10px] font-medium text-amber-600 dark:text-amber-300">
                                  @我
                                </span>
                              )}
                              <span className="font-mono-num text-[10.5px] text-[var(--text-muted)]">
                                {formatClockTime(msg.created_at)}
                              </span>
                              {msg.position != null && (
                                <span className="font-mono-num text-[10px] text-[var(--text-faint)]">
                                  #{msg.position}
                                </span>
                              )}
                            </div>

                            {isRecalled ? (
                              <div className="mt-1.5 text-xs italic text-[var(--text-muted)]">
                                此消息已撤回
                              </div>
                            ) : (
                              <div className="mt-1.5 space-y-2">
                                {msg.content.title && (
                                  <div className="text-[13px] font-semibold text-[var(--text-primary)]">
                                    {msg.content.title}
                                  </div>
                                )}
                                {msg.content.text && (
                                  <div className="text-[13px] leading-relaxed whitespace-pre-wrap break-words text-[var(--text-primary)]">
                                    {msg.content.text}
                                  </div>
                                )}
                                {!msg.content.text &&
                                  !msg.content.title &&
                                  msg.content.attachments.length === 0 &&
                                  !msg.content.card && (
                                    <div className="text-xs text-[var(--text-muted)]">
                                      [{messageTypeLabel(msg.msg_type)}]
                                    </div>
                                  )}

                                {/* 卡片摘要 */}
                                {msg.content.card && (
                                  <div className="rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3 text-xs">
                                    <div className="font-semibold text-[var(--text-primary)]">
                                      {msg.content.card.title || "飞书交互卡片"}
                                    </div>
                                    {msg.content.card.summary && (
                                      <p className="mt-1 whitespace-pre-wrap text-[var(--text-secondary)]">
                                        {msg.content.card.summary}
                                      </p>
                                    )}
                                  </div>
                                )}

                                {/* 合并转发摘要 */}
                                {msg.content.merge_forward && (
                                  <div className="rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3 text-xs">
                                    <div className="font-medium text-[var(--text-primary)]">
                                      {msg.content.merge_forward.title || "合并转发消息"}（
                                      {msg.content.merge_forward.messages.length} 条）
                                    </div>
                                    <div className="mt-1.5 space-y-1 border-l-2 border-[var(--border-strong)] pl-2.5 text-[11.5px] text-[var(--text-secondary)]">
                                      {msg.content.merge_forward.messages.slice(0, 4).map((item) => (
                                        <div key={item.msg_id} className="truncate">
                                          <span className="font-medium text-[var(--text-primary)]">
                                            {item.sender.name || item.sender.user_id}：
                                          </span>
                                          {item.text || `[${messageTypeLabel(item.msg_type)}]`}
                                        </div>
                                      ))}
                                    </div>
                                  </div>
                                )}

                                {/* 媒体附件列表 */}
                                {msg.content.attachments.length > 0 && (
                                  <div className="flex flex-wrap gap-2 pt-1">
                                    {msg.content.attachments.map((att) => {
                                      const previewUrl = api.mediaDownloadUrl({
                                        accountId,
                                        chatId: activeChatId,
                                        msgId: msg.msg_id,
                                        mediaKey: att.media_key,
                                        inline: true,
                                      });
                                      const downloadUrl = api.mediaDownloadUrl({
                                        accountId,
                                        chatId: activeChatId,
                                        msgId: msg.msg_id,
                                        mediaKey: att.media_key,
                                      });
                                      if (att.kind === "image" || att.kind === "sticker") {
                                        return (
                                          <button
                                            key={att.media_key}
                                            type="button"
                                            onClick={() => setLightboxUrl(previewUrl)}
                                            className="group/img relative overflow-hidden rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)]"
                                          >
                                            <img
                                              src={previewUrl}
                                              alt={att.filename || "图片"}
                                              className="max-h-48 max-w-[260px] object-cover transition group-hover/img:scale-[1.02]"
                                              loading="lazy"
                                            />
                                          </button>
                                        );
                                      }
                                      return (
                                        <a
                                          key={att.media_key}
                                          href={downloadUrl}
                                          className="inline-flex items-center gap-2.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3 py-2 text-xs transition hover:border-[var(--border-strong)]"
                                        >
                                          <FileText className="h-4 w-4 text-[var(--accent)]" />
                                          <div className="min-w-0">
                                            <div className="max-w-[220px] truncate font-medium text-[var(--text-primary)]">
                                              {att.filename || att.media_key}
                                            </div>
                                            <div className="font-mono-num text-[10.5px] text-[var(--text-muted)]">
                                              {formatBytes(att.size)}
                                            </div>
                                          </div>
                                          <Download className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                                        </a>
                                      );
                                    })}
                                  </div>
                                )}
                              </div>
                            )}
                          </div>
                        </div>

                        {/* 悬浮快捷动作条 */}
                        {!isRecalled && (
                          <div className="pointer-events-none absolute top-2.5 right-3 flex items-center gap-1 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)]/95 p-0.5 opacity-0 shadow-sm backdrop-blur-xs transition group-hover:pointer-events-auto group-hover:opacity-100">
                            <button
                              type="button"
                              onClick={() => setReplyTarget({ mode: "quote", msg })}
                              title="引用回复"
                              className="rounded-md p-1 text-[var(--text-muted)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                            >
                              <Reply className="h-3.5 w-3.5" />
                            </button>
                            <button
                              type="button"
                              onClick={() => setReplyTarget({ mode: "thread", msg })}
                              title="话题内回复"
                              className="rounded-md p-1 text-[var(--text-muted)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                            >
                              <CornerUpLeft className="h-3.5 w-3.5" />
                            </button>
                            <div className="group/react relative">
                              <button
                                type="button"
                                title="添加表情回应"
                                className="rounded-md p-1 text-[var(--text-muted)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                              >
                                <SmilePlus className="h-3.5 w-3.5" />
                              </button>
                              <div className="absolute top-full right-0 z-20 hidden pt-1 group-hover/react:flex">
                                <div className="flex gap-1 rounded-lg border border-[var(--border-strong)] bg-[var(--bg-surface)] p-1 shadow-lg">
                                  {QUICK_REACTIONS.map((item) => (
                                    <button
                                      key={item.key}
                                      type="button"
                                      onClick={() =>
                                        reactionMutation.mutate({
                                          msgId: msg.msg_id,
                                          reaction: item.key,
                                        })
                                      }
                                      className="rounded px-1.5 py-0.5 text-[11px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                                    >
                                      {item.label}
                                    </button>
                                  ))}
                                </div>
                              </div>
                            </div>
                            {msg.sender.is_self && (
                              <button
                                type="button"
                                onClick={() => recallMutation.mutate(msg.msg_id)}
                                title="撤回此消息"
                                className="rounded-md p-1 text-[var(--text-muted)] hover:bg-[var(--status-danger-soft)] hover:text-[var(--status-danger)]"
                              >
                                <Trash2 className="h-3.5 w-3.5" />
                              </button>
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                  <div ref={messagesEndRef} />
                </div>
              )}
            </div>

            {/* 底部消息发送器 */}
            <div className="border-t border-[var(--border-hairline)] bg-[var(--bg-surface)] px-5 py-3.5">
              <div className="mx-auto max-w-[860px] space-y-2">
                {replyTarget && (
                  <div className="flex items-center justify-between gap-2 rounded-lg border border-[var(--accent)]/25 bg-[var(--accent-soft)] px-3 py-1.5 text-xs">
                    <div className="min-w-0 truncate text-[var(--text-primary)]">
                      <span className="font-medium text-[var(--accent)]">
                        {replyTarget.mode === "quote" ? "引用回复" : "话题回复"} ·{" "}
                        {replyTarget.msg.sender.name || replyTarget.msg.sender.user_id}：
                      </span>
                      <span className="text-[var(--text-secondary)]">
                        {replyTarget.msg.content.text || `[${messageTypeLabel(replyTarget.msg.msg_type)}]`}
                      </span>
                    </div>
                    <button
                      type="button"
                      onClick={() => setReplyTarget(null)}
                      className="rounded p-0.5 text-[var(--text-muted)] hover:text-[var(--text-primary)]"
                    >
                      <X className="h-3.5 w-3.5" />
                    </button>
                  </div>
                )}

                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5">
                    <div className="inline-flex rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] p-0.5 text-[11px]">
                      <button
                        type="button"
                        onClick={() => setComposerKind("text")}
                        className={cn(
                          "rounded-md px-2 py-0.5 font-medium transition",
                          composerKind === "text"
                            ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                            : "text-[var(--text-muted)]",
                        )}
                      >
                        纯文本
                      </button>
                      <button
                        type="button"
                        onClick={() => setComposerKind("markdown")}
                        className={cn(
                          "rounded-md px-2 py-0.5 font-medium transition",
                          composerKind === "markdown"
                            ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                            : "text-[var(--text-muted)]",
                        )}
                      >
                        Markdown 富文本
                      </button>
                    </div>

                    <input
                      ref={imageInputRef}
                      type="file"
                      accept="image/*"
                      className="hidden"
                      onChange={(e) => void handleUploadAndSend("image", e)}
                    />
                    <input
                      ref={fileInputRef}
                      type="file"
                      className="hidden"
                      onChange={(e) => void handleUploadAndSend("file", e)}
                    />
                    <button
                      type="button"
                      disabled={uploading}
                      onClick={() => imageInputRef.current?.click()}
                      className="inline-flex h-7 items-center gap-1 rounded-lg border border-[var(--border-hairline)] px-2 text-[11px] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-50"
                    >
                      <ImageIcon className="h-3.5 w-3.5" />
                      发图片
                    </button>
                    <button
                      type="button"
                      disabled={uploading}
                      onClick={() => fileInputRef.current?.click()}
                      className="inline-flex h-7 items-center gap-1 rounded-lg border border-[var(--border-hairline)] px-2 text-[11px] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-50"
                    >
                      <Paperclip className="h-3.5 w-3.5" />
                      发文件
                    </button>
                    {uploading && (
                      <span className="inline-flex items-center gap-1 text-[11px] text-[var(--accent)]">
                        <Loader2 className="h-3 w-3 animate-spin" />
                        上传发送中...
                      </span>
                    )}
                  </div>

                  <span className="text-[11px] text-[var(--text-muted)]">
                    Ctrl + Enter 快捷发送
                  </span>
                </div>

                {composerKind === "markdown" && (
                  <input
                    value={markdownTitle}
                    onChange={(e) => setMarkdownTitle(e.target.value)}
                    placeholder="可选富文本标题..."
                    className="h-8 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
                  />
                )}

                <div className="flex items-end gap-2">
                  <textarea
                    rows={2}
                    value={draft}
                    onChange={(e) => setDraft(e.target.value)}
                    onKeyDown={(e) => {
                      if ((e.ctrlKey || e.metaKey) && e.key === "Enter" && draft.trim()) {
                        e.preventDefault();
                        sendMutation.mutate();
                      }
                    }}
                    placeholder={
                      composerKind === "markdown"
                        ? "支持 **加粗**、`代码`、[链接](https://...) 与换行..."
                        : `以账号 ${accountId} 向当前会话发送消息...`
                    }
                    className="max-h-36 min-h-[56px] flex-1 resize-y rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3.5 py-2.5 text-[13px] leading-relaxed text-[var(--text-primary)] outline-none transition placeholder:text-[var(--text-faint)] focus:border-[var(--border-focus)]"
                  />
                  <button
                    type="button"
                    disabled={!draft.trim() || sendMutation.isPending}
                    onClick={() => sendMutation.mutate()}
                    className="inline-flex h-10 shrink-0 items-center gap-1.5 rounded-xl bg-[var(--accent)] px-4 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
                  >
                    {sendMutation.isPending ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : (
                      <Send className="h-3.5 w-3.5" />
                    )}
                    发送
                  </button>
                </div>
              </div>
            </div>
          </>
        )}
      </section>

      {/* 图片大图灯箱 */}
      {lightboxUrl && (
        <div
          className="animate-fade-in fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-6 backdrop-blur-sm"
          onClick={() => setLightboxUrl(null)}
        >
          <img
            src={lightboxUrl}
            alt="大图预览"
            className="max-h-[90vh] max-w-[92vw] rounded-xl object-contain shadow-2xl"
          />
        </div>
      )}
    </div>
  );
}
