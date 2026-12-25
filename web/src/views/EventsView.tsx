import { useQuery } from "@tanstack/react-query";
import {
  Activity,
  ExternalLink,
  History,
  Pause,
  Play,
  RefreshCw,
  Search,
  Trash2,
  X,
} from "lucide-react";
import { useMemo, useState } from "react";
import { JsonViewer } from "@/components/JsonViewer";
import { DeliveryBadge, RegionBadge, SseStatusDot } from "@/components/StatusBadge";
import { api } from "@/lib/api";
import { cn } from "@/lib/cn";
import {
  formatClockTime,
  formatDateTime,
  messageTypeLabel,
  summarizeEvent,
} from "@/lib/format";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary, DeliveryMode, EventEnvelope, EventType } from "@/types/api";

export function EventsView({ accounts }: { accounts: AccountSummary[] }) {
  const selectedAccount = useAppStore((s) => s.selectedAccount);
  const sseState = useAppStore((s) => s.sseState);
  const ssePaused = useAppStore((s) => s.ssePaused);
  const setSsePaused = useAppStore((s) => s.setSsePaused);
  const liveEvents = useAppStore((s) => s.liveEvents);
  const clearLiveEvents = useAppStore((s) => s.clearLiveEvents);
  const openChatTarget = useAppStore((s) => s.openChatTarget);

  const [mode, setMode] = useState<"live" | "replay">("live");
  const [eventTypeFilter, setEventTypeFilter] = useState<"all" | EventType>("all");
  const [deliveryFilter, setDeliveryFilter] = useState<"all" | DeliveryMode>("all");
  const [keyword, setKeyword] = useState("");
  const [replayLimit, setReplayLimit] = useState(100);
  const [replayChatId, setReplayChatId] = useState("");
  const [inspected, setInspected] = useState<EventEnvelope | null>(null);

  const replayQuery = useQuery({
    queryKey: ["events-replay", selectedAccount, replayChatId.trim(), replayLimit],
    enabled: mode === "replay",
    queryFn: () =>
      api.replayEvents({
        account: selectedAccount === "all" ? undefined : selectedAccount,
        chat_id: replayChatId.trim() || undefined,
        limit: replayLimit,
      }),
  });

  const sourceList = useMemo(() => {
    if (mode === "live") {
      return selectedAccount === "all"
        ? liveEvents
        : liveEvents.filter((e) => e.account_id === selectedAccount);
    }
    return [...(replayQuery.data?.events ?? [])].reverse();
  }, [liveEvents, mode, replayQuery.data?.events, selectedAccount]);

  const filteredEvents = useMemo(() => {
    const q = keyword.trim().toLowerCase();
    return sourceList.filter((ev) => {
      if (eventTypeFilter !== "all" && ev.event_type !== eventTypeFilter) return false;
      if (deliveryFilter !== "all" && ev.delivery_mode !== deliveryFilter) return false;
      if (!q) return true;
      const summary = summarizeEvent(ev);
      return (
        summary.title.toLowerCase().includes(q) ||
        summary.subtitle.toLowerCase().includes(q) ||
        String(ev.seq_id).includes(q) ||
        (ev.account_id?.toLowerCase().includes(q) ?? false)
      );
    });
  }, [deliveryFilter, eventTypeFilter, keyword, sourceList]);

  const eventTypeBadge = (type: EventType) => {
    switch (type) {
      case "message.received":
        return "text-sky-600 dark:text-sky-300 bg-sky-500/10 border-sky-500/20";
      case "message.recalled":
        return "text-amber-600 dark:text-amber-300 bg-amber-500/10 border-amber-500/20";
      case "account.status_changed":
        return "text-rose-600 dark:text-rose-300 bg-rose-500/10 border-rose-500/20";
      default:
        return "text-[var(--text-muted)] bg-[var(--bg-elevated)] border-transparent";
    }
  };

  return (
    <div className="flex h-full min-h-0 flex-col">
      {/* 顶栏控制条 */}
      <div className="flex flex-col gap-3 border-b border-[var(--border-hairline)] bg-[var(--bg-surface)] px-5 py-3.5 lg:px-7">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <h1 className="text-base font-semibold text-[var(--text-primary)]">事件流检查器</h1>
            <div className="inline-flex rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] p-0.5 text-xs">
              <button
                type="button"
                onClick={() => setMode("live")}
                className={cn(
                  "inline-flex items-center gap-1.5 rounded-md px-2.5 py-1 font-medium transition",
                  mode === "live"
                    ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                    : "text-[var(--text-muted)] hover:text-[var(--text-primary)]",
                )}
              >
                <Activity className="h-3.5 w-3.5" />
                实时 SSE 流
              </button>
              <button
                type="button"
                onClick={() => setMode("replay")}
                className={cn(
                  "inline-flex items-center gap-1.5 rounded-md px-2.5 py-1 font-medium transition",
                  mode === "replay"
                    ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                    : "text-[var(--text-muted)] hover:text-[var(--text-primary)]",
                )}
              >
                <History className="h-3.5 w-3.5" />
                历史回放
              </button>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {mode === "live" ? (
              <>
                <SseStatusDot state={sseState} paused={ssePaused} />
                <button
                  type="button"
                  onClick={() => setSsePaused(!ssePaused)}
                  className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] px-2.5 text-xs font-medium text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
                >
                  {ssePaused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                  {ssePaused ? "恢复接收" : "暂停接收"}
                </button>
                <button
                  type="button"
                  onClick={() => {
                    clearLiveEvents();
                    setInspected(null);
                  }}
                  className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] px-2.5 text-xs font-medium text-[var(--text-secondary)] transition hover:border-[var(--status-danger)]/35 hover:text-[var(--status-danger)]"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  清空
                </button>
              </>
            ) : (
              <>
                <input
                  value={replayChatId}
                  onChange={(e) => setReplayChatId(e.target.value)}
                  placeholder="可选 chat_id 过滤"
                  className="font-mono-num h-8 w-44 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-2.5 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
                />
                <select
                  value={replayLimit}
                  onChange={(e) => setReplayLimit(Number(e.target.value))}
                  className="font-mono-num h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-2 text-xs text-[var(--text-primary)] outline-none"
                >
                  <option value={50}>最近 50 条</option>
                  <option value={100}>最近 100 条</option>
                  <option value={300}>最近 300 条</option>
                  <option value={500}>最近 500 条</option>
                </select>
                <button
                  type="button"
                  onClick={() => void replayQuery.refetch()}
                  className="inline-flex h-8 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-3 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
                >
                  <RefreshCw className={cn("h-3.5 w-3.5", replayQuery.isFetching && "animate-spin")} />
                  拉取回放
                </button>
              </>
            )}
          </div>
        </div>

        {/* 二级过滤条 */}
        <div className="flex flex-wrap items-center gap-2">
          <div className="relative min-w-[200px] flex-1">
            <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-muted)]" />
            <input
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              placeholder="过滤关键词、群名、发送人或 seq_id..."
              className="h-8 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] pr-3 pl-8 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
            />
          </div>

          <select
            value={eventTypeFilter}
            onChange={(e) => setEventTypeFilter(e.target.value as "all" | EventType)}
            className="h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] pr-7 pl-2.5 text-xs text-[var(--text-secondary)] outline-none focus:border-[var(--border-focus)]"
          >
            <option value="all">全部事件类型</option>
            <option value="message.received">message.received</option>
            <option value="message.recalled">message.recalled</option>
            <option value="account.status_changed">account.status_changed</option>
          </select>

          <select
            value={deliveryFilter}
            onChange={(e) => setDeliveryFilter(e.target.value as "all" | DeliveryMode)}
            className="h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] pr-7 pl-2.5 text-xs text-[var(--text-secondary)] outline-none focus:border-[var(--border-focus)]"
          >
            <option value="all">全部投递模式</option>
            <option value="realtime">实时推送</option>
            <option value="backfill">缺口补拉</option>
            <option value="system">系统事件</option>
          </select>

          <span className="font-mono-num text-[11px] text-[var(--text-muted)]">
            命中 {filteredEvents.length} 条
          </span>
        </div>
      </div>

      {/* 主体：事件列表 + 右侧检查器抽屉 */}
      <div className="flex min-h-0 flex-1 overflow-hidden">
        <div className="min-w-0 flex-1 overflow-y-auto">
          {mode === "replay" && replayQuery.isLoading ? (
            <div className="flex h-64 items-center justify-center text-xs text-[var(--text-muted)]">
              正在从 SQLite 回放历史事件...
            </div>
          ) : filteredEvents.length === 0 ? (
            <div className="flex h-64 flex-col items-center justify-center px-6 text-center">
              <p className="text-sm font-medium text-[var(--text-primary)]">
                {mode === "live" ? "暂无实时入站事件" : "没有匹配的历史事件"}
              </p>
              <p className="mt-1 text-xs text-[var(--text-muted)]">
                {mode === "live"
                  ? "你可以切换至「历史回放」查阅归档事件，或向任意已接入账号发送一条测试消息。"
                  : "尝试放宽筛选条件，或确认目标账号已产生历史事件。"}
              </p>
              {mode === "live" && (
                <button
                  type="button"
                  onClick={() => setMode("replay")}
                  className="mt-4 inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-3 text-xs font-medium text-[var(--text-primary)] transition hover:border-[var(--border-strong)]"
                >
                  <History className="h-3.5 w-3.5" />
                  查看历史回放
                </button>
              )}
            </div>
          ) : (
            <div className="divide-y divide-[var(--border-hairline)]">
              {filteredEvents.map((ev) => {
                const summary = summarizeEvent(ev);
                const selected = inspected?.event_id === ev.event_id;
                const isMsg = ev.event_type === "message.received";
                return (
                  <button
                    key={ev.event_id}
                    type="button"
                    onClick={() => setInspected(ev)}
                    className={cn(
                      "flex w-full items-center gap-3 px-5 py-3 text-left transition lg:px-7",
                      selected ? "bg-[var(--bg-active)]" : "hover:bg-[var(--bg-hover)]",
                    )}
                  >
                    <span className="font-mono-num w-14 shrink-0 text-[11px] font-medium text-[var(--text-muted)]">
                      #{ev.seq_id}
                    </span>
                    <span className="font-mono-num w-16 shrink-0 text-[11px] text-[var(--text-muted)]">
                      {formatClockTime(ev.emitted_at)}
                    </span>
                    <span
                      className={cn(
                        "font-mono-num hidden w-40 shrink-0 truncate rounded border px-1.5 py-0.5 text-[10.5px] xl:inline-block",
                        eventTypeBadge(ev.event_type),
                      )}
                    >
                      {ev.event_type}
                    </span>
                    <DeliveryBadge mode={ev.delivery_mode} />
                    {ev.account_id && (
                      <span className="font-mono-num hidden rounded bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-secondary)] md:inline-block">
                        {ev.account_id}
                      </span>
                    )}
                    <div className="min-w-0 flex-1">
                      <div className="flex items-center gap-1.5">
                        <span className="truncate text-xs font-medium text-[var(--text-primary)]">
                          {summary.title}
                        </span>
                        {isMsg && ev.data.flags.at_me && (
                          <span className="rounded bg-[var(--accent-soft)] px-1 py-0.2 text-[10px] font-medium text-[var(--accent)]">
                            @我
                          </span>
                        )}
                        {isMsg && ev.data.flags.sent_by_larkport && (
                          <span className="rounded bg-[var(--bg-elevated)] px-1 py-0.2 text-[10px] text-[var(--text-muted)]">
                            LarkPort 出站
                          </span>
                        )}
                      </div>
                      <div className="mt-0.5 truncate text-xs text-[var(--text-secondary)]">
                        {summary.subtitle}
                      </div>
                    </div>
                  </button>
                );
              })}
            </div>
          )}
        </div>

        {/* 右侧检查器抽屉 */}
        {inspected && (
          <aside className="animate-drawer-in flex w-full max-w-[460px] shrink-0 flex-col border-l border-[var(--border-hairline)] bg-[var(--bg-surface)]">
            <div className="flex items-center justify-between border-b border-[var(--border-hairline)] px-5 py-3.5">
              <div>
                <div className="flex items-center gap-2">
                  <span className="font-mono-num text-xs font-semibold text-[var(--text-primary)]">
                    Event #{inspected.seq_id}
                  </span>
                  <DeliveryBadge mode={inspected.delivery_mode} />
                  {inspected.region && <RegionBadge region={inspected.region} />}
                </div>
                <div className="font-mono-num mt-0.5 text-[11px] text-[var(--text-muted)]">
                  {formatDateTime(inspected.emitted_at)}
                </div>
              </div>
              <button
                type="button"
                onClick={() => setInspected(null)}
                className="rounded-lg p-1 text-[var(--text-muted)] transition hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
              >
                <X className="h-4 w-4" />
              </button>
            </div>

            <div className="flex-1 space-y-4 overflow-y-auto p-5">
              {/* 结构化关键摘要 */}
              <div className="grid grid-cols-2 gap-2.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3 text-xs">
                <div>
                  <div className="text-[10.5px] text-[var(--text-muted)]">事件类型</div>
                  <div className="font-mono-num mt-0.5 font-medium text-[var(--text-primary)]">
                    {inspected.event_type}
                  </div>
                </div>
                <div>
                  <div className="text-[10.5px] text-[var(--text-muted)]">所属账号</div>
                  <div className="font-mono-num mt-0.5 font-medium text-[var(--text-primary)]">
                    {inspected.account_id || "system"}
                  </div>
                </div>
                {inspected.event_type === "message.received" && (
                  <>
                    <div>
                      <div className="text-[10.5px] text-[var(--text-muted)]">会话</div>
                      <div className="mt-0.5 truncate font-medium text-[var(--text-primary)]">
                        {inspected.data.chat.name || inspected.data.chat.chat_id}
                      </div>
                    </div>
                    <div>
                      <div className="text-[10.5px] text-[var(--text-muted)]">消息类型</div>
                      <div className="mt-0.5 font-medium text-[var(--text-primary)]">
                        {messageTypeLabel(inspected.data.msg_type)}
                      </div>
                    </div>
                  </>
                )}
              </div>

              {inspected.event_type === "message.received" && inspected.account_id && (
                <button
                  type="button"
                  onClick={() =>
                    openChatTarget({
                      accountId:
                        inspected.account_id || accounts[0]?.account_id || "default",
                      chatId: inspected.data.chat.chat_id,
                    })
                  }
                  className="inline-flex h-8 w-full items-center justify-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] text-xs font-medium text-[var(--text-primary)] transition hover:border-[var(--border-strong)]"
                >
                  <ExternalLink className="h-3.5 w-3.5 text-[var(--accent)]" />
                  在会话工作台中打开此对话
                </button>
              )}

              {/* 图片附件快速预览 */}
              {inspected.event_type === "message.received" &&
                inspected.account_id &&
                inspected.data.content.attachments.length > 0 && (
                  <div className="space-y-2">
                    <div className="text-[11px] font-medium text-[var(--text-muted)]">
                      提取附件（{inspected.data.content.attachments.length}）
                    </div>
                    <div className="grid grid-cols-2 gap-2">
                      {inspected.data.content.attachments.map((att) => {
                        const url = api.mediaDownloadUrl({
                          accountId: inspected.account_id!,
                          chatId: inspected.data.chat.chat_id,
                          msgId: inspected.data.msg_id,
                          mediaKey: att.media_key,
                          inline: att.kind === "image",
                        });
                        if (att.kind === "image") {
                          return (
                            <a
                              key={att.media_key}
                              href={url}
                              target="_blank"
                              rel="noreferrer"
                              className="overflow-hidden rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)]"
                            >
                              <img
                                src={url}
                                alt={att.filename || "图片附件"}
                                className="h-28 w-full object-cover"
                                loading="lazy"
                              />
                            </a>
                          );
                        }
                        return (
                          <a
                            key={att.media_key}
                            href={url}
                            className="col-span-2 flex items-center justify-between rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3 py-2 text-xs text-[var(--text-primary)] hover:border-[var(--border-strong)]"
                          >
                            <span className="truncate">{att.filename || att.media_key}</span>
                            <span className="text-[11px] text-[var(--accent)]">下载</span>
                          </a>
                        );
                      })}
                    </div>
                  </div>
                )}

              <JsonViewer data={inspected} maxHeight="max-h-[420px]" />
            </div>
          </aside>
        )}
      </div>
    </div>
  );
}
