import { useMutation, useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  AlertTriangle,
  ArrowUpRight,
  Clock,
  Copy,
  Hash,
  MessageSquare,
  Plus,
  QrCode,
  Radio,
  RefreshCw,
  Trash2,
  Users,
} from "lucide-react";
import { useMemo, useState } from "react";
import {
  AccountStatusBadge,
  DeliveryBadge,
  RegionBadge,
  SseStatusDot,
} from "@/components/StatusBadge";
import { ApiClientError, api } from "@/lib/api";
import { cn } from "@/lib/cn";
import {
  copyToClipboard,
  formatClockTime,
  formatRelativeTime,
  formatUptime,
  summarizeEvent,
} from "@/lib/format";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary, Region, StatusResponse } from "@/types/api";

export function OverviewView({
  status,
  accounts,
  isRefreshing,
  onRefresh,
}: {
  status?: StatusResponse;
  accounts: AccountSummary[];
  isRefreshing: boolean;
  onRefresh: () => void;
}) {
  const queryClient = useQueryClient();
  const openQrModal = useAppStore((s) => s.openQrModal);
  const navigate = useAppStore((s) => s.navigate);
  const setSelectedAccount = useAppStore((s) => s.setSelectedAccount);
  const pushToast = useAppStore((s) => s.pushToast);
  const sseState = useAppStore((s) => s.sseState);
  const ssePaused = useAppStore((s) => s.ssePaused);
  const sseLatestSeq = useAppStore((s) => s.sseLatestSeq);
  const liveEvents = useAppStore((s) => s.liveEvents);

  const [regionFilter, setRegionFilter] = useState<"all" | Region>("all");
  const [deleteTarget, setDeleteTarget] = useState<AccountSummary | null>(null);
  const [purgeData, setPurgeData] = useState(false);

  const reconnectMutation = useMutation({
    mutationFn: (accountId: string) => api.reconnectAccount(accountId),
    onSuccess: (_data, accountId) => {
      void queryClient.invalidateQueries({ queryKey: ["status"] });
      void queryClient.invalidateQueries({ queryKey: ["accounts"] });
      pushToast({
        tone: "success",
        title: `已触发 ${accountId} 重连与缺口补拉`,
      });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "触发重连失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const deleteMutation = useMutation({
    mutationFn: ({ accountId, purge }: { accountId: string; purge: boolean }) =>
      api.deleteAccount(accountId, purge),
    onSuccess: (_data, { accountId, purge }) => {
      setDeleteTarget(null);
      setPurgeData(false);
      queryClient.removeQueries({
        predicate: ({ queryKey }) => queryKey[1] === accountId || queryKey[0] === "events-replay",
      });
      useAppStore.setState((state) => ({
        selectedAccount: state.selectedAccount === accountId ? "all" : state.selectedAccount,
        liveEvents: state.liveEvents.filter((event) => event.account_id !== accountId),
        pendingChatTarget: state.pendingChatTarget?.accountId === accountId ? null : state.pendingChatTarget,
      }));
      void queryClient.invalidateQueries({ queryKey: ["status"] });
      void queryClient.invalidateQueries({ queryKey: ["accounts"] });
      pushToast({
        tone: "info",
        title: `已移除账号 ${accountId}`,
        description: purge ? "凭证与历史归档数据已同步清理" : "已停止连接并清除登录凭证",
      });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "移除账号失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const filteredAccounts = useMemo(() => {
    if (regionFilter === "all") return accounts;
    return accounts.filter((a) => a.region === regionFilter);
  }, [accounts, regionFilter]);

  const onlineCount = accounts.filter((a) => a.status === "running").length;
  const alertCount = accounts.filter((a) => a.status === "auth_required").length;
  const latestSeq = Math.max(status?.latest_seq_id ?? 0, sseLatestSeq);

  const handleCopyId = async (label: string, val: string) => {
    if (await copyToClipboard(val)) {
      pushToast({ tone: "info", title: `已复制 ${label}`, description: val });
    }
  };

  return (
    <div className="mx-auto max-w-[1320px] space-y-6 p-5 lg:p-7">
      {/* 顶部标题与高频动作栏 */}
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-[var(--text-primary)]">
            多账号通信总览
          </h1>
          <p className="mt-1 text-xs text-[var(--text-secondary)]">
            统一观测所有飞书 / Lark 个人账号长连接状态、扫码接入与实时事件水位
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={onRefresh}
            disabled={isRefreshing}
            className="inline-flex h-9 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-3 text-xs font-medium text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-60"
          >
            <RefreshCw className={cn("h-3.5 w-3.5", isRefreshing && "animate-spin")} />
            刷新状态
          </button>
          <button
            type="button"
            onClick={() => openQrModal()}
            className="inline-flex h-9 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-3.5 text-xs font-medium text-[var(--accent-fg)] shadow-xs transition hover:bg-[var(--accent-hover)]"
          >
            <Plus className="h-4 w-4" />
            扫码接入新账号
          </button>
        </div>
      </div>

      {/* 4 枚核心 KPI 精密指标卡 */}
      <div className="grid gap-3.5 sm:grid-cols-2 xl:grid-cols-4">
        <div className="surface-card rounded-2xl p-4">
          <div className="flex items-center justify-between text-xs text-[var(--text-muted)]">
            <span>在线账号</span>
            <Users className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="mt-3 flex items-baseline gap-2">
            <span className="font-mono-num text-2xl font-semibold tracking-tight text-[var(--text-primary)]">
              {onlineCount}
            </span>
            <span className="font-mono-num text-xs text-[var(--text-muted)]">
              / {accounts.length} 已配置
            </span>
          </div>
          <div className="mt-2 text-[11px] text-[var(--text-secondary)]">
            {alertCount > 0 ? (
              <span className="text-[var(--status-danger)]">{alertCount} 个账号需要重新扫码</span>
            ) : accounts.length === 0 ? (
              "尚未接入账号，点击右上角扫码"
            ) : (
              "全部长连接运行健康"
            )}
          </div>
        </div>

        <div className="surface-card rounded-2xl p-4">
          <div className="flex items-center justify-between text-xs text-[var(--text-muted)]">
            <span>全局事件序号</span>
            <Hash className="h-4 w-4 text-[var(--status-ok)]" />
          </div>
          <div className="mt-3 flex items-baseline gap-2">
            <span className="font-mono-num text-2xl font-semibold tracking-tight text-[var(--text-primary)]">
              {latestSeq.toLocaleString("en-US")}
            </span>
          </div>
          <div className="mt-2 text-[11px] text-[var(--text-secondary)]">
            单调递增游标，驱动无漏断点续传
          </div>
        </div>

        <div className="surface-card rounded-2xl p-4">
          <div className="flex items-center justify-between text-xs text-[var(--text-muted)]">
            <span>服务端持续运行</span>
            <Clock className="h-4 w-4 text-sky-500" />
          </div>
          <div className="mt-3 flex items-baseline gap-2">
            <span className="font-mono-num text-2xl font-semibold tracking-tight text-[var(--text-primary)]">
              {formatUptime(status?.uptime_sec ?? 0)}
            </span>
          </div>
          <div className="font-mono-num mt-2 text-[11px] text-[var(--text-secondary)]">
            内核版本 v{status?.version ?? "—"}
          </div>
        </div>

        <div className="surface-card rounded-2xl p-4">
          <div className="flex items-center justify-between text-xs text-[var(--text-muted)]">
            <span>实时推流通道</span>
            <Radio className="h-4 w-4 text-emerald-500" />
          </div>
          <div className="mt-3 flex items-center gap-2">
            <span className="text-xl font-semibold tracking-tight text-[var(--text-primary)]">
              {ssePaused
                ? "已暂停"
                : sseState === "connected"
                  ? "已在线"
                  : sseState === "connecting"
                    ? "连接中"
                    : "已断开"}
            </span>
            <SseStatusDot state={sseState} paused={ssePaused} />
          </div>
          <div className="mt-2 flex items-center justify-between text-[11px] text-[var(--text-secondary)]">
            <span className="font-mono-num">已缓冲 {liveEvents.length} 条</span>
            <button
              type="button"
              onClick={() => navigate("events")}
              className="inline-flex items-center gap-0.5 text-[var(--accent)] hover:underline"
            >
              事件流
              <ArrowUpRight className="h-3 w-3" />
            </button>
          </div>
        </div>
      </div>

      {/* 多账号矩阵管理区 */}
      <section className="space-y-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2.5">
            <h2 className="text-sm font-semibold text-[var(--text-primary)]">已接入账号</h2>
            <span className="font-mono-num rounded-full bg-[var(--bg-elevated)] px-2 py-0.5 text-[11px] text-[var(--text-muted)]">
              {filteredAccounts.length}
            </span>
          </div>

          <div className="inline-flex rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] p-0.5 text-xs">
            {(
              [
                ["all", "全部区域"],
                ["feishu", "飞书国内"],
                ["lark", "Lark 国际"],
              ] as const
            ).map(([val, label]) => (
              <button
                key={val}
                type="button"
                onClick={() => setRegionFilter(val)}
                className={cn(
                  "rounded-md px-2.5 py-1 text-xs font-medium transition",
                  regionFilter === val
                    ? "bg-[var(--bg-elevated)] text-[var(--text-primary)]"
                    : "text-[var(--text-muted)] hover:text-[var(--text-primary)]",
                )}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        {filteredAccounts.length === 0 ? (
          <div className="surface-card bg-precision-grid flex flex-col items-center justify-center rounded-2xl px-6 py-14 text-center">
            <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-[var(--accent-soft)] text-[var(--accent)]">
              <QrCode className="h-6 w-6" />
            </div>
            <h3 className="mt-4 text-sm font-semibold text-[var(--text-primary)]">
              {accounts.length === 0 ? "还没有绑定任何飞书 / Lark 账号" : "当前筛选条件下暂无账号"}
            </h3>
            <p className="mt-1 max-w-md text-xs leading-relaxed text-[var(--text-secondary)]">
              无需开放平台审批，直接扫码即可为你的 AI Agent 和中后台接入一个或多个个人账号，支持国内飞书与国际版 Lark 同时在线。
            </p>
            <button
              type="button"
              onClick={() => openQrModal()}
              className="mt-5 inline-flex h-9 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-4 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
            >
              <QrCode className="h-3.5 w-3.5" />
              立即扫码登录
            </button>
          </div>
        ) : (
          <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
            {filteredAccounts.map((acc) => {
              const isReconnectingThis =
                reconnectMutation.isPending && reconnectMutation.variables === acc.account_id;
              return (
                <div
                  key={acc.account_id}
                  className={cn(
                    "surface-card group flex flex-col justify-between rounded-2xl p-5 transition hover:border-[var(--border-strong)]",
                    acc.status === "auth_required" && "border-[var(--status-danger)]/35",
                  )}
                >
                  <div>
                    <div className="flex items-start justify-between gap-3">
                      <div className="min-w-0">
                        <div className="flex items-center gap-2">
                          <span className="font-mono-num truncate text-[15px] font-semibold text-[var(--text-primary)]">
                            {acc.account_id}
                          </span>
                          <RegionBadge region={acc.region} />
                        </div>
                        <div className="mt-1 truncate text-xs text-[var(--text-secondary)]">
                          {acc.user_name || "尚未获取昵称"}
                        </div>
                      </div>
                      <AccountStatusBadge status={acc.status} />
                    </div>

                    <div className="mt-4 space-y-1.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)]/70 px-3 py-2.5 text-[11.5px]">
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[var(--text-muted)]">User ID</span>
                        {acc.user_id ? (
                          <button
                            type="button"
                            onClick={() => void handleCopyId("User ID", acc.user_id!)}
                            className="font-mono-num inline-flex items-center gap-1 text-[var(--text-secondary)] transition hover:text-[var(--text-primary)]"
                          >
                            <span className="max-w-[160px] truncate">{acc.user_id}</span>
                            <Copy className="h-3 w-3 opacity-60" />
                          </button>
                        ) : (
                          <span className="font-mono-num text-[var(--text-faint)]">—</span>
                        )}
                      </div>
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[var(--text-muted)]">最近同步</span>
                        <span className="font-mono-num text-[var(--text-secondary)]">
                          {formatRelativeTime(acc.updated_at)}
                        </span>
                      </div>
                    </div>

                    {acc.last_error && (
                      <div className="mt-3 flex items-start gap-2 rounded-xl border border-[var(--status-danger)]/25 bg-[var(--status-danger-soft)] px-3 py-2 text-[11.5px] leading-relaxed text-[var(--status-danger)]">
                        <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                        <span className="break-all">{acc.last_error}</span>
                      </div>
                    )}
                  </div>

                  {/* 操作脚栏 */}
                  <div className="mt-4 flex flex-wrap items-center gap-1.5 border-t border-[var(--border-hairline)] pt-3.5">
                    {acc.status === "auth_required" ? (
                      <button
                        type="button"
                        onClick={() =>
                          openQrModal({
                            accountId: acc.account_id,
                            region: acc.region,
                            lockAccount: true,
                            initialTab: "qr",
                          })
                        }
                        className="inline-flex h-8 flex-1 items-center justify-center gap-1.5 rounded-lg bg-[var(--status-danger)] px-3 text-xs font-medium text-white transition hover:opacity-90"
                      >
                        <QrCode className="h-3.5 w-3.5" />
                        立即重扫认证
                      </button>
                    ) : (
                      <button
                        type="button"
                        onClick={() => {
                          setSelectedAccount(acc.account_id);
                          navigate("chats");
                        }}
                        className="inline-flex h-8 flex-1 items-center justify-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-3 text-xs font-medium text-[var(--text-primary)] transition hover:border-[var(--border-strong)]"
                      >
                        <MessageSquare className="h-3.5 w-3.5 text-[var(--accent)]" />
                        会话工作台
                      </button>
                    )}

                    <button
                      type="button"
                      onClick={() =>
                        openQrModal({
                          accountId: acc.account_id,
                          region: acc.region,
                          lockAccount: true,
                          initialTab: "qr",
                        })
                      }
                      title="重新扫码或更新登录凭证"
                      className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
                    >
                      <QrCode className="h-3.5 w-3.5" />
                    </button>

                    <button
                      type="button"
                      disabled={isReconnectingThis}
                      onClick={() => reconnectMutation.mutate(acc.account_id)}
                      title="触发重连与缺口补拉"
                      className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)] disabled:opacity-50"
                    >
                      <RefreshCw
                        className={cn("h-3.5 w-3.5", isReconnectingThis && "animate-spin")}
                      />
                    </button>

                    <button
                      type="button"
                      onClick={() => {
                        setDeleteTarget(acc);
                        setPurgeData(false);
                      }}
                      title="移除此账号"
                      className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] text-[var(--text-muted)] transition hover:border-[var(--status-danger)]/35 hover:bg-[var(--status-danger-soft)] hover:text-[var(--status-danger)]"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </section>

      {/* 最近实时事件速览 */}
      <section className="surface-card overflow-hidden rounded-2xl">
        <div className="flex items-center justify-between border-b border-[var(--border-hairline)] px-5 py-3.5">
          <div className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-[var(--accent)]" />
            <h2 className="text-sm font-semibold text-[var(--text-primary)]">实时事件脉搏</h2>
          </div>
          <button
            type="button"
            onClick={() => navigate("events")}
            className="inline-flex items-center gap-1 text-xs font-medium text-[var(--accent)] hover:underline"
          >
            打开完整检查器
            <ArrowUpRight className="h-3.5 w-3.5" />
          </button>
        </div>

        {liveEvents.length === 0 ? (
          <div className="px-5 py-9 text-center text-xs text-[var(--text-muted)]">
            已订阅远端 SSE 事件流，有新消息或账号状态变化时会立即在此呈现
          </div>
        ) : (
          <div className="divide-y divide-[var(--border-hairline)]">
            {liveEvents.slice(0, 8).map((ev) => {
              const summary = summarizeEvent(ev);
              return (
                <button
                  key={ev.event_id}
                  type="button"
                  onClick={() => navigate("events")}
                  className="flex w-full items-center gap-3 px-5 py-2.5 text-left transition hover:bg-[var(--bg-hover)]"
                >
                  <span className="font-mono-num w-14 shrink-0 text-[11px] text-[var(--text-muted)]">
                    #{ev.seq_id}
                  </span>
                  <span className="font-mono-num w-16 shrink-0 text-[11px] text-[var(--text-muted)]">
                    {formatClockTime(ev.emitted_at)}
                  </span>
                  {ev.account_id && (
                    <span className="font-mono-num hidden rounded bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-secondary)] sm:inline-block">
                      {ev.account_id}
                    </span>
                  )}
                  <DeliveryBadge mode={ev.delivery_mode} />
                  <div className="min-w-0 flex-1">
                    <div className="truncate text-xs font-medium text-[var(--text-primary)]">
                      {summary.title}
                    </div>
                    <div className="truncate text-[11.5px] text-[var(--text-secondary)]">
                      {summary.subtitle}
                    </div>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </section>

      {/* 移除账号二次确认弹窗 */}
      {deleteTarget && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="确认移除账号"
          className="animate-fade-in fixed inset-0 z-50 isolate flex items-center justify-center bg-black/65 p-4 backdrop-blur-xs"
          onMouseDown={(e) => {
            if (e.target === e.currentTarget) setDeleteTarget(null);
          }}
        >
          <div
            className="animate-modal-in w-full max-w-[420px] rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-surface)] p-6"
            style={{ boxShadow: "var(--shadow-modal)" }}
          >
            <h3 className="text-base font-semibold text-[var(--text-primary)]">
              移除账号「{deleteTarget.account_id}」？
            </h3>
            <p className="mt-2 text-xs leading-relaxed text-[var(--text-secondary)]">
              服务端将立即断开该账号的长连接并销毁本地加密凭证文件。后续可随时重新扫码接入。
            </p>

            <label className="mt-4 flex cursor-pointer items-start gap-2.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3 text-xs">
              <input
                type="checkbox"
                checked={purgeData}
                onChange={(e) => setPurgeData(e.target.checked)}
                className="mt-0.5 rounded accent-[var(--status-danger)]"
              />
              <div>
                <div className="font-medium text-[var(--text-primary)]">
                  同步清除本地 SQLite 历史消息与事件归档
                </div>
                <div className="mt-0.5 text-[11px] text-[var(--text-muted)]">
                  勾选后不可恢复，不勾选则保留历史归档供回放查询
                </div>
              </div>
            </label>

            <div className="mt-5 flex justify-end gap-2">
              <button
                type="button"
                onClick={() => setDeleteTarget(null)}
                className="h-9 rounded-lg border border-[var(--border-hairline)] px-3.5 text-xs font-medium text-[var(--text-secondary)] transition hover:bg-[var(--bg-hover)]"
              >
                取消
              </button>
              <button
                type="button"
                disabled={deleteMutation.isPending}
                onClick={() =>
                  deleteMutation.mutate({
                    accountId: deleteTarget.account_id,
                    purge: purgeData,
                  })
                }
                className="h-9 rounded-lg bg-[var(--status-danger)] px-4 text-xs font-medium text-white transition hover:opacity-90 disabled:opacity-60"
              >
                {deleteMutation.isPending ? "正在移除..." : "确认移除"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
