import { useMutation } from "@tanstack/react-query";
import { Braces, Loader2, Play, TerminalSquare } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { JsonViewer } from "@/components/JsonViewer";
import { NoAccountState } from "@/components/NoAccountState";
import { ApiClientError, api } from "@/lib/api";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary, RawRpcResponse } from "@/types/api";

const RPC_PRESETS = [
  {
    label: "拉取收件箱卡片",
    command: "feed.PullFeedCardsRequest",
    payload: { count: 20, filterType: 1 },
  },
  {
    label: "查询会话群成员",
    command: "chats.PullChatChattersRequest",
    payload: { chatId: "", needChatters: true, limit: 20 },
  },
  {
    label: "查询会话详情",
    command: "chats.PullChatsByIdsRequest",
    payload: { chatIds: [] },
  },
  {
    label: "查询用户基础信息",
    command: "chatters.PullChattersByIdsRequest",
    payload: { chatterIds: [] },
  },
];

export function RpcView({ accounts }: { accounts: AccountSummary[] }) {
  const selectedGlobalAccount = useAppStore((s) => s.selectedAccount);
  const defaultAccountId = useMemo(() => {
    if (selectedGlobalAccount !== "all") return selectedGlobalAccount;
    return (
      accounts.find((a) => a.status === "running")?.account_id ??
      accounts[0]?.account_id ??
      ""
    );
  }, [accounts, selectedGlobalAccount]);

  const [accountId, setAccountId] = useState(defaultAccountId);
  const [command, setCommand] = useState(RPC_PRESETS[0].command);
  const [payloadText, setPayloadText] = useState(
    JSON.stringify(RPC_PRESETS[0].payload, null, 2),
  );
  const [jsonError, setJsonError] = useState<string | null>(null);
  const [result, setResult] = useState<{
    durationMs: number;
    data?: RawRpcResponse;
    error?: string;
  } | null>(null);

  useEffect(() => {
    if (!accountId && defaultAccountId) setAccountId(defaultAccountId);
  }, [accountId, defaultAccountId]);

  const rpcMutation = useMutation({
    mutationFn: async () => {
      let parsed: unknown;
      try {
        parsed = payloadText.trim() ? JSON.parse(payloadText) : {};
        setJsonError(null);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "JSON 语法错误";
        setJsonError(`JSON 解析失败：${msg}`);
        throw new Error(msg);
      }
      const start = performance.now();
      const data = await api.rawRpc(accountId, command.trim(), parsed);
      return {
        durationMs: Math.round(performance.now() - start),
        data,
      };
    },
    onSuccess: (res) => {
      setResult(res);
    },
    onError: (err) => {
      if (err instanceof ApiClientError) {
        setResult({ durationMs: 0, error: `[${err.code}] ${err.message}` });
      }
    },
  });

  const handleFormatJson = () => {
    try {
      const parsed = JSON.parse(payloadText);
      setPayloadText(JSON.stringify(parsed, null, 2));
      setJsonError(null);
    } catch (err) {
      setJsonError(err instanceof Error ? err.message : "无法格式化无效 JSON");
    }
  };

  if (accounts.length === 0) {
    return (
      <NoAccountState
        icon={TerminalSquare}
        title="尚未接入任何飞书 / Lark 账号"
        description="扫码接入账号后即可通过 prost-reflect 动态反射逃生舱直接调试任意飞书网关 RPC 命令。"
      />
    );
  }

  return (
    <div className="mx-auto flex h-full max-w-[1320px] flex-col gap-5 p-5 lg:p-7">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-[var(--text-primary)]">
            原始网关 RPC 调试台
          </h1>
          <p className="mt-1 text-xs text-[var(--text-secondary)]">
            通过服务端 prost-reflect 动态描述符直调飞书 `/im/gateway/` 任意命令
          </p>
        </div>

        <div className="flex flex-wrap gap-1.5">
          {RPC_PRESETS.map((preset) => (
            <button
              key={preset.command}
              type="button"
              onClick={() => {
                setCommand(preset.command);
                setPayloadText(JSON.stringify(preset.payload, null, 2));
                setJsonError(null);
              }}
              className="rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-xs text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
            >
              {preset.label}
            </button>
          ))}
        </div>
      </div>

      <div className="grid min-h-0 flex-1 gap-5 lg:grid-cols-2">
        {/* 左侧请求面板 */}
        <div className="surface-card flex flex-col rounded-2xl p-5">
          <div className="grid gap-3 sm:grid-cols-3">
            <div>
              <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                执行账号
              </label>
              <select
                value={accountId}
                onChange={(e) => setAccountId(e.target.value)}
                className="h-9 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-2.5 text-xs text-[var(--text-primary)] outline-none"
              >
                {accounts.map((acc) => (
                  <option key={acc.account_id} value={acc.account_id}>
                    {acc.account_id}
                  </option>
                ))}
              </select>
            </div>

            <div className="sm:col-span-2">
              <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                网关命令名（Command）
              </label>
              <input
                value={command}
                onChange={(e) => setCommand(e.target.value)}
                placeholder="例如 chats.PullChatChattersRequest"
                className="font-mono-num h-9 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
              />
            </div>
          </div>

          <div className="mt-4 flex items-center justify-between">
            <label className="text-xs font-medium text-[var(--text-secondary)]">
              JSON 请求载荷（Payload）
            </label>
            <button
              type="button"
              onClick={handleFormatJson}
              className="inline-flex items-center gap-1 text-[11px] text-[var(--text-muted)] transition hover:text-[var(--text-primary)]"
            >
              <Braces className="h-3.5 w-3.5" />
              格式化 JSON
            </button>
          </div>

          <textarea
            value={payloadText}
            onChange={(e) => {
              setPayloadText(e.target.value);
              if (jsonError) setJsonError(null);
            }}
            spellCheck={false}
            className="font-mono-num mt-2 min-h-[260px] flex-1 resize-none rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3.5 text-xs leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
          />

          {jsonError && (
            <div className="mt-2 rounded-lg border border-[var(--status-danger)]/25 bg-[var(--status-danger-soft)] px-3 py-2 text-xs text-[var(--status-danger)]">
              {jsonError}
            </div>
          )}

          <div className="mt-4 flex justify-end">
            <button
              type="button"
              disabled={!command.trim() || rpcMutation.isPending}
              onClick={() => rpcMutation.mutate()}
              className="inline-flex h-9 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-4 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)] disabled:opacity-50"
            >
              {rpcMutation.isPending ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Play className="h-3.5 w-3.5" />
              )}
              发送 RPC 请求
            </button>
          </div>
        </div>

        {/* 右侧响应面板 */}
        <div className="surface-card flex flex-col rounded-2xl p-5">
          <div className="mb-3 flex items-center justify-between">
            <div className="flex items-center gap-2 text-xs font-semibold text-[var(--text-primary)]">
              <TerminalSquare className="h-4 w-4 text-[var(--accent)]" />
              响应输出
            </div>
            {result?.data && (
              <div className="font-mono-num flex items-center gap-2 text-[11px]">
                <span className="rounded bg-[var(--status-ok-soft)] px-2 py-0.5 text-[var(--status-ok)]">
                  STATUS {result.data.status}
                </span>
                <span className="text-[var(--text-muted)]">{result.durationMs} ms</span>
              </div>
            )}
          </div>

          {!result ? (
            <div className="flex flex-1 items-center justify-center rounded-xl border border-dashed border-[var(--border-hairline)] text-xs text-[var(--text-muted)]">
              发送请求后，动态反射解码的完整响应将展示于此
            </div>
          ) : result.error ? (
            <div className="rounded-xl border border-[var(--status-danger)]/25 bg-[var(--status-danger-soft)] p-4 text-xs text-[var(--status-danger)]">
              {result.error}
            </div>
          ) : (
            <JsonViewer data={result.data} className="flex-1" maxHeight="max-h-[520px]" />
          )}
        </div>
      </div>
    </div>
  );
}
