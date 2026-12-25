import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Building2,
  Check,
  Loader2,
  Mail,
  MapPin,
  MessageSquarePlus,
  Search,
  Tag,
  User,
  Users,
} from "lucide-react";
import { type FormEvent, useEffect, useMemo, useState } from "react";
import { NoAccountState } from "@/components/NoAccountState";
import { ApiClientError, api } from "@/lib/api";
import { cn } from "@/lib/cn";
import { chatterTypeLabel, chatTypeLabel } from "@/lib/format";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary, SearchScope } from "@/types/api";

export function ContactsView({ accounts }: { accounts: AccountSummary[] }) {
  const queryClient = useQueryClient();
  const selectedGlobalAccount = useAppStore((s) => s.selectedAccount);
  const openChatTarget = useAppStore((s) => s.openChatTarget);
  const pushToast = useAppStore((s) => s.pushToast);

  const defaultAccountId = useMemo(() => {
    if (selectedGlobalAccount !== "all") return selectedGlobalAccount;
    return (
      accounts.find((a) => a.status === "running")?.account_id ??
      accounts[0]?.account_id ??
      ""
    );
  }, [accounts, selectedGlobalAccount]);

  const [accountId, setAccountId] = useState(defaultAccountId);
  const [mode, setMode] = useState<"contacts" | "search">("contacts");
  const [filterText, setFilterText] = useState("");
  const [searchInput, setSearchInput] = useState("");
  const [submittedSearch, setSubmittedSearch] = useState("");
  const [searchScope, setSearchScope] = useState<SearchScope>("all");
  const [selectedUserId, setSelectedUserId] = useState<string | null>(null);
  const [aliasDraft, setAliasDraft] = useState("");

  useEffect(() => {
    if (!accountId && defaultAccountId) {
      setAccountId(defaultAccountId);
    } else if (selectedGlobalAccount !== "all" && selectedGlobalAccount !== accountId) {
      setAccountId(selectedGlobalAccount);
      setSelectedUserId(null);
    }
  }, [accountId, defaultAccountId, selectedGlobalAccount]);

  const contactsQuery = useQuery({
    queryKey: ["contacts", accountId],
    enabled: Boolean(accountId && mode === "contacts"),
    queryFn: () => api.listContacts({ account: accountId, limit: 300 }),
  });

  const searchQuery = useQuery({
    queryKey: ["global-search", accountId, submittedSearch, searchScope],
    enabled: Boolean(accountId && mode === "search" && submittedSearch),
    queryFn: () =>
      api.search({
        account: accountId,
        q: submittedSearch,
        scope: searchScope,
        limit: 40,
      }),
  });

  const profileQuery = useQuery({
    queryKey: ["user-profile", accountId, selectedUserId],
    enabled: Boolean(accountId && selectedUserId),
    queryFn: () => api.getUserProfile(selectedUserId!, accountId),
  });

  useEffect(() => {
    setAliasDraft(profileQuery.data?.profile.alias ?? "");
  }, [profileQuery.data?.profile.alias, selectedUserId]);

  const aliasMutation = useMutation({
    mutationFn: () =>
      api.setUserAlias(selectedUserId!, {
        account_id: accountId,
        alias: aliasDraft.trim(),
        contact_token: profileQuery.data?.profile.contact_token ?? undefined,
      }),
    onSuccess: (res) => {
      pushToast({
        tone: "success",
        title: "联系人备注已更新",
        description: res.alias ? `新备注：${res.alias}` : "已清空备注名",
      });
      void queryClient.invalidateQueries({ queryKey: ["user-profile", accountId, selectedUserId] });
      void queryClient.invalidateQueries({ queryKey: ["contacts", accountId] });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "更新备注失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const openP2pMutation = useMutation({
    mutationFn: (userId: string) => api.createP2p(accountId, userId),
    onSuccess: (res) => {
      openChatTarget({ accountId, chatId: res.chat_id });
    },
    onError: (err) => {
      pushToast({
        tone: "error",
        title: "打开单聊会话失败",
        description: err instanceof ApiClientError ? err.message : "请稍后重试",
      });
    },
  });

  const filteredContacts = useMemo(() => {
    const list = contactsQuery.data?.contacts ?? [];
    const q = filterText.trim().toLowerCase();
    if (!q) return list;
    return list.filter(
      (c) =>
        (c.name?.toLowerCase().includes(q) ?? false) ||
        (c.alias?.toLowerCase().includes(q) ?? false) ||
        (c.en_name?.toLowerCase().includes(q) ?? false) ||
        (c.email?.toLowerCase().includes(q) ?? false) ||
        c.user_id.toLowerCase().includes(q),
    );
  }, [contactsQuery.data?.contacts, filterText]);

  const handleSearchSubmit = (e: FormEvent) => {
    e.preventDefault();
    if (!searchInput.trim()) return;
    setSubmittedSearch(searchInput.trim());
  };

  if (accounts.length === 0) {
    return (
      <NoAccountState
        icon={Users}
        title="尚未接入任何飞书 / Lark 账号"
        description="扫码接入账号后即可浏览通讯录联系人、修改备注名、调用飞书全局检索并一键发起单聊。"
      />
    );
  }

  const profile = profileQuery.data?.profile;

  return (
    <div className="flex h-full min-h-0 flex-col">
      {/* 顶栏 */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[var(--border-hairline)] bg-[var(--bg-surface)] px-5 py-3.5 lg:px-7">
        <div className="flex flex-wrap items-center gap-3">
          <h1 className="text-base font-semibold text-[var(--text-primary)]">联系人与全局搜索</h1>
          <div className="inline-flex rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] p-0.5 text-xs">
            <button
              type="button"
              onClick={() => setMode("contacts")}
              className={cn(
                "rounded-md px-2.5 py-1 font-medium transition",
                mode === "contacts"
                  ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                  : "text-[var(--text-muted)] hover:text-[var(--text-primary)]",
              )}
            >
              通讯录好友
            </button>
            <button
              type="button"
              onClick={() => setMode("search")}
              className={cn(
                "rounded-md px-2.5 py-1 font-medium transition",
                mode === "search"
                  ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                  : "text-[var(--text-muted)] hover:text-[var(--text-primary)]",
              )}
            >
              飞书全局搜索
            </button>
          </div>
        </div>

        <select
          value={accountId}
          onChange={(e) => {
            setAccountId(e.target.value);
            setSelectedUserId(null);
          }}
          className="h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-2.5 text-xs font-medium text-[var(--text-primary)] outline-none"
        >
          {accounts.map((acc) => (
            <option key={acc.account_id} value={acc.account_id}>
              {acc.account_id} · {acc.user_name || acc.region}
            </option>
          ))}
        </select>
      </div>

      {/* 主区域 */}
      <div className="flex min-h-0 flex-1 overflow-hidden">
        {/* 左侧列表/搜索结果 */}
        <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
          {mode === "contacts" ? (
            <>
              <div className="border-b border-[var(--border-hairline)] px-5 py-3 lg:px-7">
                <div className="relative max-w-md">
                  <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-muted)]" />
                  <input
                    value={filterText}
                    onChange={(e) => setFilterText(e.target.value)}
                    placeholder="筛选姓名、备注、邮箱或 user_id..."
                    className="h-8 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] pr-3 pl-8 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
                  />
                </div>
              </div>

              <div className="flex-1 overflow-y-auto divide-y divide-[var(--border-hairline)]">
                {contactsQuery.isLoading ? (
                  <div className="flex h-48 items-center justify-center text-xs text-[var(--text-muted)]">
                    <Loader2 className="mr-2 h-4 w-4 animate-spin" />
                    拉取通讯录中...
                  </div>
                ) : filteredContacts.length === 0 ? (
                  <div className="py-12 text-center text-xs text-[var(--text-muted)]">
                    没有找到匹配的联系人
                  </div>
                ) : (
                  filteredContacts.map((c) => {
                    const displayName = c.alias || c.name || c.en_name || c.user_id;
                    const active = selectedUserId === c.user_id;
                    return (
                      <button
                        key={c.user_id}
                        type="button"
                        onClick={() => setSelectedUserId(c.user_id)}
                        className={cn(
                          "flex w-full items-center justify-between gap-3 px-5 py-3 text-left transition lg:px-7",
                          active ? "bg-[var(--bg-active)]" : "hover:bg-[var(--bg-hover)]",
                        )}
                      >
                        <div className="flex min-w-0 items-center gap-3">
                          <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-[var(--bg-elevated)] text-xs font-semibold text-[var(--text-secondary)]">
                            {displayName.slice(0, 1).toUpperCase()}
                          </div>
                          <div className="min-w-0">
                            <div className="flex items-center gap-1.5">
                              <span className="truncate text-[13px] font-medium text-[var(--text-primary)]">
                                {displayName}
                              </span>
                              {c.alias && c.name && c.alias !== c.name && (
                                <span className="truncate text-[11px] text-[var(--text-muted)]">
                                  ({c.name})
                                </span>
                              )}
                            </div>
                            <div className="font-mono-num truncate text-[11px] text-[var(--text-muted)]">
                              {c.email || c.user_id}
                            </div>
                          </div>
                        </div>
                        <span className="rounded bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-muted)]">
                          {chatterTypeLabel(c.chatter_type)}
                        </span>
                      </button>
                    );
                  })
                )}
              </div>
            </>
          ) : (
            <>
              <form
                onSubmit={handleSearchSubmit}
                className="flex flex-wrap items-center gap-2 border-b border-[var(--border-hairline)] px-5 py-3 lg:px-7"
              >
                <div className="relative min-w-[220px] flex-1">
                  <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-muted)]" />
                  <input
                    value={searchInput}
                    onChange={(e) => setSearchInput(e.target.value)}
                    placeholder="调用飞书原生搜索人、群聊或历史消息..."
                    className="h-8 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] pr-3 pl-8 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
                  />
                </div>
                <select
                  value={searchScope}
                  onChange={(e) => setSearchScope(e.target.value as SearchScope)}
                  className="h-8 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-2.5 text-xs text-[var(--text-secondary)] outline-none"
                >
                  <option value="all">全部范围</option>
                  <option value="users">仅联系人</option>
                  <option value="chats">仅群组</option>
                  <option value="messages">仅消息</option>
                </select>
                <button
                  type="submit"
                  className="h-8 rounded-lg bg-[var(--accent)] px-3.5 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
                >
                  检索
                </button>
              </form>

              <div className="flex-1 space-y-5 overflow-y-auto p-5 lg:p-7">
                {!submittedSearch ? (
                  <div className="py-12 text-center text-xs text-[var(--text-muted)]">
                    输入关键词回车调用飞书内部检索接口
                  </div>
                ) : searchQuery.isFetching ? (
                  <div className="flex h-40 items-center justify-center text-xs text-[var(--text-muted)]">
                    <Loader2 className="mr-2 h-4 w-4 animate-spin" />
                    搜索中...
                  </div>
                ) : (
                  <>
                    {(searchQuery.data?.users.length ?? 0) > 0 && (
                      <div>
                        <div className="mb-2 flex items-center gap-1.5 text-xs font-semibold text-[var(--text-secondary)]">
                          <User className="h-3.5 w-3.5" />
                          命中用户（{searchQuery.data!.users.length}）
                        </div>
                        <div className="surface-card divide-y divide-[var(--border-hairline)] overflow-hidden rounded-xl">
                          {searchQuery.data!.users.map((u) => (
                            <button
                              key={u.user_id}
                              type="button"
                              onClick={() => setSelectedUserId(u.user_id)}
                              className="flex w-full items-center justify-between px-4 py-2.5 text-left transition hover:bg-[var(--bg-hover)]"
                            >
                              <div>
                                <div className="text-xs font-medium text-[var(--text-primary)]">
                                  {u.name}
                                </div>
                                <div className="font-mono-num text-[11px] text-[var(--text-muted)]">
                                  {u.user_id}
                                </div>
                              </div>
                              <span className="rounded bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10.5px] text-[var(--text-muted)]">
                                {chatterTypeLabel(u.chatter_type)}
                              </span>
                            </button>
                          ))}
                        </div>
                      </div>
                    )}

                    {(searchQuery.data?.chats.length ?? 0) > 0 && (
                      <div>
                        <div className="mb-2 flex items-center gap-1.5 text-xs font-semibold text-[var(--text-secondary)]">
                          <Users className="h-3.5 w-3.5" />
                          命中群聊（{searchQuery.data!.chats.length}）
                        </div>
                        <div className="surface-card divide-y divide-[var(--border-hairline)] overflow-hidden rounded-xl">
                          {searchQuery.data!.chats.map((c) => (
                            <button
                              key={c.chat_id}
                              type="button"
                              onClick={() => openChatTarget({ accountId, chatId: c.chat_id })}
                              className="flex w-full items-center justify-between px-4 py-2.5 text-left transition hover:bg-[var(--bg-hover)]"
                            >
                              <div>
                                <div className="text-xs font-medium text-[var(--text-primary)]">
                                  {c.name || c.chat_id}
                                </div>
                                <div className="font-mono-num text-[11px] text-[var(--text-muted)]">
                                  {c.chat_id}
                                </div>
                              </div>
                              <span className="text-[11px] text-[var(--accent)]">
                                {chatTypeLabel(c.chat_type)} · 打开 →
                              </span>
                            </button>
                          ))}
                        </div>
                      </div>
                    )}

                    {(searchQuery.data?.messages.length ?? 0) > 0 && (
                      <div>
                        <div className="mb-2 text-xs font-semibold text-[var(--text-secondary)]">
                          命中消息（{searchQuery.data!.messages.length}）
                        </div>
                        <div className="surface-card divide-y divide-[var(--border-hairline)] overflow-hidden rounded-xl">
                          {searchQuery.data!.messages.map((m) => (
                            <button
                              key={m.msg_id}
                              type="button"
                              onClick={() =>
                                openChatTarget({ accountId, chatId: m.chat.chat_id })
                              }
                              className="block w-full px-4 py-2.5 text-left transition hover:bg-[var(--bg-hover)]"
                            >
                              <div className="text-xs font-medium text-[var(--text-primary)]">
                                {m.chat.name || m.chat.chat_id} ·{" "}
                                {m.sender.name || m.sender.user_id}
                              </div>
                              <div className="mt-0.5 truncate text-xs text-[var(--text-secondary)]">
                                {m.content.text}
                              </div>
                            </button>
                          ))}
                        </div>
                      </div>
                    )}

                    {searchQuery.data &&
                      searchQuery.data.users.length === 0 &&
                      searchQuery.data.chats.length === 0 &&
                      searchQuery.data.messages.length === 0 && (
                        <div className="py-12 text-center text-xs text-[var(--text-muted)]">
                          未搜索到与「{submittedSearch}」相关的结果
                        </div>
                      )}
                  </>
                )}
              </div>
            </>
          )}
        </div>

        {/* 右侧用户资料与备注详情 */}
        <aside className="hidden w-[360px] shrink-0 flex-col border-l border-[var(--border-hairline)] bg-[var(--bg-surface)] md:flex">
          {!selectedUserId ? (
            <div className="flex flex-1 items-center justify-center p-6 text-center text-xs text-[var(--text-muted)]">
              点选左侧联系人查看飞书完整资料、修改备注名或发起单聊
            </div>
          ) : profileQuery.isLoading ? (
            <div className="flex flex-1 items-center justify-center text-xs text-[var(--text-muted)]">
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              拉取用户资料中...
            </div>
          ) : profile ? (
            <div className="flex-1 space-y-5 overflow-y-auto p-5">
              <div className="flex items-center gap-3.5">
                <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-[var(--accent-soft)] text-base font-semibold text-[var(--accent)]">
                  {(profile.alias || profile.name || profile.user_id).slice(0, 1).toUpperCase()}
                </div>
                <div className="min-w-0">
                  <div className="truncate text-[15px] font-semibold text-[var(--text-primary)]">
                    {profile.alias || profile.name || profile.user_id}
                  </div>
                  {profile.name && profile.alias && profile.alias !== profile.name && (
                    <div className="text-xs text-[var(--text-secondary)]">
                      原名：{profile.name}
                    </div>
                  )}
                  <div className="font-mono-num mt-0.5 text-[11px] text-[var(--text-muted)]">
                    {profile.user_id}
                  </div>
                </div>
              </div>

              <button
                type="button"
                disabled={openP2pMutation.isPending}
                onClick={() => openP2pMutation.mutate(profile.user_id)}
                className="inline-flex h-9 w-full items-center justify-center gap-1.5 rounded-xl bg-[var(--accent)] text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)] disabled:opacity-60"
              >
                <MessageSquarePlus className="h-4 w-4" />
                {openP2pMutation.isPending ? "正在打开单聊..." : "发起 / 打开单聊"}
              </button>

              <div className="space-y-2.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3.5 text-xs">
                {profile.tenant_name && (
                  <div className="flex items-center gap-2 text-[var(--text-secondary)]">
                    <Building2 className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    <span>
                      {profile.tenant_name}
                      {profile.department_name ? ` · ${profile.department_name}` : ""}
                    </span>
                  </div>
                )}
                {profile.email && (
                  <div className="flex items-center gap-2 text-[var(--text-secondary)]">
                    <Mail className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    <span className="font-mono-num break-all">{profile.email}</span>
                  </div>
                )}
                {profile.city && (
                  <div className="flex items-center gap-2 text-[var(--text-secondary)]">
                    <MapPin className="h-3.5 w-3.5 text-[var(--text-muted)]" />
                    <span>{profile.city}</span>
                  </div>
                )}
                {profile.description && (
                  <p className="border-t border-[var(--border-hairline)] pt-2 text-[11.5px] leading-relaxed text-[var(--text-muted)]">
                    {profile.description}
                  </p>
                )}
              </div>

              {/* 备注名在线修改 */}
              <div className="space-y-2 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3.5">
                <label className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                  <Tag className="h-3.5 w-3.5" />
                  联系人备注名
                </label>
                <div className="flex gap-2">
                  <input
                    value={aliasDraft}
                    onChange={(e) => setAliasDraft(e.target.value)}
                    placeholder="输入自定义备注名"
                    className="h-8 flex-1 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-2.5 text-xs text-[var(--text-primary)] outline-none focus:border-[var(--border-focus)]"
                  />
                  <button
                    type="button"
                    disabled={aliasMutation.isPending}
                    onClick={() => aliasMutation.mutate()}
                    className="inline-flex h-8 items-center gap-1 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-3 text-xs font-medium text-[var(--text-primary)] transition hover:border-[var(--border-strong)] disabled:opacity-50"
                  >
                    {aliasMutation.isPending ? (
                      <Loader2 className="h-3 w-3 animate-spin" />
                    ) : (
                      <Check className="h-3.5 w-3.5 text-[var(--status-ok)]" />
                    )}
                    保存
                  </button>
                </div>
              </div>
            </div>
          ) : (
            <div className="flex flex-1 items-center justify-center p-6 text-center text-xs text-[var(--status-danger)]">
              加载用户资料失败
            </div>
          )}
        </aside>
      </div>
    </div>
  );
}
