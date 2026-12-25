import { useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  LayoutGrid,
  MessageSquareText,
  Moon,
  QrCode,
  RefreshCw,
  Search,
  Sun,
  TerminalSquare,
  UserCheck,
  Users,
} from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { cn } from "@/lib/cn";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary } from "@/types/api";

interface PaletteAction {
  id: string;
  group: string;
  label: string;
  hint?: string;
  icon: typeof LayoutGrid;
  run: () => void;
}

export function CommandPalette({ accounts }: { accounts: AccountSummary[] }) {
  const queryClient = useQueryClient();
  const open = useAppStore((s) => s.commandOpen);
  const setOpen = useAppStore((s) => s.setCommandOpen);
  const navigate = useAppStore((s) => s.navigate);
  const openQrModal = useAppStore((s) => s.openQrModal);
  const setSelectedAccount = useAppStore((s) => s.setSelectedAccount);
  const theme = useAppStore((s) => s.theme);
  const toggleTheme = useAppStore((s) => s.toggleTheme);

  const [query, setQuery] = useState("");
  const [activeIdx, setActiveIdx] = useState(0);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setOpen(!open);
      } else if (open && e.key === "Escape") {
        setOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, setOpen]);

  useEffect(() => {
    if (open) {
      setQuery("");
      setActiveIdx(0);
    }
  }, [open]);

  const actions = useMemo<PaletteAction[]>(() => {
    const base: PaletteAction[] = [
      {
        id: "qr-new",
        group: "高频操作",
        label: "扫码接入新飞书 / Lark 账号",
        hint: "QR Login",
        icon: QrCode,
        run: () => openQrModal(),
      },
      {
        id: "refresh-all",
        group: "高频操作",
        label: "刷新服务端状态与账号列表",
        hint: "Sync",
        icon: RefreshCw,
        run: () => {
          void queryClient.invalidateQueries({ queryKey: ["status"] });
          void queryClient.invalidateQueries({ queryKey: ["accounts"] });
        },
      },
      {
        id: "toggle-theme",
        group: "高频操作",
        label: theme === "dark" ? "切换至极简浅色主题" : "切换至精密暗色主题",
        hint: "Theme",
        icon: theme === "dark" ? Sun : Moon,
        run: toggleTheme,
      },
      {
        id: "nav-overview",
        group: "视图跳转",
        label: "总览与多账号管理",
        hint: "/",
        icon: LayoutGrid,
        run: () => navigate("overview"),
      },
      {
        id: "nav-events",
        group: "视图跳转",
        label: "实时事件流与历史回放",
        hint: "/events",
        icon: Activity,
        run: () => navigate("events"),
      },
      {
        id: "nav-chats",
        group: "视图跳转",
        label: "会话与消息收发工作台",
        hint: "/chats",
        icon: MessageSquareText,
        run: () => navigate("chats"),
      },
      {
        id: "nav-contacts",
        group: "视图跳转",
        label: "联系人目录与全局检索",
        hint: "/contacts",
        icon: Users,
        run: () => navigate("contacts"),
      },
      {
        id: "nav-rpc",
        group: "视图跳转",
        label: "原始网关 RPC 调试台",
        hint: "/rpc",
        icon: TerminalSquare,
        run: () => navigate("rpc"),
      },
      {
        id: "scope-all",
        group: "切换账号作用域",
        label: "查看全部账号聚合视图",
        hint: "all",
        icon: UserCheck,
        run: () => setSelectedAccount("all"),
      },
    ];

    for (const acc of accounts) {
      base.push({
        id: `scope-${acc.account_id}`,
        group: "切换账号作用域",
        label: `切换到账号 ${acc.account_id}${acc.user_name ? ` (${acc.user_name})` : ""}`,
        hint: acc.region,
        icon: UserCheck,
        run: () => setSelectedAccount(acc.account_id),
      });
    }
    return base;
  }, [accounts, navigate, openQrModal, queryClient, setSelectedAccount, theme, toggleTheme]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return actions;
    return actions.filter(
      (item) =>
        item.label.toLowerCase().includes(q) ||
        item.group.toLowerCase().includes(q) ||
        (item.hint?.toLowerCase().includes(q) ?? false),
    );
  }, [actions, query]);

  useEffect(() => {
    setActiveIdx(0);
  }, [query]);

  if (!open) return null;

  const runSelected = (idx: number) => {
    const target = filtered[idx];
    if (!target) return;
    setOpen(false);
    target.run();
  };

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label="快捷命令面板"
      className="animate-fade-in fixed inset-0 z-50 isolate flex items-start justify-center bg-black/60 px-4 pt-[12vh] backdrop-blur-sm"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) setOpen(false);
      }}
    >
      <div
        className="animate-modal-in relative w-full max-w-[540px] overflow-hidden rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-surface)]"
        style={{ boxShadow: "var(--shadow-modal)" }}
      >
        <div className="flex items-center gap-2.5 border-b border-[var(--border-hairline)] px-4 py-3">
          <Search className="h-4 w-4 text-[var(--text-muted)]" />
          <input
            autoFocus
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "ArrowDown") {
                e.preventDefault();
                setActiveIdx((i) => Math.min(filtered.length - 1, i + 1));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setActiveIdx((i) => Math.max(0, i - 1));
              } else if (e.key === "Enter") {
                e.preventDefault();
                runSelected(activeIdx);
              }
            }}
            placeholder="输入命令、页面名或账号别名..."
            className="flex-1 bg-transparent text-sm text-[var(--text-primary)] outline-none placeholder:text-[var(--text-faint)]"
          />
          <kbd className="font-mono-num rounded border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[10px] text-[var(--text-muted)]">
            ESC
          </kbd>
        </div>

        <div className="max-h-[460px] overflow-y-auto p-2">
          {filtered.length === 0 ? (
            <div className="py-10 text-center text-xs text-[var(--text-muted)]">
              没有匹配的命令
            </div>
          ) : (
            filtered.map((item, idx) => {
              const Icon = item.icon;
              const isSelected = idx === activeIdx;
              const showGroup = idx === 0 || filtered[idx - 1].group !== item.group;
              return (
                <div key={item.id}>
                  {showGroup && (
                    <div className="px-2.5 pt-2 pb-1 text-[10.5px] font-medium tracking-wider text-[var(--text-muted)] uppercase">
                      {item.group}
                    </div>
                  )}
                  <button
                    type="button"
                    onMouseEnter={() => setActiveIdx(idx)}
                    onClick={() => runSelected(idx)}
                    className={cn(
                      "flex w-full items-center justify-between rounded-lg px-2.5 py-2 text-left text-[13px] transition",
                      isSelected
                        ? "bg-[var(--bg-active)] text-[var(--accent)]"
                        : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]",
                    )}
                  >
                    <span className="flex items-center gap-2.5">
                      <Icon className="h-4 w-4 shrink-0" />
                      <span>{item.label}</span>
                    </span>
                    {item.hint && (
                      <span className="font-mono-num text-[11px] text-[var(--text-muted)]">
                        {item.hint}
                      </span>
                    )}
                  </button>
                </div>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
}
