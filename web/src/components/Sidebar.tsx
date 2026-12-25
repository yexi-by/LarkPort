import {
  Activity,
  ChevronDown,
  Command,
  LayoutGrid,
  LogOut,
  MessageSquareText,
  Moon,
  Plus,
  Sun,
  TerminalSquare,
  Users,
  X,
} from "lucide-react";
import { BrandMark } from "@/components/Logo";
import { SseStatusDot } from "@/components/StatusBadge";
import { cn } from "@/lib/cn";
import { regionLabel } from "@/lib/format";
import { type NavRoute, useAppStore } from "@/store/useAppStore";
import type { AccountSummary } from "@/types/api";

interface NavItem {
  id: NavRoute;
  label: string;
  icon: typeof LayoutGrid;
  badge?: string;
}

export function Sidebar({
  version,
  accounts,
  onLogout,
}: {
  version: string;
  accounts: AccountSummary[];
  onLogout: () => void;
}) {
  const route = useAppStore((s) => s.route);
  const navigate = useAppStore((s) => s.navigate);
  const selectedAccount = useAppStore((s) => s.selectedAccount);
  const setSelectedAccount = useAppStore((s) => s.setSelectedAccount);
  const openQrModal = useAppStore((s) => s.openQrModal);
  const setCommandOpen = useAppStore((s) => s.setCommandOpen);
  const theme = useAppStore((s) => s.theme);
  const toggleTheme = useAppStore((s) => s.toggleTheme);
  const sseState = useAppStore((s) => s.sseState);
  const ssePaused = useAppStore((s) => s.ssePaused);
  const liveEventCount = useAppStore((s) => s.liveEvents.length);
  const mobileNavOpen = useAppStore((s) => s.mobileNavOpen);
  const setMobileNavOpen = useAppStore((s) => s.setMobileNavOpen);

  const onlineCount = accounts.filter((a) => a.status === "running").length;
  const authNeededCount = accounts.filter((a) => a.status === "auth_required").length;

  const navItems: NavItem[] = [
    {
      id: "overview",
      label: "总览与账号",
      icon: LayoutGrid,
      badge: authNeededCount > 0 ? `${authNeededCount} 需重扫` : `${onlineCount}/${accounts.length}`,
    },
    {
      id: "events",
      label: "实时事件流",
      icon: Activity,
      badge: liveEventCount > 0 ? String(liveEventCount) : undefined,
    },
    {
      id: "chats",
      label: "会话工作台",
      icon: MessageSquareText,
    },
    {
      id: "contacts",
      label: "联系人与搜索",
      icon: Users,
    },
    {
      id: "rpc",
      label: "原始 RPC 调试",
      icon: TerminalSquare,
    },
  ];

  const content = (
    <aside className="flex h-full w-[244px] flex-col border-r border-[var(--border-hairline)] bg-[var(--bg-surface)]">
      {/* 品牌栏 */}
      <div className="flex h-14 items-center justify-between border-b border-[var(--border-hairline)] px-4">
        <button
          type="button"
          onClick={() => navigate("overview")}
          className="flex items-center gap-2.5 text-left"
        >
          <BrandMark size={28} />
          <div className="leading-tight">
            <div className="flex items-center gap-1.5">
              <span className="text-[14px] font-semibold tracking-tight text-[var(--text-primary)]">
                LarkPort
              </span>
              <span className="font-mono-num rounded bg-[var(--bg-elevated)] px-1 py-0.2 text-[10px] text-[var(--text-muted)]">
                v{version}
              </span>
            </div>
            <div className="text-[10.5px] text-[var(--text-muted)]">双向通信控制面</div>
          </div>
        </button>

        <button
          type="button"
          onClick={() => setMobileNavOpen(false)}
          className="rounded-lg p-1 text-[var(--text-muted)] hover:bg-[var(--bg-hover)] lg:hidden"
          aria-label="收起导航"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      {/* 全局多账号上下文切换 */}
      <div className="border-b border-[var(--border-hairline)] p-3">
        <div className="mb-1.5 flex items-center justify-between px-1">
          <span className="text-[10.5px] font-medium tracking-wider text-[var(--text-muted)] uppercase">
            账号上下文
          </span>
          <button
            type="button"
            onClick={() => openQrModal()}
            className="inline-flex items-center gap-0.5 text-[11px] font-medium text-[var(--accent)] transition hover:opacity-80"
          >
            <Plus className="h-3 w-3" />
            扫码接入
          </button>
        </div>

        <div className="relative">
          <select
            value={selectedAccount}
            onChange={(e) => setSelectedAccount(e.target.value)}
            aria-label="选择当前账号作用域"
            className="lp-select h-9 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] pr-8 pl-3 text-xs font-medium text-[var(--text-primary)] outline-none transition hover:border-[var(--border-strong)] focus:border-[var(--border-focus)]"
          >
            <option value="all">全部账号（{accounts.length}）</option>
            {accounts.map((acc) => (
              <option key={acc.account_id} value={acc.account_id}>
                {acc.account_id} · {acc.user_name || regionLabel(acc.region)}
              </option>
            ))}
          </select>
          <ChevronDown className="pointer-events-none absolute top-1/2 right-2.5 h-3.5 w-3.5 -translate-y-1/2 text-[var(--text-muted)]" />
        </div>
      </div>

      {/* 主导航 */}
      <nav className="flex-1 space-y-1 overflow-y-auto p-3">
        {navItems.map((item) => {
          const Icon = item.icon;
          const active = route === item.id;
          return (
            <button
              key={item.id}
              type="button"
              onClick={() => navigate(item.id)}
              className={cn(
                "group flex w-full items-center justify-between rounded-lg px-3 py-2 text-[13px] font-medium transition",
                active
                  ? "bg-[var(--bg-active)] text-[var(--accent)]"
                  : "text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]",
              )}
            >
              <span className="flex items-center gap-2.5">
                <Icon
                  className={cn(
                    "h-4 w-4 transition",
                    active
                      ? "text-[var(--accent)]"
                      : "text-[var(--text-muted)] group-hover:text-[var(--text-primary)]",
                  )}
                />
                {item.label}
              </span>
              {item.badge && (
                <span
                  className={cn(
                    "font-mono-num rounded-md px-1.5 py-0.5 text-[10.5px]",
                    item.id === "overview" && authNeededCount > 0
                      ? "bg-[var(--status-danger-soft)] text-[var(--status-danger)]"
                      : active
                        ? "bg-[var(--accent-soft)] text-[var(--accent)]"
                        : "bg-[var(--bg-elevated)] text-[var(--text-muted)]",
                  )}
                >
                  {item.badge}
                </span>
              )}
            </button>
          );
        })}

        {/* 快捷命令面板入口 */}
        <div className="pt-3">
          <button
            type="button"
            onClick={() => setCommandOpen(true)}
            className="flex w-full items-center justify-between rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)]/70 px-3 py-2 text-xs text-[var(--text-muted)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
          >
            <span className="flex items-center gap-2">
              <Command className="h-3.5 w-3.5" />
              快捷命令面板
            </span>
            <kbd className="font-mono-num rounded border border-[var(--border-hairline)] bg-[var(--bg-surface)] px-1.5 py-0.5 text-[10px]">
              Ctrl K
            </kbd>
          </button>
        </div>
      </nav>

      {/* 底部实时链路状态与系统控制 */}
      <div className="border-t border-[var(--border-hairline)] p-3">
        <div className="mb-2.5 flex items-center justify-between rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)]/80 px-3 py-2">
          <SseStatusDot state={sseState} paused={ssePaused} />
          <span className="font-mono-num text-[10.5px] text-[var(--text-muted)]">SSE</span>
        </div>

        <div className="grid grid-cols-2 gap-1.5">
          <button
            type="button"
            onClick={toggleTheme}
            className="inline-flex h-8 items-center justify-center gap-1.5 rounded-lg border border-[var(--border-hairline)] text-xs text-[var(--text-secondary)] transition hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
          >
            {theme === "dark" ? (
              <>
                <Sun className="h-3.5 w-3.5" />
                浅色
              </>
            ) : (
              <>
                <Moon className="h-3.5 w-3.5" />
                暗色
              </>
            )}
          </button>

          <button
            type="button"
            onClick={onLogout}
            className="inline-flex h-8 items-center justify-center gap-1.5 rounded-lg border border-[var(--border-hairline)] text-xs text-[var(--text-secondary)] transition hover:border-[var(--status-danger)]/35 hover:bg-[var(--status-danger-soft)] hover:text-[var(--status-danger)]"
          >
            <LogOut className="h-3.5 w-3.5" />
            退出
          </button>
        </div>
      </div>
    </aside>
  );

  return (
    <>
      {/* 桌面端固定侧栏 */}
      <div className="hidden h-full shrink-0 lg:block">{content}</div>

      {/* 移动端抽屉侧栏 */}
      {mobileNavOpen && (
        <div
          className="animate-fade-in fixed inset-0 z-40 flex bg-black/55 backdrop-blur-xs lg:hidden"
          onMouseDown={(e) => {
            if (e.target === e.currentTarget) setMobileNavOpen(false);
          }}
        >
          <div className="h-full shadow-2xl">{content}</div>
        </div>
      )}
    </>
  );
}
