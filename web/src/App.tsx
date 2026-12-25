import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Command, Loader2, Menu, QrCode } from "lucide-react";
import { useEffect } from "react";
import { CommandPalette } from "@/components/CommandPalette";
import { LoginGate } from "@/components/LoginGate";
import { BrandMark } from "@/components/Logo";
import { QrLoginModal } from "@/components/QrLoginModal";
import { Sidebar } from "@/components/Sidebar";
import { ToastViewport } from "@/components/ToastViewport";
import { useEventStream } from "@/hooks/useEventStream";
import { api, setUnauthorizedHandler } from "@/lib/api";
import { useAppStore } from "@/store/useAppStore";
import { ChatsView } from "@/views/ChatsView";
import { ContactsView } from "@/views/ContactsView";
import { EventsView } from "@/views/EventsView";
import { OverviewView } from "@/views/OverviewView";
import { RpcView } from "@/views/RpcView";

export function App() {
  const queryClient = useQueryClient();
  const route = useAppStore((s) => s.route);
  const syncRouteFromLocation = useAppStore((s) => s.syncRouteFromLocation);
  const setMobileNavOpen = useAppStore((s) => s.setMobileNavOpen);
  const setCommandOpen = useAppStore((s) => s.setCommandOpen);
  const openQrModal = useAppStore((s) => s.openQrModal);
  const pushToast = useAppStore((s) => s.pushToast);

  useEffect(() => {
    const onPop = () => syncRouteFromLocation();
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, [syncRouteFromLocation]);

  const sessionQuery = useQuery({
    queryKey: ["web-session"],
    queryFn: api.getSession,
    retry: false,
    refetchOnWindowFocus: false,
  });

  const authenticated = sessionQuery.data?.authenticated === true;

  useEffect(() => {
    setUnauthorizedHandler(() => {
      queryClient.setQueryData(["web-session"], {
        authenticated: false,
        version: sessionQuery.data?.version ?? "0.1.0",
      });
    });
    return () => setUnauthorizedHandler(null);
  }, [queryClient, sessionQuery.data?.version]);

  // 登录后挂载全局单一 SSE 事件流
  useEventStream(authenticated);

  const statusQuery = useQuery({
    queryKey: ["status"],
    enabled: authenticated,
    queryFn: api.getStatus,
    refetchInterval: 15_000,
  });

  const accountsQuery = useQuery({
    queryKey: ["accounts"],
    enabled: authenticated,
    queryFn: api.listAccounts,
    refetchInterval: 15_000,
  });

  const handleLogout = async () => {
    try {
      await api.logoutSession();
    } finally {
      queryClient.clear();
      queryClient.setQueryData(["web-session"], {
        authenticated: false,
        version: sessionQuery.data?.version ?? "0.1.0",
      });
      pushToast({ tone: "info", title: "已退出当前控制面会话" });
    }
  };

  if (sessionQuery.isLoading) {
    return (
      <div className="flex h-screen items-center justify-center gap-2.5 text-xs text-[var(--text-muted)]">
        <Loader2 className="h-4 w-4 animate-spin text-[var(--accent)]" />
        正在连接 LarkPort 服务端...
      </div>
    );
  }

  if (!authenticated) {
    return (
      <>
        <LoginGate
          version={sessionQuery.data?.version ?? "0.1.0"}
          onSuccess={() => {
            void queryClient.invalidateQueries({ queryKey: ["web-session"] });
          }}
        />
        <ToastViewport />
      </>
    );
  }

  const accounts = accountsQuery.data?.accounts ?? statusQuery.data?.accounts ?? [];
  const version = statusQuery.data?.version ?? sessionQuery.data?.version ?? "0.1.0";

  return (
    <div className="flex h-screen overflow-hidden bg-[var(--bg-canvas)] text-[var(--text-primary)]">
      <Sidebar version={version} accounts={accounts} onLogout={() => void handleLogout()} />

      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        {/* 移动端顶部导航条 */}
        <header className="glass-bar flex h-13 shrink-0 items-center justify-between border-b border-[var(--border-hairline)] px-4 lg:hidden">
          <div className="flex items-center gap-2.5">
            <button
              type="button"
              onClick={() => setMobileNavOpen(true)}
              className="rounded-lg p-1.5 text-[var(--text-secondary)] hover:bg-[var(--bg-hover)]"
              aria-label="打开菜单"
            >
              <Menu className="h-5 w-5" />
            </button>
            <BrandMark size={24} />
            <span className="text-sm font-semibold tracking-tight">LarkPort</span>
          </div>

          <div className="flex items-center gap-1.5">
            <button
              type="button"
              onClick={() => setCommandOpen(true)}
              className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] text-[var(--text-secondary)]"
              aria-label="快捷命令"
            >
              <Command className="h-4 w-4" />
            </button>
            <button
              type="button"
              onClick={() => openQrModal()}
              className="inline-flex h-8 items-center gap-1 rounded-lg bg-[var(--accent)] px-2.5 text-xs font-medium text-[var(--accent-fg)]"
            >
              <QrCode className="h-3.5 w-3.5" />
              扫码
            </button>
          </div>
        </header>

        {/* 主视图区域 */}
        <main className="min-h-0 flex-1 overflow-y-auto">
          {route === "overview" && (
            <OverviewView
              status={statusQuery.data}
              accounts={accounts}
              isRefreshing={statusQuery.isFetching || accountsQuery.isFetching}
              onRefresh={() => {
                void statusQuery.refetch();
                void accountsQuery.refetch();
              }}
            />
          )}
          {route === "events" && <EventsView accounts={accounts} />}
          {route === "chats" && <ChatsView accounts={accounts} />}
          {route === "contacts" && <ContactsView accounts={accounts} />}
          {route === "rpc" && <RpcView accounts={accounts} />}
        </main>
      </div>

      <QrLoginModal />
      <CommandPalette accounts={accounts} />
      <ToastViewport />
    </div>
  );
}
