import { newId } from "@/lib/id";
import { create } from "zustand";
import type { EventEnvelope, Region } from "@/types/api";

export type NavRoute = "overview" | "events" | "chats" | "contacts" | "rpc";
export type ThemeMode = "dark" | "light";
export type SseState = "disconnected" | "connecting" | "connected" | "error";

export interface QrModalPreset {
  open: boolean;
  accountId?: string;
  region?: Region;
  initialTab?: "qr" | "cookie";
  lockAccount?: boolean;
}

export interface ToastItem {
  id: string;
  tone: "info" | "success" | "error";
  title: string;
  description?: string;
}

export interface ChatTarget {
  accountId: string;
  chatId: string;
}

const ROUTE_TO_PATH: Record<NavRoute, string> = {
  overview: "/",
  events: "/events",
  chats: "/chats",
  contacts: "/contacts",
  rpc: "/rpc",
};

export function pathToRoute(pathname: string): NavRoute {
  const clean = pathname.replace(/\/+$/, "") || "/";
  if (clean === "/events") return "events";
  if (clean === "/chats") return "chats";
  if (clean === "/contacts") return "contacts";
  if (clean === "/rpc") return "rpc";
  return "overview";
}

function loadInitialTheme(): ThemeMode {
  try {
    const saved = localStorage.getItem("larkport.theme");
    if (saved === "light" || saved === "dark") return saved;
  } catch {
    // 忽略受限存储环境错误
  }
  return "dark";
}

function applyTheme(theme: ThemeMode) {
  document.documentElement.classList.toggle("dark", theme === "dark");
  document.documentElement.dataset.theme = theme;
  try {
    localStorage.setItem("larkport.theme", theme);
  } catch {
    // 忽略
  }
}

const MAX_LIVE_EVENTS = 400;

interface AppState {
  theme: ThemeMode;
  route: NavRoute;
  selectedAccount: string; // "all" 或具体 account_id
  mobileNavOpen: boolean;
  commandOpen: boolean;
  qrModal: QrModalPreset;
  pendingChatTarget: ChatTarget | null;

  sseState: SseState;
  ssePaused: boolean;
  sseLatestSeq: number;
  lastHeartbeatAt: string | null;
  liveEvents: EventEnvelope[];
  eventVersion: number;

  toasts: ToastItem[];

  setTheme: (theme: ThemeMode) => void;
  toggleTheme: () => void;
  navigate: (route: NavRoute, options?: { replace?: boolean }) => void;
  syncRouteFromLocation: () => void;
  setSelectedAccount: (account: string) => void;
  setMobileNavOpen: (open: boolean) => void;
  setCommandOpen: (open: boolean) => void;
  openQrModal: (preset?: Omit<QrModalPreset, "open">) => void;
  closeQrModal: () => void;
  openChatTarget: (target: ChatTarget) => void;
  consumePendingChatTarget: () => ChatTarget | null;

  setSseState: (state: SseState) => void;
  setSsePaused: (paused: boolean) => void;
  recordHeartbeat: (latestSeq: number, serverTime: string) => void;
  pushLiveEvent: (event: EventEnvelope) => void;
  clearLiveEvents: () => void;

  pushToast: (toast: Omit<ToastItem, "id">) => void;
  dismissToast: (id: string) => void;
}

export const useAppStore = create<AppState>((set, get) => ({
  theme: loadInitialTheme(),
  route: pathToRoute(window.location.pathname),
  selectedAccount: "all",
  mobileNavOpen: false,
  commandOpen: false,
  qrModal: { open: false },
  pendingChatTarget: null,

  sseState: "disconnected",
  ssePaused: false,
  sseLatestSeq: 0,
  lastHeartbeatAt: null,
  liveEvents: [],
  eventVersion: 0,

  toasts: [],

  setTheme: (theme) => {
    applyTheme(theme);
    set({ theme });
  },

  toggleTheme: () => {
    const next: ThemeMode = get().theme === "dark" ? "light" : "dark";
    applyTheme(next);
    set({ theme: next });
  },

  navigate: (route, options) => {
    const targetPath = ROUTE_TO_PATH[route];
    if (window.location.pathname !== targetPath) {
      if (options?.replace) {
        window.history.replaceState(null, "", targetPath);
      } else {
        window.history.pushState(null, "", targetPath);
      }
    }
    set({ route, mobileNavOpen: false });
  },

  syncRouteFromLocation: () => {
    set({ route: pathToRoute(window.location.pathname) });
  },

  setSelectedAccount: (selectedAccount) => set({ selectedAccount }),
  setMobileNavOpen: (mobileNavOpen) => set({ mobileNavOpen }),
  setCommandOpen: (commandOpen) => set({ commandOpen }),

  openQrModal: (preset) =>
    set({
      qrModal: {
        open: true,
        accountId: preset?.accountId,
        region: preset?.region,
        initialTab: preset?.initialTab ?? "qr",
        lockAccount: preset?.lockAccount ?? false,
      },
    }),

  closeQrModal: () => set({ qrModal: { open: false } }),

  openChatTarget: (target) => {
    set({
      pendingChatTarget: target,
      selectedAccount: target.accountId,
    });
    get().navigate("chats");
  },

  consumePendingChatTarget: () => {
    const target = get().pendingChatTarget;
    if (target) {
      set({ pendingChatTarget: null });
    }
    return target;
  },

  setSseState: (sseState) => set({ sseState }),
  setSsePaused: (ssePaused) => set({ ssePaused }),

  recordHeartbeat: (latestSeq, serverTime) =>
    set((s) => ({
      sseLatestSeq: Math.max(s.sseLatestSeq, latestSeq),
      lastHeartbeatAt: serverTime,
    })),

  pushLiveEvent: (event) =>
    set((s) => {
      const nextSeq = Math.max(s.sseLatestSeq, event.seq_id);
      if (s.ssePaused) {
        return { sseLatestSeq: nextSeq };
      }
      if (s.liveEvents.some((item) => item.event_id === event.event_id)) {
        return { sseLatestSeq: nextSeq };
      }
      const next = [event, ...s.liveEvents];
      if (next.length > MAX_LIVE_EVENTS) {
        next.length = MAX_LIVE_EVENTS;
      }
      return {
        liveEvents: next,
        sseLatestSeq: nextSeq,
        eventVersion: s.eventVersion + 1,
      };
    }),

  clearLiveEvents: () => set({ liveEvents: [] }),

  pushToast: (toast) => {
    const id = newId();
    set((s) => ({ toasts: [...s.toasts.slice(-3), { ...toast, id }] }));
    window.setTimeout(() => {
      set((s) => ({ toasts: s.toasts.filter((t) => t.id !== id) }));
    }, 3600);
  },

  dismissToast: (id) =>
    set((s) => ({ toasts: s.toasts.filter((t) => t.id !== id) })),
}));
