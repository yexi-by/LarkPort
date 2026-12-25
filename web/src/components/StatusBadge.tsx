import { cn } from "@/lib/cn";
import { accountStatusLabel, deliveryModeLabel, regionLabel } from "@/lib/format";
import type { SseState } from "@/store/useAppStore";
import type { AccountStatus, DeliveryMode, Region } from "@/types/api";

export function AccountStatusBadge({
  status,
  compact = false,
}: {
  status: AccountStatus;
  compact?: boolean;
}) {
  const styles: Record<AccountStatus, { dot: string; pill: string; pulse?: boolean }> = {
    running: {
      dot: "bg-[var(--status-ok)]",
      pill: "bg-[var(--status-ok-soft)] text-[var(--status-ok)] border-[var(--status-ok)]/20",
      pulse: true,
    },
    connecting: {
      dot: "bg-[var(--status-warn)]",
      pill: "bg-[var(--status-warn-soft)] text-[var(--status-warn)] border-[var(--status-warn)]/25",
      pulse: true,
    },
    reconnecting: {
      dot: "bg-[var(--status-warn)]",
      pill: "bg-[var(--status-warn-soft)] text-[var(--status-warn)] border-[var(--status-warn)]/25",
      pulse: true,
    },
    auth_required: {
      dot: "bg-[var(--status-danger)]",
      pill: "bg-[var(--status-danger-soft)] text-[var(--status-danger)] border-[var(--status-danger)]/25",
    },
    stopped: {
      dot: "bg-[var(--status-muted)]",
      pill: "bg-[var(--status-muted-soft)] text-[var(--status-muted)] border-transparent",
    },
    idle: {
      dot: "bg-[var(--status-muted)]",
      pill: "bg-[var(--status-muted-soft)] text-[var(--status-muted)] border-transparent",
    },
  };

  const config = styles[status] ?? styles.idle;

  return (
    <span
      className={cn(
        "inline-flex items-center gap-1.5 rounded-full border font-medium whitespace-nowrap",
        compact ? "px-2 py-0.5 text-[11px]" : "px-2.5 py-0.5 text-xs",
        config.pill,
      )}
    >
      <span className="relative flex h-2 w-2 items-center justify-center">
        {config.pulse && (
          <span
            className={cn(
              "animate-pulse-ring absolute inline-flex h-2 w-2 rounded-full",
              config.dot,
            )}
          />
        )}
        <span className={cn("relative inline-flex h-1.5 w-1.5 rounded-full", config.dot)} />
      </span>
      {accountStatusLabel(status)}
    </span>
  );
}

export function RegionBadge({ region }: { region: Region }) {
  const isFeishu = region === "feishu";
  return (
    <span
      className={cn(
        "inline-flex items-center rounded-md border px-1.5 py-0.5 text-[11px] font-medium tracking-tight whitespace-nowrap",
        isFeishu
          ? "border-sky-500/25 bg-sky-500/10 text-sky-600 dark:text-sky-300"
          : "border-indigo-500/25 bg-indigo-500/10 text-indigo-600 dark:text-indigo-300",
      )}
    >
      {regionLabel(region)}
    </span>
  );
}

export function DeliveryBadge({ mode }: { mode: DeliveryMode }) {
  const styles: Record<DeliveryMode, string> = {
    realtime: "border-emerald-500/25 bg-emerald-500/10 text-emerald-600 dark:text-emerald-300",
    backfill: "border-amber-500/25 bg-amber-500/10 text-amber-600 dark:text-amber-300",
    system: "border-slate-500/25 bg-slate-500/10 text-slate-600 dark:text-slate-300",
  };
  return (
    <span
      className={cn(
        "inline-flex items-center rounded px-1.5 py-0.5 text-[10px] font-medium border",
        styles[mode],
      )}
    >
      {deliveryModeLabel(mode)}
    </span>
  );
}

export function SseStatusDot({
  state,
  paused,
}: {
  state: SseState;
  paused?: boolean;
}) {
  if (paused) {
    return (
      <span className="inline-flex items-center gap-1.5 text-xs text-[var(--status-warn)]">
        <span className="h-2 w-2 rounded-full bg-[var(--status-warn)]" />
        已暂停缓冲
      </span>
    );
  }
  if (state === "connected") {
    return (
      <span className="inline-flex items-center gap-1.5 text-xs text-[var(--status-ok)]">
        <span className="relative flex h-2 w-2 items-center justify-center">
          <span className="animate-pulse-ring absolute inline-flex h-2 w-2 rounded-full bg-[var(--status-ok)]" />
          <span className="relative inline-flex h-1.5 w-1.5 rounded-full bg-[var(--status-ok)]" />
        </span>
        实时流在线
      </span>
    );
  }
  if (state === "connecting") {
    return (
      <span className="inline-flex items-center gap-1.5 text-xs text-[var(--status-warn)]">
        <span className="h-2 w-2 animate-pulse rounded-full bg-[var(--status-warn)]" />
        正在建立流
      </span>
    );
  }
  return (
    <span className="inline-flex items-center gap-1.5 text-xs text-[var(--status-danger)]">
      <span className="h-2 w-2 rounded-full bg-[var(--status-danger)]" />
      流连接中断
    </span>
  );
}
