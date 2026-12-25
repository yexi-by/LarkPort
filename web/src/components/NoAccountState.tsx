import type { LucideIcon } from "lucide-react";
import { QrCode } from "lucide-react";
import { useAppStore } from "@/store/useAppStore";

export function NoAccountState({
  icon: Icon,
  title,
  description,
}: {
  icon: LucideIcon;
  title: string;
  description: string;
}) {
  const openQrModal = useAppStore((s) => s.openQrModal);

  return (
    <div className="flex h-full items-center justify-center p-6">
      <div className="surface-card bg-precision-grid flex w-full max-w-[460px] flex-col items-center rounded-2xl px-8 py-12 text-center">
        <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-[var(--accent-soft)] text-[var(--accent)]">
          <Icon className="h-6 w-6" />
        </div>
        <h2 className="mt-4 text-sm font-semibold text-[var(--text-primary)]">{title}</h2>
        <p className="mt-1.5 text-xs leading-relaxed text-[var(--text-secondary)]">
          {description}
        </p>
        <button
          type="button"
          onClick={() => openQrModal()}
          className="mt-5 inline-flex h-9 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-4 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
        >
          <QrCode className="h-3.5 w-3.5" />
          扫码接入账号
        </button>
      </div>
    </div>
  );
}
