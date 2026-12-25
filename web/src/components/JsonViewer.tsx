import { Check, Copy } from "lucide-react";
import { useMemo, useState } from "react";
import { cn } from "@/lib/cn";
import { copyToClipboard } from "@/lib/format";

export function JsonViewer({
  data,
  className,
  maxHeight = "max-h-[460px]",
}: {
  data: unknown;
  className?: string;
  maxHeight?: string;
}) {
  const [copied, setCopied] = useState(false);

  const formatted = useMemo(() => {
    try {
      return JSON.stringify(data, null, 2);
    } catch {
      return String(data);
    }
  }, [data]);

  const handleCopy = async () => {
    const ok = await copyToClipboard(formatted);
    if (ok) {
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    }
  };

  return (
    <div
      className={cn(
        "relative overflow-hidden rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)]",
        className,
      )}
    >
      <div className="flex items-center justify-between border-b border-[var(--border-hairline)] px-3 py-1.5">
        <span className="font-mono-num text-[11px] uppercase tracking-wider text-[var(--text-muted)]">
          JSON Payload
        </span>
        <button
          type="button"
          onClick={handleCopy}
          className="inline-flex items-center gap-1 rounded-md px-2 py-0.5 text-[11px] text-[var(--text-secondary)] transition hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
        >
          {copied ? (
            <>
              <Check className="h-3 w-3 text-[var(--status-ok)]" />
              已复制
            </>
          ) : (
            <>
              <Copy className="h-3 w-3" />
              复制
            </>
          )}
        </button>
      </div>
      <pre
        className={cn(
          "font-mono-num overflow-auto p-3 text-[12px] leading-relaxed text-[var(--text-secondary)] whitespace-pre-wrap break-all",
          maxHeight,
        )}
      >
        {formatted}
      </pre>
    </div>
  );
}
