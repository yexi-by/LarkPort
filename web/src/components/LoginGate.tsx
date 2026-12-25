import { ArrowRight, Eye, EyeOff, KeyRound, Moon, ShieldCheck, Sun } from "lucide-react";
import { type FormEvent, useState } from "react";
import { BrandMark } from "@/components/Logo";
import { ApiClientError, api } from "@/lib/api";
import { useAppStore } from "@/store/useAppStore";

export function LoginGate({
  version,
  onSuccess,
}: {
  version: string;
  onSuccess: () => void;
}) {
  const [token, setToken] = useState("");
  const [showToken, setShowToken] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const theme = useAppStore((s) => s.theme);
  const toggleTheme = useAppStore((s) => s.toggleTheme);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const cleaned = token.trim();
    if (!cleaned) {
      setError("请输入服务端配置的 LARKPORT_TOKEN");
      return;
    }
    setSubmitting(true);
    setError(null);
    try {
      await api.loginSession(cleaned);
      onSuccess();
    } catch (err) {
      if (err instanceof ApiClientError) {
        setError(err.message);
      } else {
        setError("连接服务端失败，请检查网络与服务状态");
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="bg-precision-grid relative flex min-h-screen flex-col items-center justify-center overflow-hidden px-4 py-10">
      {/* 顶部克制光源 */}
      <div
        aria-hidden="true"
        className="pointer-events-none absolute -top-40 left-1/2 h-[420px] w-[760px] -translate-x-1/2 rounded-full opacity-55 blur-3xl dark:opacity-35"
        style={{
          background:
            "radial-gradient(closest-side, rgba(76, 154, 255, 0.28), rgba(52, 211, 153, 0.08) 55%, transparent 100%)",
        }}
      />

      <button
        type="button"
        onClick={toggleTheme}
        className="fixed top-5 right-5 inline-flex h-9 w-9 items-center justify-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-surface)] text-[var(--text-secondary)] transition hover:border-[var(--border-strong)] hover:text-[var(--text-primary)]"
        title={theme === "dark" ? "切换浅色主题" : "切换暗色主题"}
      >
        {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
      </button>

      <div className="animate-modal-in surface-card relative w-full max-w-[420px] rounded-2xl p-8">
        <div className="flex items-center gap-3.5">
          <BrandMark size={42} />
          <div>
            <div className="flex items-center gap-2">
              <h1 className="text-lg font-semibold tracking-tight text-[var(--text-primary)]">
                LarkPort 控制台
              </h1>
              <span className="font-mono-num rounded-md border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-1.5 py-0.5 text-[11px] text-[var(--text-muted)]">
                v{version}
              </span>
            </div>
            <p className="mt-0.5 text-xs text-[var(--text-secondary)]">
              个人飞书 / Lark 多账号双向通信控制面
            </p>
          </div>
        </div>

        <form onSubmit={handleSubmit} className="mt-7 space-y-4">
          <div>
            <label
              htmlFor="larkport-token"
              className="mb-1.5 flex items-center justify-between text-xs font-medium text-[var(--text-secondary)]"
            >
              <span>访问密钥（LARKPORT_TOKEN）</span>
              <span className="font-mono-num text-[11px] text-[var(--text-muted)]">
                HttpOnly 会话
              </span>
            </label>
            <div className="relative">
              <KeyRound className="pointer-events-none absolute top-1/2 left-3.5 h-4 w-4 -translate-y-1/2 text-[var(--text-muted)]" />
              <input
                id="larkport-token"
                type={showToken ? "text" : "password"}
                autoComplete="current-password"
                autoFocus
                value={token}
                onChange={(e) => {
                  setToken(e.target.value);
                  if (error) setError(null);
                }}
                placeholder="输入服务端单密钥令牌"
                className="font-mono-num h-11 w-full rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] pr-10 pl-10 text-sm text-[var(--text-primary)] outline-none transition placeholder:font-sans placeholder:text-[var(--text-faint)] focus:border-[var(--border-focus)] focus:ring-2 focus:ring-[var(--accent-soft)]"
              />
              <button
                type="button"
                onClick={() => setShowToken((v) => !v)}
                className="absolute top-1/2 right-2.5 -translate-y-1/2 rounded-md p-1.5 text-[var(--text-muted)] transition hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
                aria-label={showToken ? "隐藏令牌" : "显示令牌"}
              >
                {showToken ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
              </button>
            </div>
          </div>

          {error && (
            <div className="rounded-xl border border-[var(--status-danger)]/25 bg-[var(--status-danger-soft)] px-3.5 py-2.5 text-xs text-[var(--status-danger)]">
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={submitting}
            className="inline-flex h-11 w-full items-center justify-center gap-2 rounded-xl bg-[var(--accent)] px-4 text-sm font-medium text-[var(--accent-fg)] shadow-sm transition hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-60"
          >
            {submitting ? "正在校验令牌..." : "进入控制面"}
            {!submitting && <ArrowRight className="h-4 w-4" />}
          </button>
        </form>

        <div className="mt-6 flex items-start gap-2.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-elevated)]/60 p-3 text-[11.5px] leading-relaxed text-[var(--text-muted)]">
          <ShieldCheck className="mt-0.5 h-4 w-4 shrink-0 text-[var(--status-ok)]" />
          <span>
            验证通过后下发签名 HttpOnly 会话 Cookie（明文密钥不落盘），原生支持实时 SSE 流与内联媒体预览。
          </span>
        </div>
      </div>
    </div>
  );
}
