import { useQueryClient } from "@tanstack/react-query";
import {
  CheckCircle2,
  Cookie,
  Globe2,
  Loader2,
  QrCode,
  RefreshCw,
  ShieldAlert,
  Smartphone,
  X,
} from "lucide-react";
import QRCode from "qrcode";
import { type FormEvent, useCallback, useEffect, useRef, useState } from "react";
import { ApiClientError, api } from "@/lib/api";
import { cn } from "@/lib/cn";
import { useAppStore } from "@/store/useAppStore";
import type { AccountSummary, QrLoginStatus, Region } from "@/types/api";

const ACCOUNT_ID_REGEX = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const QUICK_ALIASES = ["default", "work", "personal", "intl"];

export function QrLoginModal() {
  const queryClient = useQueryClient();
  const qrModal = useAppStore((s) => s.qrModal);
  const closeQrModal = useAppStore((s) => s.closeQrModal);
  const setSelectedAccount = useAppStore((s) => s.setSelectedAccount);
  const pushToast = useAppStore((s) => s.pushToast);

  const [tab, setTab] = useState<"qr" | "cookie">("qr");
  const [accountId, setAccountId] = useState("work");
  const [region, setRegion] = useState<Region>("feishu");

  // 扫码状态机
  const [starting, setStarting] = useState(false);
  const [sessionId, setSessionId] = useState<string | null>(null);
  const [qrSvg, setQrSvg] = useState<string | null>(null);
  const [qrStatus, setQrStatus] = useState<QrLoginStatus | null>(null);
  const [qrMessage, setQrMessage] = useState<string | null>(null);
  const [confirmedAccount, setConfirmedAccount] = useState<AccountSummary | null>(null);
  const [expiresAtMs, setExpiresAtMs] = useState<number>(0);
  const [totalDurationSec, setTotalDurationSec] = useState<number>(180);
  const [remainingSec, setRemainingSec] = useState<number>(0);
  const [error, setError] = useState<string | null>(null);

  // Cookie 导入表单
  const [cookieText, setCookieText] = useState("");
  const [importingCookie, setImportingCookie] = useState(false);

  const abortRef = useRef<AbortController | null>(null);

  const cancelPolling = useCallback(() => {
    if (abortRef.current) {
      abortRef.current.abort();
      abortRef.current = null;
    }
  }, []);

  const resetQrState = useCallback(() => {
    cancelPolling();
    setStarting(false);
    setSessionId(null);
    setQrSvg(null);
    setQrStatus(null);
    setQrMessage(null);
    setConfirmedAccount(null);
    setExpiresAtMs(0);
    setRemainingSec(0);
    setError(null);
  }, [cancelPolling]);

  // 弹窗打开时按预设初始化状态
  useEffect(() => {
    if (!qrModal.open) {
      resetQrState();
      setCookieText("");
      return;
    }
    setTab(qrModal.initialTab ?? "qr");
    setAccountId(qrModal.accountId ?? "work");
    setRegion(qrModal.region ?? "feishu");
    resetQrState();
  }, [qrModal.open, qrModal.accountId, qrModal.region, qrModal.initialTab, resetQrState]);

  // Esc 快捷键关闭
  useEffect(() => {
    if (!qrModal.open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") closeQrModal();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [qrModal.open, closeQrModal]);

  // 二维码有效期倒计时
  useEffect(() => {
    if (!expiresAtMs || qrStatus === "confirmed" || qrStatus === "expired" || qrStatus === "canceled") {
      return;
    }
    const tick = () => {
      const left = Math.max(0, Math.ceil((expiresAtMs - Date.now()) / 1000));
      setRemainingSec(left);
    };
    tick();
    const timer = window.setInterval(tick, 1000);
    return () => window.clearInterval(timer);
  }, [expiresAtMs, qrStatus]);

  const startQrFlow = useCallback(
    async (targetAccount: string, targetRegion: Region) => {
      const trimmed = targetAccount.trim();
      if (!ACCOUNT_ID_REGEX.test(trimmed)) {
        setError("账号别名须以字母或数字开头，可包含字母、数字、点、横线或下划线（最长 64 位）");
        return;
      }

      resetQrState();
      setStarting(true);
      const controller = new AbortController();
      abortRef.current = controller;

      try {
        const started = await api.startQrLogin(trimmed, targetRegion);
        if (controller.signal.aborted) return;

        const svg = await QRCode.toString(started.qr_content, {
          type: "svg",
          margin: 1,
          errorCorrectionLevel: "M",
          color: {
            dark: "#0B0F19",
            light: "#FFFFFF",
          },
        });
        if (controller.signal.aborted) return;

        setSessionId(started.session_id);
        setQrSvg(svg);
        setQrStatus("waiting");
        setTotalDurationSec(Math.max(1, started.expires_in));
        setExpiresAtMs(Date.now() + started.expires_in * 1000);
        setRemainingSec(started.expires_in);
        setStarting(false);

        // 长轮询状态机直至终态或取消
        while (!controller.signal.aborted) {
          const polled = await api.pollQrLogin(
            trimmed,
            started.session_id,
            15,
            controller.signal,
          );
          if (controller.signal.aborted) return;

          setQrStatus(polled.status);
          setQrMessage(polled.message ?? null);

          if (polled.status === "confirmed") {
            setConfirmedAccount(polled.account ?? null);
            await Promise.all([
              queryClient.invalidateQueries({ queryKey: ["status"] }),
              queryClient.invalidateQueries({ queryKey: ["accounts"] }),
            ]);
            setSelectedAccount(trimmed);
            pushToast({
              tone: "success",
              title: `账号 ${trimmed} 已登录上线`,
              description: polled.account?.user_name
                ? `已绑定 ${polled.account.user_name}`
                : "飞书长连接已启动",
            });
            return;
          }

          if (polled.status === "expired" || polled.status === "canceled") {
            return;
          }
        }
      } catch (err) {
        if (controller.signal.aborted) return;
        setStarting(false);
        const message =
          err instanceof ApiClientError ? err.message : "发起扫码会话失败，请稍后重试";
        setError(message);
      }
    },
    [pushToast, queryClient, resetQrState, setSelectedAccount],
  );

  // 若是针对已有账号一键重扫，打开弹窗后直接自动拉起二维码
  useEffect(() => {
    if (
      qrModal.open &&
      qrModal.lockAccount &&
      qrModal.accountId &&
      (qrModal.initialTab ?? "qr") === "qr"
    ) {
      void startQrFlow(qrModal.accountId, qrModal.region ?? "feishu");
    }
  }, [qrModal.open, qrModal.lockAccount, qrModal.accountId, qrModal.region, qrModal.initialTab, startQrFlow]);

  const handleCookieSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = accountId.trim();
    if (!ACCOUNT_ID_REGEX.test(trimmed)) {
      setError("账号别名格式不正确");
      return;
    }
    if (!cookieText.trim()) {
      setError("请粘贴从浏览器复制的完整 Cookie 字符串");
      return;
    }
    setImportingCookie(true);
    setError(null);
    try {
      const summary = await api.importCookie(trimmed, region, cookieText.trim());
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["status"] }),
        queryClient.invalidateQueries({ queryKey: ["accounts"] }),
      ]);
      setSelectedAccount(trimmed);
      pushToast({
        tone: "success",
        title: `账号 ${trimmed} Cookie 导入成功`,
        description: summary.user_name ? `已接入 ${summary.user_name}` : "长连接正在启动",
      });
      closeQrModal();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : "导入 Cookie 失败");
    } finally {
      setImportingCookie(false);
    }
  };

  if (!qrModal.open) return null;

  const progressRatio =
    totalDurationSec > 0 ? Math.min(1, Math.max(0, remainingSec / totalDurationSec)) : 0;

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label="接入飞书或 Lark 账号"
      className="animate-fade-in fixed inset-0 z-50 isolate flex items-center justify-center bg-black/65 p-4 backdrop-blur-sm"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) closeQrModal();
      }}
    >
      <div
        className="animate-modal-in relative w-full max-w-[540px] overflow-hidden rounded-2xl border border-[var(--border-strong)] bg-[var(--bg-surface)]"
        style={{ boxShadow: "var(--shadow-modal)" }}
      >
        {/* 弹窗头部 */}
        <div className="flex items-center justify-between border-b border-[var(--border-hairline)] px-6 py-4">
          <div className="flex items-center gap-2.5">
            <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-[var(--accent-soft)] text-[var(--accent)]">
              <QrCode className="h-4 w-4" />
            </div>
            <div>
              <h2 className="text-[15px] font-semibold text-[var(--text-primary)]">
                {qrModal.lockAccount ? `重新扫码认证 · ${qrModal.accountId}` : "接入飞书 / Lark 账号"}
              </h2>
              <p className="text-xs text-[var(--text-muted)]">
                纯 Web 协议扫码直连，凭证在服务端加密落盘
              </p>
            </div>
          </div>
          <button
            type="button"
            onClick={closeQrModal}
            className="rounded-lg p-1.5 text-[var(--text-muted)] transition hover:bg-[var(--bg-hover)] hover:text-[var(--text-primary)]"
            aria-label="关闭弹窗"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        {/* 方式切换 Segmented Control */}
        <div className="px-6 pt-4">
          <div className="grid grid-cols-2 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-elevated)] p-1">
            <button
              type="button"
              onClick={() => {
                setTab("qr");
                setError(null);
              }}
              className={cn(
                "flex items-center justify-center gap-2 rounded-lg py-1.5 text-xs font-medium transition",
                tab === "qr"
                  ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                  : "text-[var(--text-secondary)] hover:text-[var(--text-primary)]",
              )}
            >
              <QrCode className="h-3.5 w-3.5" />
              手机扫码登录
            </button>
            <button
              type="button"
              onClick={() => {
                resetQrState();
                setTab("cookie");
                setError(null);
              }}
              className={cn(
                "flex items-center justify-center gap-2 rounded-lg py-1.5 text-xs font-medium transition",
                tab === "cookie"
                  ? "bg-[var(--bg-surface)] text-[var(--text-primary)] shadow-xs"
                  : "text-[var(--text-secondary)] hover:text-[var(--text-primary)]",
              )}
            >
              <Cookie className="h-3.5 w-3.5" />
              Cookie 应急导入
            </button>
          </div>
        </div>

        {/* 公共配置区：账号别名与区域 */}
        <div className="space-y-4 px-6 pt-4 pb-6">
          <div className="grid gap-3 sm:grid-cols-2">
            <div>
              <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                账号别名（Account ID）
              </label>
              <input
                type="text"
                value={accountId}
                disabled={qrModal.lockAccount || Boolean(sessionId && qrStatus === "waiting")}
                onChange={(e) => setAccountId(e.target.value)}
                placeholder="例如 work / personal"
                className="font-mono-num h-9 w-full rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-canvas)] px-3 text-sm text-[var(--text-primary)] outline-none transition focus:border-[var(--border-focus)] disabled:opacity-60"
              />
              {!qrModal.lockAccount && !sessionId && (
                <div className="mt-1.5 flex flex-wrap gap-1">
                  {QUICK_ALIASES.map((alias) => (
                    <button
                      key={alias}
                      type="button"
                      onClick={() => {
                        setAccountId(alias);
                        if (alias === "intl") setRegion("lark");
                      }}
                      className={cn(
                        "font-mono-num rounded px-1.5 py-0.5 text-[10.5px] transition",
                        accountId === alias
                          ? "bg-[var(--accent-soft)] text-[var(--accent)]"
                          : "bg-[var(--bg-elevated)] text-[var(--text-muted)] hover:text-[var(--text-primary)]",
                      )}
                    >
                      {alias}
                    </button>
                  ))}
                </div>
              )}
            </div>

            <div>
              <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                服务区域（双区隔离）
              </label>
              <div className="grid grid-cols-2 gap-2">
                <button
                  type="button"
                  disabled={qrModal.lockAccount || Boolean(sessionId && qrStatus === "waiting")}
                  onClick={() => setRegion("feishu")}
                  className={cn(
                    "flex h-9 items-center justify-center gap-1.5 rounded-lg border text-xs font-medium transition disabled:opacity-60",
                    region === "feishu"
                      ? "border-sky-500/45 bg-sky-500/12 text-sky-600 dark:text-sky-300"
                      : "border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[var(--text-secondary)] hover:border-[var(--border-strong)]",
                  )}
                >
                  <Globe2 className="h-3.5 w-3.5" />
                  飞书国内
                </button>
                <button
                  type="button"
                  disabled={qrModal.lockAccount || Boolean(sessionId && qrStatus === "waiting")}
                  onClick={() => setRegion("lark")}
                  className={cn(
                    "flex h-9 items-center justify-center gap-1.5 rounded-lg border text-xs font-medium transition disabled:opacity-60",
                    region === "lark"
                      ? "border-indigo-500/45 bg-indigo-500/12 text-indigo-600 dark:text-indigo-300"
                      : "border-[var(--border-hairline)] bg-[var(--bg-canvas)] text-[var(--text-secondary)] hover:border-[var(--border-strong)]",
                  )}
                >
                  <Globe2 className="h-3.5 w-3.5" />
                  Lark 国际
                </button>
              </div>
              <p className="mt-1.5 text-[11px] text-[var(--text-muted)]">
                {region === "feishu" ? "域名：feishu.cn" : "域名：larksuite.com"}
              </p>
            </div>
          </div>

          {error && (
            <div className="flex items-start gap-2 rounded-xl border border-[var(--status-danger)]/25 bg-[var(--status-danger-soft)] px-3.5 py-2.5 text-xs text-[var(--status-danger)]">
              <ShieldAlert className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
          )}

          {tab === "qr" ? (
            <div className="rounded-2xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-5">
              {!qrSvg && !starting && (
                <div className="flex flex-col items-center py-6 text-center">
                  <div className="flex h-14 w-14 items-center justify-center rounded-2xl border border-[var(--border-hairline)] bg-[var(--bg-surface)] text-[var(--accent)] shadow-xs">
                    <Smartphone className="h-6 w-6" />
                  </div>
                  <p className="mt-3.5 text-sm font-medium text-[var(--text-primary)]">
                    准备好后生成登录二维码
                  </p>
                  <p className="mt-1 max-w-xs text-xs leading-relaxed text-[var(--text-muted)]">
                    远端服务端会向 {region === "feishu" ? "飞书国内" : "Lark 国际"} 发起一次性扫码会话，手机扫码确认后立即建立长连接。
                  </p>
                  <button
                    type="button"
                    onClick={() => void startQrFlow(accountId, region)}
                    className="mt-5 inline-flex h-10 items-center gap-2 rounded-xl bg-[var(--accent)] px-5 text-sm font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
                  >
                    <QrCode className="h-4 w-4" />
                    生成扫码二维码
                  </button>
                </div>
              )}

              {starting && (
                <div className="flex flex-col items-center py-12 text-center">
                  <Loader2 className="h-7 w-7 animate-spin text-[var(--accent)]" />
                  <p className="mt-3 text-xs text-[var(--text-secondary)]">
                    正在向 {region === "feishu" ? "feishu.cn" : "larksuite.com"} 申请二维码会话...
                  </p>
                </div>
              )}

              {qrSvg && !starting && (
                <div className="flex flex-col items-center">
                  <div className="relative">
                    {/* 高对比度纯白扫码容器，暗色模式下也能极速识别 */}
                    <div
                      className={cn(
                        "h-[224px] w-[224px] overflow-hidden rounded-2xl bg-white p-3.5 shadow-md ring-1 ring-black/10 transition",
                        (qrStatus === "scanned" ||
                          qrStatus === "expired" ||
                          qrStatus === "canceled" ||
                          qrStatus === "confirmed") &&
                          "opacity-20 blur-[2px]",
                      )}
                      dangerouslySetInnerHTML={{ __html: qrSvg }}
                    />

                    {qrStatus === "scanned" && (
                      <div className="animate-fade-in absolute inset-0 flex flex-col items-center justify-center rounded-2xl bg-[var(--bg-surface)]/80 px-4 text-center backdrop-blur-[2px]">
                        <div className="flex h-12 w-12 items-center justify-center rounded-full bg-[var(--status-ok-soft)] text-[var(--status-ok)]">
                          <Smartphone className="h-6 w-6" />
                        </div>
                        <p className="mt-2.5 text-sm font-semibold text-[var(--text-primary)]">
                          已扫描二维码
                        </p>
                        <p className="mt-1 text-xs text-[var(--text-secondary)]">
                          请在手机飞书上点击「确认登录」
                        </p>
                      </div>
                    )}

                    {qrStatus === "confirmed" && (
                      <div className="animate-modal-in absolute inset-0 flex flex-col items-center justify-center rounded-2xl bg-[var(--bg-surface)]/92 px-4 text-center">
                        <CheckCircle2 className="h-12 w-12 text-[var(--status-ok)]" />
                        <p className="mt-2.5 text-sm font-semibold text-[var(--text-primary)]">
                          登录成功，长连接已激活
                        </p>
                        {confirmedAccount && (
                          <p className="font-mono-num mt-1 text-xs text-[var(--text-secondary)]">
                            {confirmedAccount.user_name || confirmedAccount.account_id}
                            {confirmedAccount.user_id ? ` · ${confirmedAccount.user_id}` : ""}
                          </p>
                        )}
                      </div>
                    )}

                    {(qrStatus === "expired" || qrStatus === "canceled") && (
                      <div className="animate-fade-in absolute inset-0 flex flex-col items-center justify-center rounded-2xl bg-[var(--bg-surface)]/88 px-4 text-center">
                        <p className="text-sm font-semibold text-[var(--text-primary)]">
                          {qrStatus === "expired" ? "二维码已过期" : "登录已取消"}
                        </p>
                        <p className="mt-1 text-xs text-[var(--text-muted)]">
                          {qrMessage || "点击下方按钮重新生成二维码"}
                        </p>
                        <button
                          type="button"
                          onClick={() => void startQrFlow(accountId, region)}
                          className="mt-3.5 inline-flex items-center gap-1.5 rounded-lg bg-[var(--accent)] px-3.5 py-1.5 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)]"
                        >
                          <RefreshCw className="h-3.5 w-3.5" />
                          刷新二维码
                        </button>
                      </div>
                    )}
                  </div>

                  {/* 底部状态栏与倒计时进度条 */}
                  <div className="mt-4 w-full max-w-[260px]">
                    {qrStatus === "confirmed" ? (
                      <button
                        type="button"
                        onClick={closeQrModal}
                        className="h-9 w-full rounded-xl bg-[var(--status-ok)] text-xs font-medium text-white transition hover:opacity-90"
                      >
                        完成并返回控制台
                      </button>
                    ) : (
                      <>
                        <div className="flex items-center justify-between text-xs text-[var(--text-secondary)]">
                          <span className="inline-flex items-center gap-1.5">
                            <Loader2 className="h-3.5 w-3.5 animate-spin text-[var(--accent)]" />
                            {qrStatus === "scanned" ? "等待手机端确认..." : "等待手机扫码..."}
                          </span>
                          <span className="font-mono-num text-[var(--text-muted)]">
                            {remainingSec}s
                          </span>
                        </div>
                        <div className="mt-2 h-1 w-full overflow-hidden rounded-full bg-[var(--bg-elevated)]">
                          <div
                            className="h-full rounded-full bg-[var(--accent)] transition-all duration-1000"
                            style={{ width: `${progressRatio * 100}%` }}
                          />
                        </div>
                        <div className="mt-3 flex items-center justify-center gap-4 text-[11px] text-[var(--text-muted)]">
                          <button
                            type="button"
                            onClick={() => void startQrFlow(accountId, region)}
                            className="inline-flex items-center gap-1 transition hover:text-[var(--text-primary)]"
                          >
                            <RefreshCw className="h-3 w-3" />
                            重新生成
                          </button>
                          <button
                            type="button"
                            onClick={resetQrState}
                            className="transition hover:text-[var(--text-primary)]"
                          >
                            修改别名/区域
                          </button>
                        </div>
                      </>
                    )}
                  </div>
                </div>
              )}
            </div>
          ) : (
            <form onSubmit={handleCookieSubmit} className="space-y-3">
              <div>
                <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                  浏览器 Cookie 字符串
                </label>
                <textarea
                  rows={5}
                  value={cookieText}
                  onChange={(e) => setCookieText(e.target.value)}
                  placeholder="从飞书 / Lark 网页版 DevTools 复制包含 session、passport_web_did 等字段的完整 Cookie..."
                  className="font-mono-num w-full resize-none rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-canvas)] p-3 text-xs leading-relaxed text-[var(--text-primary)] outline-none transition placeholder:font-sans placeholder:text-[var(--text-faint)] focus:border-[var(--border-focus)]"
                />
              </div>
              <div className="flex items-center justify-end gap-2">
                <button
                  type="button"
                  onClick={closeQrModal}
                  className="h-9 rounded-lg border border-[var(--border-hairline)] px-3.5 text-xs font-medium text-[var(--text-secondary)] transition hover:bg-[var(--bg-hover)]"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={importingCookie || !cookieText.trim() || !accountId.trim()}
                  className="inline-flex h-9 items-center gap-1.5 rounded-lg bg-[var(--accent)] px-4 text-xs font-medium text-[var(--accent-fg)] transition hover:bg-[var(--accent-hover)] disabled:cursor-not-allowed disabled:opacity-50"
                >
                  {importingCookie && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                  {importingCookie ? "导入验证中..." : "导入并激活账号"}
                </button>
              </div>
            </form>
          )}
        </div>
      </div>
    </div>
  );
}
