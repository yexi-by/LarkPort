import { newId } from "@/lib/id";
import type {
  AccountSummary,
  AccountsResponse,
  ApiErrorPayload,
  ChatDetail,
  ChatListResponse,
  ContactsResponse,
  CreateP2pResponse,
  EventReplayResponse,
  HealthResponse,
  HistoryResponse,
  HistorySource,
  MediaUploadResponse,
  QrLoginPollResponse,
  QrLoginStartResponse,
  RawRpcResponse,
  Region,
  SearchResponse,
  SearchScope,
  SendMessageRequest,
  SendMessageResponse,
  StatusResponse,
  UpdateUserAliasResponse,
  UserProfileResponse,
  WebSessionResponse,
} from "@/types/api";

export class ApiClientError extends Error {
  status: number;
  code: string;
  retryable: boolean;
  details?: unknown;

  constructor(
    status: number,
    code: string,
    message: string,
    retryable = false,
    details?: unknown,
  ) {
    super(message);
    this.name = "ApiClientError";
    this.status = status;
    this.code = code;
    this.retryable = retryable;
    this.details = details;
  }
}

type UnauthorizedHandler = () => void;
let onUnauthorized: UnauthorizedHandler | null = null;

export function setUnauthorizedHandler(handler: UnauthorizedHandler | null) {
  onUnauthorized = handler;
}

async function request<T>(
  path: string,
  options: RequestInit & { skipUnauthorizedHook?: boolean } = {},
): Promise<T> {
  const { skipUnauthorizedHook, headers, ...rest } = options;
  const finalHeaders = new Headers(headers);
  if (
    rest.body &&
    !(rest.body instanceof FormData) &&
    !finalHeaders.has("Content-Type")
  ) {
    finalHeaders.set("Content-Type", "application/json");
  }

  const response = await fetch(path, {
    credentials: "same-origin",
    ...rest,
    headers: finalHeaders,
  });

  if (response.status === 401 && !skipUnauthorizedHook && onUnauthorized) {
    onUnauthorized();
  }

  const contentType = response.headers.get("Content-Type") ?? "";
  const isJson = contentType.includes("application/json");

  if (!response.ok) {
    if (isJson) {
      try {
        const errBody = (await response.json()) as ApiErrorPayload;
        if (errBody?.error) {
          throw new ApiClientError(
            response.status,
            errBody.error.code,
            errBody.error.message,
            errBody.error.retryable,
            errBody.error.details,
          );
        }
      } catch (err) {
        if (err instanceof ApiClientError) throw err;
      }
    }
    const text = await response.text().catch(() => "");
    throw new ApiClientError(
      response.status,
      "HTTP_ERROR",
      text || `请求失败（HTTP ${response.status}）`,
    );
  }

  if (response.status === 204) {
    return undefined as T;
  }
  return (await response.json()) as T;
}

function buildQuery(params: Record<string, string | number | boolean | undefined | null>) {
  const search = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") {
      search.set(k, String(v));
    }
  }
  const qs = search.toString();
  return qs ? `?${qs}` : "";
}

export const api = {
  health: () => request<HealthResponse>("/api/v1/health", { skipUnauthorizedHook: true }),

  getSession: () =>
    request<WebSessionResponse>("/api/v1/web/session", { skipUnauthorizedHook: true }),

  loginSession: (token: string) =>
    request<WebSessionResponse>("/api/v1/web/session", {
      method: "POST",
      body: JSON.stringify({ token }),
      skipUnauthorizedHook: true,
    }),

  logoutSession: () =>
    request<{ ok: boolean }>("/api/v1/web/session", {
      method: "DELETE",
      skipUnauthorizedHook: true,
    }),

  getStatus: () => request<StatusResponse>("/api/v1/status"),

  listAccounts: () => request<AccountsResponse>("/api/v1/accounts"),

  startQrLogin: (accountId: string, region: Region) =>
    request<QrLoginStartResponse>(
      `/api/v1/accounts/${encodeURIComponent(accountId)}/qr-login/start`,
      {
        method: "POST",
        body: JSON.stringify({ region }),
      },
    ),

  pollQrLogin: (
    accountId: string,
    sessionId: string,
    waitSec = 15,
    signal?: AbortSignal,
  ) =>
    request<QrLoginPollResponse>(
      `/api/v1/accounts/${encodeURIComponent(accountId)}/qr-login/${encodeURIComponent(sessionId)}${buildQuery({ wait_sec: waitSec })}`,
      { signal },
    ),

  importCookie: (accountId: string, region: Region, cookie: string) =>
    request<AccountSummary>(
      `/api/v1/accounts/${encodeURIComponent(accountId)}/cookie-import`,
      {
        method: "POST",
        body: JSON.stringify({ region, cookie }),
      },
    ),

  reconnectAccount: (accountId: string) =>
    request<{ ok: boolean }>(
      `/api/v1/accounts/${encodeURIComponent(accountId)}/reconnect`,
      { method: "POST" },
    ),

  deleteAccount: (accountId: string, purgeData: boolean) =>
    request<{ ok: boolean }>(
      `/api/v1/accounts/${encodeURIComponent(accountId)}${buildQuery({ purge_data: purgeData })}`,
      { method: "DELETE" },
    ),

  replayEvents: (params: {
    account?: string;
    chat_id?: string;
    limit?: number;
    since_seq?: number;
  }) =>
    request<EventReplayResponse>(
      `/api/v1/events/replay${buildQuery({ ...params, format: "json" })}`,
    ),

  listChats: (params: {
    account?: string;
    query?: string;
    limit?: number;
    refresh?: boolean;
  }) => request<ChatListResponse>(`/api/v1/chats${buildQuery(params)}`),

  getChat: (chatId: string, account?: string) =>
    request<ChatDetail>(
      `/api/v1/chats/${encodeURIComponent(chatId)}${buildQuery({ account })}`,
    ),

  getChatMessages: (
    chatId: string,
    params: {
      account?: string;
      limit?: number;
      before_position?: number;
      source?: HistorySource;
    },
  ) =>
    request<HistoryResponse>(
      `/api/v1/chats/${encodeURIComponent(chatId)}/messages${buildQuery(params)}`,
    ),

  sendMessage: (payload: SendMessageRequest) =>
    request<SendMessageResponse>("/api/v1/messages/send", {
      method: "POST",
      headers: {
        "Idempotency-Key": newId(),
      },
      body: JSON.stringify(payload),
    }),

  recallMessage: (msgId: string, accountId: string) =>
    request<{ ok: boolean }>(
      `/api/v1/messages/${encodeURIComponent(msgId)}/recall`,
      {
        method: "POST",
        body: JSON.stringify({ account_id: accountId }),
      },
    ),

  addReaction: (msgId: string, accountId: string, reaction: string) =>
    request<{ ok: boolean }>(
      `/api/v1/messages/${encodeURIComponent(msgId)}/reactions`,
      {
        method: "POST",
        body: JSON.stringify({ account_id: accountId, reaction }),
      },
    ),

  uploadMedia: (accountId: string, kind: "image" | "file", file: File) => {
    const form = new FormData();
    form.append("account_id", accountId);
    form.append("kind", kind);
    form.append("filename", file.name);
    form.append("file", file);
    return request<MediaUploadResponse>("/api/v1/media/upload", {
      method: "POST",
      body: form,
    });
  },

  listContacts: (params: { account?: string; limit?: number }) =>
    request<ContactsResponse>(`/api/v1/contacts${buildQuery(params)}`),

  getUserProfile: (userId: string, account?: string) =>
    request<UserProfileResponse>(
      `/api/v1/users/${encodeURIComponent(userId)}/profile${buildQuery({ account })}`,
    ),

  setUserAlias: (
    userId: string,
    payload: {
      account_id: string;
      alias: string;
      memo_text?: string;
      contact_token?: string;
    },
  ) =>
    request<UpdateUserAliasResponse>(
      `/api/v1/users/${encodeURIComponent(userId)}/alias`,
      {
        method: "PUT",
        body: JSON.stringify(payload),
      },
    ),

  search: (params: {
    account?: string;
    q: string;
    scope?: SearchScope;
    limit?: number;
  }) => request<SearchResponse>(`/api/v1/search${buildQuery(params)}`),

  createP2p: (accountId: string, userId: string) =>
    request<CreateP2pResponse>("/api/v1/chats/p2p", {
      method: "POST",
      body: JSON.stringify({ account_id: accountId, user_id: userId }),
    }),

  rawRpc: (accountId: string, command: string, payload: unknown) =>
    request<RawRpcResponse>("/api/v1/raw/rpc", {
      method: "POST",
      body: JSON.stringify({ account_id: accountId, command, payload }),
    }),

  mediaDownloadUrl: (params: {
    accountId: string;
    chatId: string;
    msgId: string;
    mediaKey: string;
    inline?: boolean;
  }) =>
    `/api/v1/media/download${buildQuery({
      account_id: params.accountId,
      chat_id: params.chatId,
      msg_id: params.msgId,
      media_key: params.mediaKey,
      inline: params.inline ? "true" : undefined,
    })}`,
};
