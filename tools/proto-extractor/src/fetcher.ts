import { readdir, readFile, stat } from "node:fs/promises";
import path from "node:path";
import type { FetchChunkResult, LiveFetchReport } from "./types.ts";
import type { SourceUnit } from "./ast-extractor.ts";

export type Region = "feishu" | "lark";

export const REGION_MESSENGER_URLS: Record<Region, string> = {
  feishu: "https://www.feishu.cn/messenger/",
  lark: "https://www.larksuite.com/messenger/",
};

export interface FetchLiveOptions {
  url?: string;
  region?: Region;
  cookie?: string;
  userAgent?: string;
  timeoutMs?: number;
  maxChunks?: number;
  maxConcurrency?: number;
  /** 可选：用于单元测试的自定义 fetch 实现 */
  fetchImpl?: typeof globalThis.fetch;
}

const DEFAULT_USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";

const JS_EXTENSIONS = new Set([".js", ".mjs", ".cjs"]);

/**
 * 从单个文件或目录递归收集本地 JS 源码文件。
 */
export async function loadLocalJsSources(inputPath: string): Promise<SourceUnit[]> {
  const resolved = path.resolve(inputPath);
  const info = await stat(resolved);

  if (info.isFile()) {
    const code = await readFile(resolved, "utf8");
    return [{ sourceName: path.basename(resolved), code }];
  }

  if (!info.isDirectory()) {
    throw new Error(`输入路径既不是文件也不是目录：${resolved}`);
  }

  const files: string[] = [];
  async function walkDir(dir: string): Promise<void> {
    const entries = await readdir(dir, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (entry.name === "node_modules" || entry.name.startsWith(".")) continue;
      const fullPath = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        await walkDir(fullPath);
      } else if (entry.isFile() && JS_EXTENSIONS.has(path.extname(entry.name).toLowerCase())) {
        files.push(fullPath);
      }
    }
  }

  await walkDir(resolved);
  const units: SourceUnit[] = [];
  for (const filePath of files) {
    const code = await readFile(filePath, "utf8");
    units.push({
      sourceName: path.relative(resolved, filePath).replaceAll("\\", "/"),
      code,
    });
  }
  return units;
}

/**
 * 从 HTML 页面中提取 script 标签与预加载 JS 分片 URL。
 */
export function discoverScriptUrlsFromHtml(html: string, baseUrl: string): string[] {
  const found = new Set<string>();
  const patterns = [
    /<script\b[^>]*\bsrc=["']([^"']+)["'][^>]*>/gi,
    /<link\b[^>]*\brel=["'](?:preload|modulepreload)["'][^>]*\bhref=["']([^"']+\.(?:m?js)(?:\?[^"']*)?)["'][^>]*>/gi,
    /<link\b[^>]*\bhref=["']([^"']+\.(?:m?js)(?:\?[^"']*)?)["'][^>]*\brel=["'](?:preload|modulepreload)["'][^>]*>/gi,
  ];

  for (const re of patterns) {
    for (const match of html.matchAll(re)) {
      const raw = match[1]?.trim();
      if (!raw || raw.startsWith("data:") || raw.startsWith("javascript:")) continue;
      try {
        const resolved = new URL(raw, baseUrl).toString();
        found.add(resolved);
      } catch {
        // 跳过格式非法的 URL
      }
    }
  }

  return [...found];
}

/**
 * 从入口 JS Bundle 中发现引用的二级 Webpack/Rollup 动态分片 URL。
 */
export function discoverChunkUrlsFromJs(jsCode: string, scriptUrl: string): string[] {
  const found = new Set<string>();
  const baseDir = scriptUrl.slice(0, scriptUrl.lastIndexOf("/") + 1);

  // 直接写死的绝对路径 CDN 分片 URL
  for (const m of jsCode.matchAll(/["'](https?:\/\/[^"'\s]+?(?:chunk|proto|im|messenger|sdk)[^"'\s]*?\.js(?:\?[^"'\s]*)?)["']/gi)) {
    const candidate = m[1];
    if (candidate) found.add(candidate);
  }

  // Webpack 分片哈希映射模式：({ 12: "a1b2c3d4", "im-proto": "e5f6a7b8" })[e] + ".chunk.js"
  const webpackMapRe = /\{([^{}]{6,8000})\}\s*\)?\s*\[[^\]]+\]\s*\+\s*["']([^"']*\.js)["']/g;
  for (const m of jsCode.matchAll(webpackMapRe)) {
    const mapBody = m[1];
    const suffix = m[2];
    if (!mapBody || !suffix) continue;
    for (const pair of mapBody.matchAll(/(?:["']([^"']+)["']|(\d+))\s*:\s*["']([a-f0-9]{6,32})["']/gi)) {
      const chunkId = pair[1] ?? pair[2];
      const hash = pair[3];
      if (!chunkId || !hash) continue;
      const candidate = `${baseDir}${chunkId}.${hash}${suffix}`;
      try {
        found.add(new URL(candidate, scriptUrl).toString());
      } catch {
        // 忽略非法 URL
      }
    }
  }

  return [...found];
}

function isAuthRedirectUrl(entryUrl: string, finalUrl: string): boolean {
  if (entryUrl === finalUrl) return false;
  try {
    const target = new URL(finalUrl);
    return (
      target.hostname.startsWith("accounts.") ||
      target.pathname.includes("/accounts/page/login") ||
      target.pathname.includes("/passport/")
    );
  } catch {
    return false;
  }
}

async function fetchWithTimeout(
  fetchImpl: typeof globalThis.fetch,
  url: string,
  headers: Record<string, string>,
  timeoutMs: number,
): Promise<Response> {
  return fetchImpl(url, {
    method: "GET",
    redirect: "follow",
    headers,
    signal: AbortSignal.timeout(timeoutMs),
  });
}

/**
 * 抓取飞书 / Lark Web 消息页 HTML 并发现、下载关联的 JS 分片。
 * 遇到网络失败或未登录跳转时平滑降级并记录告警。
 */
export async function fetchLiveWebChunks(options: FetchLiveOptions = {}): Promise<LiveFetchReport> {
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const entryUrl = options.url ?? REGION_MESSENGER_URLS[options.region ?? "feishu"];
  const timeoutMs = options.timeoutMs ?? 15_000;
  const maxChunks = options.maxChunks ?? 40;
  const maxConcurrency = Math.max(1, Math.min(options.maxConcurrency ?? 6, 16));

  const headers: Record<string, string> = {
    "user-agent": options.userAgent ?? DEFAULT_USER_AGENT,
    accept: "text/html,application/javascript,*/*;q=0.8",
  };
  if (options.cookie) {
    headers.cookie = options.cookie;
  }

  const warnings: string[] = [];
  const discovered = new Set<string>();
  const downloadedChunks: FetchChunkResult[] = [];
  let finalUrl = entryUrl;
  let authRedirectDetected = false;

  try {
    const res = await fetchWithTimeout(fetchImpl, entryUrl, headers, timeoutMs);
    finalUrl = res.url || entryUrl;
    if (!res.ok) {
      warnings.push(`入口页面 ${entryUrl} 返回异常状态码 HTTP ${res.status}`);
      return {
        entryUrl,
        finalUrl,
        authRedirectDetected: false,
        discoveredScripts: [],
        downloadedChunks: [],
        warnings,
      };
    }

    const html = await res.text();
    authRedirectDetected = isAuthRedirectUrl(entryUrl, finalUrl);
    if (authRedirectDetected) {
      warnings.push(
        `入口 URL 已重定向至登录页（${finalUrl}）；未登录请求仅包含 passport 资源，请传入 --cookie 或使用 --input <本地分片目录> 扫描已登录的客户端分片。`,
      );
    }

    const initialScripts = discoverScriptUrlsFromHtml(html, finalUrl);
    for (const s of initialScripts) discovered.add(s);

    // 广度优先下载队列（包含初始脚本与动态发现的二级分片，受 maxChunks 上限约束）
    const queue: string[] = [...discovered];
    const attempted = new Set<string>();

    const downloadOne = async (scriptUrl: string): Promise<void> => {
      if (attempted.has(scriptUrl) || downloadedChunks.length >= maxChunks) return;
      attempted.add(scriptUrl);

      try {
        const scriptRes = await fetchWithTimeout(fetchImpl, scriptUrl, headers, timeoutMs);
        if (!scriptRes.ok) {
          warnings.push(`跳过 ${scriptUrl}：HTTP ${scriptRes.status}`);
          return;
        }
        const content = await scriptRes.text();
        downloadedChunks.push({
          url: scriptUrl,
          content,
          bytes: Buffer.byteLength(content, "utf8"),
        });

        // 从当前分片中继续发现二级分片
        const subChunks = discoverChunkUrlsFromJs(content, scriptUrl);
        for (const sub of subChunks) {
          if (!discovered.has(sub)) {
            discovered.add(sub);
            queue.push(sub);
          }
        }
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        warnings.push(`下载 ${scriptUrl} 失败：${msg}`);
      }
    };

    while (queue.length > 0 && downloadedChunks.length < maxChunks) {
      const remainingBudget = maxChunks - downloadedChunks.length;
      const batch = queue.splice(0, Math.min(maxConcurrency, remainingBudget));
      await Promise.all(batch.map((url) => downloadOne(url)));
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    warnings.push(`抓取入口页面 ${entryUrl} 失败：${msg}`);
  }

  return {
    entryUrl,
    finalUrl,
    authRedirectDetected,
    discoveredScripts: [...discovered],
    downloadedChunks,
    warnings,
  };
}
