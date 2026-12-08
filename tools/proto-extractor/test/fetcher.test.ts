import { describe, it } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import {
  discoverChunkUrlsFromJs,
  discoverScriptUrlsFromHtml,
  fetchLiveWebChunks,
} from "../src/fetcher.ts";
import { extractFromSources } from "../src/ast-extractor.ts";

describe("fetcher", () => {
  it("discovers script and preload JS URLs from HTML", () => {
    const html = `
      <html>
        <head>
          <link rel="preload" as="script" href="/static/vendor.a1b2c3.js" />
          <link rel="modulepreload" href="https://cdn.example.test/im/main.js" />
        </head>
        <body>
          <script src="./chunks/entry.js"></script>
          <script src="data:text/javascript,console.log(1)"></script>
        </body>
      </html>
    `;
    const urls = discoverScriptUrlsFromHtml(html, "https://app.example.test/messenger/");
    assert.deepEqual(urls, [
      "https://app.example.test/messenger/chunks/entry.js",
      "https://app.example.test/static/vendor.a1b2c3.js",
      "https://cdn.example.test/im/main.js",
    ]);
  });

  it("discovers webpack dynamic chunk hash maps from JS bundles", () => {
    const js = `
      __webpack_require__.u = (e) => ({ 12: "deadbeef", "im-proto": "1234abcd" })[e] + ".chunk.js";
      const extra = "https://cdn.example.test/assets/sdk-proto.chunk.js";
    `;
    const chunks = discoverChunkUrlsFromJs(js, "https://cdn.example.test/static/entry.js");
    assert.ok(chunks.includes("https://cdn.example.test/assets/sdk-proto.chunk.js"));
    assert.ok(chunks.includes("https://cdn.example.test/static/12.deadbeef.chunk.js"));
    assert.ok(chunks.includes("https://cdn.example.test/static/im-proto.1234abcd.chunk.js"));
  });

  it("crawls HTML + entry JS + dynamic chunk from a local HTTP server and extracts schemas", async () => {
    const server = http.createServer((req, res) => {
      if (req.url === "/messenger/") {
        res.writeHead(200, { "content-type": "text/html" });
        res.end(`<!doctype html><script src="/static/entry.js"></script>`);
        return;
      }
      if (req.url === "/static/entry.js") {
        res.writeHead(200, { "content-type": "application/javascript" });
        res.end(`const map = (e) => ({ "proto": "aa11bb22" })[e] + ".chunk.js";`);
        return;
      }
      if (req.url === "/static/proto.aa11bb22.chunk.js") {
        res.writeHead(200, { "content-type": "application/javascript" });
        res.end(`
          export const Command = { PUT_MESSAGE: 5, PUSH_MESSAGES: 6, PUSH_SID: 6000 };
        `);
        return;
      }
      res.writeHead(404);
      res.end("not found");
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    try {
      const addr = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${addr.port}/messenger/`;

      const fetchReport = await fetchLiveWebChunks({ url: baseUrl, timeoutMs: 5000 });
      assert.equal(fetchReport.authRedirectDetected, false);
      assert.equal(fetchReport.warnings.length, 0);
      assert.equal(fetchReport.downloadedChunks.length, 2);

      const extracted = extractFromSources(
        fetchReport.downloadedChunks.map((c) => ({ sourceName: c.url, code: c.content })),
      );
      assert.equal(extracted.commands.length, 3);
      assert.equal(extracted.commands.find((c) => c.cmd === 6000)?.normalizedName, "PushSid");
    } finally {
      await new Promise<void>((resolve, reject) => server.close((e) => (e ? reject(e) : resolve())));
    }
  });

  it("detects login redirect and handles unreachable endpoints gracefully", async () => {
    const mockFetch: typeof globalThis.fetch = async (input) => {
      const url = typeof input === "string" ? input : input.toString();
      if (url.includes("feishu.cn/messenger")) {
        const res = new Response("<html><script src='/login.js'></script></html>", { status: 200 });
        Object.defineProperty(res, "url", {
          value: "https://accounts.feishu.cn/accounts/page/login?app_id=1",
        });
        return res;
      }
      throw new Error("simulated offline CDN");
    };

    const report = await fetchLiveWebChunks({
      url: "https://www.feishu.cn/messenger/",
      fetchImpl: mockFetch,
    });
    assert.equal(report.authRedirectDetected, true);
    assert.ok(report.warnings.some((w) => w.includes("redirected to login page")));
    assert.ok(report.warnings.some((w) => w.includes("simulated offline CDN")));
  });
});
