import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import {
  extractFromSources,
  normalizeCommandName,
  toSnakeCase,
} from "../src/ast-extractor.ts";
import {
  buildNormalizedCmdMap,
  renderNormalizedProtoFiles,
} from "../src/proto-normalizer.ts";
import { compileProtoSources } from "../src/descriptor-compiler.ts";

const FIXTURES_DIR = path.join(import.meta.dirname, "fixtures");

describe("ast-extractor（AST 协议抽取）", () => {
  it("能够准确规范化标识符与命令名称", () => {
    assert.equal(toSnakeCase("chatId"), "chat_id");
    assert.equal(toSnakeCase("messagesAtMe"), "messages_at_me");
    assert.equal(toSnakeCase("HTTPSProxyURL"), "https_proxy_url");
    assert.equal(toSnakeCase("PUT_MESSAGE"), "put_message");

    assert.equal(normalizeCommandName("PUT_MESSAGE"), "PutMessage");
    assert.equal(normalizeCommandName("PUSH_BATCH_COPY_MESSAGES"), "PushBatchCopyMessages");
    assert.equal(normalizeCommandName("PullFeedCards"), "PullFeedCards");
  });

  it("能够抽取 protobufjs JSON 反射树、TS 反向映射 Command 枚举及 RPC 分发表", async () => {
    const code = await readFile(path.join(FIXTURES_DIR, "sample-protobufjs-bundle.js"), "utf8");
    const report = extractFromSources([{ sourceName: "sample-protobufjs-bundle.js", code }]);

    assert.equal(report.filesScanned, 1);
    assert.equal(report.parseWarnings.length, 0);
    assert.equal(report.stats.jsonReflectionMessages, 2);
    assert.equal(report.stats.enumsExtracted, 1);

    const pkg = report.packages.get("larkport.im.v1");
    assert.ok(pkg, "应包含 larkport.im.v1 包");

    const draftReq = pkg.messages.find((m) => m.name === "PutDraftRequest");
    assert.ok(draftReq, "应包含 PutDraftRequest 消息");
    assert.equal(draftReq.fields.length, 6);
    assert.deepEqual(
      draftReq.fields.map((f) => [f.name, f.number, f.rule, f.type, f.keyType]),
      [
        ["chat_id", 1, "optional", "string", undefined],
        ["content_text", 2, "optional", "string", undefined],
        ["attachment_keys", 3, "repeated", "string", undefined],
        ["metadata", 4, "map", "string", "string"],
        ["status", 5, "optional", "DraftStatus", undefined],
        ["reply_target_id", 6, "optional", "string", undefined],
      ],
    );
    assert.equal(draftReq.fields[5]?.proto3Optional, true);

    // 校验抽取的 Command 条目与 RPC 绑定解析结果
    const putMsg = report.commands.find((c) => c.cmd === 5);
    assert.equal(putMsg?.normalizedName, "PutMessage");

    const pushSid = report.commands.find((c) => c.cmd === 6000);
    assert.equal(pushSid?.normalizedName, "PushSid");
    assert.equal(pushSid?.requestType, "PushSidRequest");
    assert.equal(pushSid?.responseType, null);

    const putDraft = report.commands.find((c) => c.cmd === 7001);
    assert.equal(putDraft?.normalizedName, "PutDraft");
    assert.equal(putDraft?.requestType, "PutDraftRequest");
    assert.equal(putDraft?.responseType, "PutDraftResponse");
  });

  it("能够抽取静态 protobufjs Reader/Writer 解码器（含 map、repeated 消息与 registerCommand）", async () => {
    const code = await readFile(path.join(FIXTURES_DIR, "sample-static-proto-bundle.js"), "utf8");
    const report = extractFromSources([{ sourceName: "sample-static-proto-bundle.js", code }]);

    assert.equal(report.parseWarnings.length, 0);
    assert.equal(report.stats.staticCodecMessages, 3);

    const pkg = report.packages.get("larkport.im.v1");
    assert.ok(pkg);

    const pinItem = pkg.messages.find((m) => m.name === "PinItem");
    assert.ok(pinItem);
    assert.deepEqual(
      pinItem.fields.map((f) => [f.name, f.number, f.rule, f.type, f.keyType]),
      [
        ["message_id", 1, "optional", "string", undefined],
        ["operator_id", 2, "optional", "string", undefined],
        ["pin_time_ms", 3, "optional", "int64", undefined],
        ["labels", 4, "map", "string", "string"],
        ["tags", 5, "repeated", "string", undefined],
      ],
    );

    const resMsg = pkg.messages.find((m) => m.name === "PullPinnedMessagesResponse");
    assert.ok(resMsg);
    assert.deepEqual(resMsg.fields[0], {
      name: "items",
      number: 1,
      type: "PinItem",
      rule: "repeated",
    });

    const pullPins = report.commands.find((c) => c.cmd === 7002);
    assert.equal(pullPins?.normalizedName, "PullPinnedMessages");
    assert.equal(pullPins?.requestType, "PullPinnedMessagesRequest");
    assert.equal(pullPins?.responseType, "PullPinnedMessagesResponse");
  });

  it("能够将抽取的 JS Schema 规范化为可编译的 proto3 文件与合法的 cmd_map.json", async () => {
    const [b1, b2] = await Promise.all([
      readFile(path.join(FIXTURES_DIR, "sample-protobufjs-bundle.js"), "utf8"),
      readFile(path.join(FIXTURES_DIR, "sample-static-proto-bundle.js"), "utf8"),
    ]);

    const report = extractFromSources([
      { sourceName: "bundle1.js", code: b1 },
      { sourceName: "bundle2.js", code: b2 },
    ]);

    const protoFiles = renderNormalizedProtoFiles([...report.packages.values()]);
    assert.equal(protoFiles.length, 1);
    const protoText = protoFiles[0]!.content;
    // 源码 JSON 中的 DraftStatus 缺少 0 值，规范化器必须自动补齐 DRAFT_STATUS_UNSPECIFIED = 0
    assert.match(protoText, /DRAFT_STATUS_UNSPECIFIED = 0;/);
    assert.match(protoText, /map<string, string> labels = 4;/);
    assert.match(protoText, /optional string reply_target_id = 6;/);

    // 抽取并规范化后的 proto 必须可无错编译为合法的 FileDescriptorSet
    const compiled = compileProtoSources(
      protoFiles.map((p) => ({ name: p.relativePath, content: p.content })),
    );
    assert.ok(compiled.descriptorBytes.byteLength > 100);
    assert.equal(compiled.messageCount, 5);
    assert.equal(compiled.enumCount, 1);

    const cmdMap = buildNormalizedCmdMap(report);
    assert.ok(cmdMap.commands.some((c) => c.cmd === 7001 && c.name === "PutDraft"));
    assert.ok(cmdMap.commands.some((c) => c.cmd === 7002 && c.name === "PullPinnedMessages"));
  });

  it("能够抽取飞书线上 register() 分片注册及管道分隔命令描述符", () => {
    const code = `
      const r = { register() {} };
      r.register("feed", "PullFeedCardsRequest", {
        fields: {
          pullType: { type: "int32", id: 2 },
          cursor: { type: "int64", id: 3 },
          count: { type: "int32", id: 4 }
        }
      });
      r.register(["basic", "v1"], "LarkError", {
        fields: {
          status: { type: "int32", id: 1 },
          code: { type: "int32", id: 2 }
        }
      });
      const CMD_MAP = {
        PULL_FEED_CARDS: "1000|feed.PullFeedCardsRequest|feed.PullFeedCardsResponse",
        PUSH_SID: "6000|improto.PushSidRequest|"
      };
    `;
    const report = extractFromSources([{ sourceName: "feishu-live-chunk.js", code }]);
    assert.equal(report.parseWarnings.length, 0);

    const feedPkg = report.packages.get("feed");
    assert.ok(feedPkg);
    const pullReq = feedPkg.messages.find((m) => m.name === "PullFeedCardsRequest");
    assert.ok(pullReq);
    assert.deepEqual(
      pullReq.fields.map((f) => [f.name, f.number, f.type]),
      [
        ["pull_type", 2, "int32"],
        ["cursor", 3, "int64"],
        ["count", 4, "int32"],
      ],
    );

    const basicPkg = report.packages.get("basic.v1");
    assert.ok(basicPkg?.messages.some((m) => m.name === "LarkError"));

    const cmd1000 = report.commands.find((c) => c.cmd === 1000);
    assert.equal(cmd1000?.normalizedName, "PullFeedCards");
    assert.equal(cmd1000?.requestType, "feed.PullFeedCardsRequest");
    assert.equal(cmd1000?.responseType, "feed.PullFeedCardsResponse");

    const cmd6000 = report.commands.find((c) => c.cmd === 6000);
    assert.equal(cmd6000?.responseType, null);
  });

  it("遇到非法 JS 时平滑记录解析告警，且不影响其余合法分片", () => {
    const report = extractFromSources([
      { sourceName: "broken.js", code: "function {{{ not valid js" },
      {
        sourceName: "good.js",
        code: "export const Command = { PUT_MESSAGE: 5, PUSH_MESSAGES: 6 };",
      },
    ]);

    assert.equal(report.filesScanned, 2);
    assert.equal(report.parseWarnings.length, 1);
    assert.match(report.parseWarnings[0]!, /broken\.js/);
    assert.equal(report.commands.length, 2);
  });
});
