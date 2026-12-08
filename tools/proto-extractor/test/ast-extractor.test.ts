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

describe("ast-extractor", () => {
  it("normalizes identifiers and command names accurately", () => {
    assert.equal(toSnakeCase("chatId"), "chat_id");
    assert.equal(toSnakeCase("messagesAtMe"), "messages_at_me");
    assert.equal(toSnakeCase("HTTPSProxyURL"), "https_proxy_url");
    assert.equal(toSnakeCase("PUT_MESSAGE"), "put_message");

    assert.equal(normalizeCommandName("PUT_MESSAGE"), "PutMessage");
    assert.equal(normalizeCommandName("PUSH_BATCH_COPY_MESSAGES"), "PushBatchCopyMessages");
    assert.equal(normalizeCommandName("PullFeedCards"), "PullFeedCards");
  });

  it("extracts protobufjs JSON reflection trees, TS reverse-mapped Command enum, and RPC dispatch table", async () => {
    const code = await readFile(path.join(FIXTURES_DIR, "sample-protobufjs-bundle.js"), "utf8");
    const report = extractFromSources([{ sourceName: "sample-protobufjs-bundle.js", code }]);

    assert.equal(report.filesScanned, 1);
    assert.equal(report.parseWarnings.length, 0);
    assert.equal(report.stats.jsonReflectionMessages, 2);
    assert.equal(report.stats.enumsExtracted, 1);

    const pkg = report.packages.get("larkport.im.v1");
    assert.ok(pkg, "expected larkport.im.v1 package");

    const draftReq = pkg.messages.find((m) => m.name === "PutDraftRequest");
    assert.ok(draftReq, "expected PutDraftRequest message");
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

    // Check extracted Command entries + RPC binding resolution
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

  it("extracts static protobufjs Reader/Writer decode codecs including maps, repeated messages, and registerCommand", async () => {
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

  it("normalizes extracted JS schemas into compilable proto3 files and valid cmd_map.json", async () => {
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
    // DraftStatus lacked value 0 in source JSON; normalizer must inject DRAFT_STATUS_UNSPECIFIED = 0
    assert.match(protoText, /DRAFT_STATUS_UNSPECIFIED = 0;/);
    assert.match(protoText, /map<string, string> labels = 4;/);
    assert.match(protoText, /optional string reply_target_id = 6;/);

    // Extracted normalized proto must compile cleanly into a valid FileDescriptorSet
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

  it("gracefully records parse warnings on malformed JS without failing valid chunks", () => {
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
