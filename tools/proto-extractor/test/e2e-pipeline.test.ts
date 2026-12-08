import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import protobuf from "protobufjs";
import "protobufjs/ext/descriptor.js";
import { main } from "../src/cli.ts";
import { DEFAULT_GENERATED_DIR } from "../src/baseline.ts";
import { decodeDescriptorSetBytes } from "../src/descriptor-compiler.ts";
import type { CmdMapFile } from "../src/types.ts";

const FIXTURES_DIR = path.join(import.meta.dirname, "fixtures");

describe("end-to-end CLI pipeline & generated baseline artifacts", () => {
  it("runs extract -> compile -> diff via CLI on fixture JS bundles", async () => {
    const tmpDir = await mkdtemp(path.join(os.tmpdir(), "larkport-extractor-test-"));
    try {
      const extractedDir = path.join(tmpDir, "extracted");
      const extractCode = await main([
        "extract",
        "--input",
        FIXTURES_DIR,
        "--out",
        extractedDir,
        "--json",
      ]);
      assert.equal(extractCode, 0);

      const extractedCmdMap = JSON.parse(
        await readFile(path.join(extractedDir, "cmd_map.json"), "utf8"),
      ) as CmdMapFile;
      assert.ok(extractedCmdMap.commands.some((c) => c.cmd === 7001 && c.name === "PutDraft"));
      assert.ok(extractedCmdMap.commands.some((c) => c.cmd === 7002 && c.name === "PullPinnedMessages"));

      const compiledDescPath = path.join(tmpDir, "extracted_descriptor.bin");
      const compileCode = await main([
        "compile",
        "--input",
        path.join(extractedDir, "proto"),
        "--proto-root",
        path.join(extractedDir, "proto"),
        "--out",
        compiledDescPath,
        "--json",
      ]);
      assert.equal(compileCode, 0);

      const descBytes = new Uint8Array(await readFile(compiledDescPath));
      assert.equal(descBytes[0], 0x0a);

      // Diff generated workspace baseline against merged extraction
      const mergedDir = path.join(tmpDir, "merged");
      const mergeCode = await main([
        "extract",
        "--input",
        FIXTURES_DIR,
        "--out",
        mergedDir,
        "--merge-baseline",
        "--json",
      ]);
      assert.equal(mergeCode, 0);

      const diffCode = await main([
        "diff",
        "--base",
        path.join(DEFAULT_GENERATED_DIR, "cmd_map.json"),
        "--next",
        path.join(mergedDir, "cmd_map.json"),
        "--fail-on-breaking",
        "--json",
      ]);
      // Merged extraction only adds new commands (7001..7004), so no breaking changes
      assert.equal(diffCode, 0);
    } finally {
      await rm(tmpDir, { recursive: true, force: true });
    }
  });

  it("verifies proto/generated/cmd_map.json and proto/generated/descriptor.bin cover all core IM commands and round-trip Protobuf", async () => {
    const cmdMapPath = path.join(DEFAULT_GENERATED_DIR, "cmd_map.json");
    const descriptorPath = path.join(DEFAULT_GENERATED_DIR, "descriptor.bin");

    const cmdMap = JSON.parse(await readFile(cmdMapPath, "utf8")) as CmdMapFile;
    const descriptorBytes = new Uint8Array(await readFile(descriptorPath));

    assert.equal(cmdMap.schema_version, 1);
    assert.equal(cmdMap.descriptor_file, "descriptor.bin");
    assert.ok(descriptorBytes.byteLength > 2000);
    assert.equal(descriptorBytes[0], 0x0a);

    // Verify all required core commands & known command numbers exist
    const byName = new Map(cmdMap.commands.map((c) => [c.name, c]));
    assert.equal(byName.get("Ack")?.cmd, 1);
    assert.equal(byName.get("Ping")?.cmd, 4);
    assert.equal(byName.get("PutMessage")?.cmd, 5);
    assert.equal(byName.get("PushMessages")?.cmd, 6);
    assert.equal(byName.get("PushBatchCopyMessages")?.cmd, 134);
    assert.equal(byName.get("PushSid")?.cmd, 6000);

    const requiredNames = [
      "PutMessage",
      "PushMessages",
      "PushBatchCopyMessages",
      "PushSid",
      "PullPacketsBySids",
      "PullMessagesByIds",
      "PullMessagesByPositions",
      "PullChatsByIds",
      "PullFeedCards",
      "PullChattersByIds",
      "PullChatMembers",
      "DeleteMessage",
      "PutReaction",
      "DeleteReaction",
      "PutTransmitMessage",
      "PutMergeForwardMessage",
      "PutReadMessages",
      "Search",
      "CreateChat",
      "UpdateChat",
    ];
    for (const name of requiredNames) {
      assert.ok(byName.has(name), `Missing required command: ${name}`);
    }

    // Verify descriptor.bin structure & load into protobuf.Root.fromDescriptor
    const decoded = decodeDescriptorSetBytes(descriptorBytes);
    assert.equal(decoded.file.length, 2);
    assert.equal(decoded.file[0]?.name, "larkport/im/v1/common.proto");
    assert.equal(decoded.file[1]?.name, "larkport/im/v1/im_gateway.proto");
    assert.deepEqual(decoded.file[1]?.dependency, ["larkport/im/v1/common.proto"]);

    const root = protobuf.Root.fromDescriptor(descriptorBytes);
    root.resolveAll();

    // Every request_type and response_type in cmd_map.json must resolve and round-trip encode/decode
    for (const entry of cmdMap.commands) {
      const reqType = root.lookupType(entry.request_type);
      const reqBuf = reqType.encode(reqType.create({})).finish();
      assert.ok(reqType.decode(reqBuf));

      if (entry.response_type !== null) {
        const resType = root.lookupType(entry.response_type);
        const resBuf = resType.encode(resType.create({})).finish();
        assert.ok(resType.decode(resBuf));
      }
    }

    // Deep JSON <-> Protobuf round-trip on rich nested PushMessagesRequest & PutMessageRequest
    const PushMessagesRequest = root.lookupType("larkport.im.v1.PushMessagesRequest");
    const pushPayload = {
      messages: {
        "7446123456789012345": {
          id: "7446123456789012345",
          type: 2,
          fromId: "7011223344556677889",
          chatId: "7123456789012345678",
          position: 819,
          isAtMe: true,
          content: {
            title: "Build alert",
            text: "Image attached",
            richText: {
              elementIds: ["e1"],
              innerText: "Image attached",
              elements: {
                e1: {
                  tag: 2,
                  imageKey: "img_v3_02a1_xxxx",
                },
              },
              imageIds: ["e1"],
            },
          },
        },
      },
      messagesAtMe: ["7446123456789012345"],
    };
    const encoded = PushMessagesRequest.encode(PushMessagesRequest.fromObject(pushPayload)).finish();
    const roundTripped = PushMessagesRequest.toObject(PushMessagesRequest.decode(encoded), {
      arrays: true,
      objects: true,
    }) as typeof pushPayload;

    assert.equal(roundTripped.messages["7446123456789012345"]?.position, 819);
    assert.equal(
      roundTripped.messages["7446123456789012345"]?.content?.richText?.elements["e1"]?.imageKey,
      "img_v3_02a1_xxxx",
    );
    assert.deepEqual(roundTripped.messagesAtMe, ["7446123456789012345"]);
  });
});
