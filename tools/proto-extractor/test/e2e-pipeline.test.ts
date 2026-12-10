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

describe("端到端 CLI 流水线与生成的基线产物", () => {
  it("能够在示例 JS 分片上通过 CLI 完整运行 extract -> compile -> diff", async () => {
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

      // 将仓库基线与合并抽取结果做差异对比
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
      // 合并抽取仅新增 7001..7004 命令，不存在破坏性变更
      assert.equal(diffCode, 0);
    } finally {
      await rm(tmpDir, { recursive: true, force: true });
    }
  });

  it("校验 proto/generated/cmd_map.json 与 descriptor.bin 覆盖全部核心 IM 命令并支持 Protobuf 往返编解码", async () => {
    const cmdMapPath = path.join(DEFAULT_GENERATED_DIR, "cmd_map.json");
    const descriptorPath = path.join(DEFAULT_GENERATED_DIR, "descriptor.bin");

    const cmdMap = JSON.parse(await readFile(cmdMapPath, "utf8")) as CmdMapFile;
    const descriptorBytes = new Uint8Array(await readFile(descriptorPath));

    assert.equal(cmdMap.schema_version, 1);
    assert.equal(cmdMap.descriptor_file, "descriptor.bin");
    assert.ok(descriptorBytes.byteLength > 2000);
    assert.equal(descriptorBytes[0], 0x0a);

    // 校验全部必备核心命令及已实测验证的飞书线上命令编号均存在
    const byName = new Map(cmdMap.commands.map((c) => [c.name, c]));
    assert.equal(byName.get("Ack")?.cmd, 1);
    assert.equal(byName.get("Ping")?.cmd, 4);
    assert.equal(byName.get("PutMessage")?.cmd, 5);
    assert.equal(byName.get("PushMessages")?.cmd, 6);
    assert.equal(byName.get("PullMessagesByIds")?.cmd, 8);
    assert.equal(byName.get("DeleteMessage")?.cmd, 9);
    assert.equal(byName.get("PutReadMessages")?.cmd, 40);
    assert.equal(byName.get("PullMessagesByPositions")?.cmd, 43);
    assert.equal(byName.get("PullChatMembers")?.cmd, 44);
    assert.equal(byName.get("PullChattersByIds")?.cmd, 46);
    assert.equal(byName.get("PutP2PChats")?.cmd, 50);
    assert.equal(byName.get("PutTransmitMessage")?.cmd, 51);
    assert.equal(byName.get("PullChatsByIds")?.cmd, 64);
    assert.equal(byName.get("PushBatchCopyMessages")?.cmd, 134);
    assert.equal(byName.get("PullFeedCards")?.cmd, 1000);
    assert.equal(byName.get("PutMergeForwardMessage")?.cmd, 1201);
    assert.equal(byName.get("PushSid")?.cmd, 6000);
    assert.equal(byName.get("Search")?.cmd, 11021);
    assert.equal(byName.get("PullPacketsBySids")?.cmd, 12001);

    const requiredNames = [
      "PutMessage",
      "PushMessages",
      "PullChatMessages",
      "PushBatchCopyMessages",
      "PushSid",
      "PullPacketsBySids",
      "PullMessagesByIds",
      "PullMessagesByPositions",
      "PullChatsByIds",
      "PullRecentChats",
      "PullFeedCards",
      "PullChattersByIds",
      "PullChatMembers",
      "PutP2PChats",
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
      assert.ok(byName.has(name), `缺少必备命令：${name}`);
    }

    // 校验 descriptor.bin 结构并加载至 protobuf.Root.fromDescriptor
    const decoded = decodeDescriptorSetBytes(descriptorBytes);
    assert.equal(decoded.file.length, 2);
    assert.equal(decoded.file[0]?.name, "larkport/im/v1/common.proto");
    assert.equal(decoded.file[1]?.name, "larkport/im/v1/im_gateway.proto");
    assert.deepEqual(decoded.file[1]?.dependency, ["larkport/im/v1/common.proto"]);

    const root = protobuf.Root.fromDescriptor(descriptorBytes);
    root.resolveAll();

    // cmd_map.json 中每个 request_type 与 response_type 都必须可解析并完成编解码往返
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

    // 对与飞书线上线格式一致的 PushMessagesRequest 执行 JSON <-> Protobuf 往返编解码校验
    const PushMessagesRequest = root.lookupType("larkport.im.v1.PushMessagesRequest");
    const pushPayload = {
      messages: {
        "7446123456789012345": {
          id: "7446123456789012345",
          type: 2,
          fromId: "7011223344556677889",
          channelId: "7123456789012345678",
          position: 819,
          isRemoved: false,
        },
      },
      messagesAtMe: {
        "7446123456789012345": true,
      },
    };
    const encoded = PushMessagesRequest.encode(PushMessagesRequest.fromObject(pushPayload)).finish();
    const roundTripped = PushMessagesRequest.toObject(PushMessagesRequest.decode(encoded), {
      arrays: true,
      objects: true,
    }) as typeof pushPayload;

    assert.equal(roundTripped.messages["7446123456789012345"]?.position, 819);
    assert.equal(roundTripped.messages["7446123456789012345"]?.channelId, "7123456789012345678");
    assert.deepEqual(roundTripped.messagesAtMe, { "7446123456789012345": true });
  });
});
