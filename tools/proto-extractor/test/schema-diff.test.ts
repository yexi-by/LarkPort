import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { compileProtoSources } from "../src/descriptor-compiler.ts";
import { diffSchemas, formatDiffReport } from "../src/schema-diff.ts";
import type { CmdMapFile } from "../src/types.ts";

function makeCmdMap(commands: CmdMapFile["commands"]): CmdMapFile {
  return {
    schema_version: 1,
    generator: "@larkport/proto-extractor",
    descriptor_file: "descriptor.bin",
    default_package: "larkport.im.v1",
    commands,
  };
}

describe("schema-diff", () => {
  it("reports zero differences for identical schemas", () => {
    const proto = 'syntax = "proto3"; package larkport.im.v1; message Ping { int64 ts = 1; }';
    const compiled = compileProtoSources([{ name: "ping.proto", content: proto }]);
    const cmdMap = makeCmdMap([
      {
        cmd: 4,
        name: "Ping",
        aliases: [],
        direction: "control",
        category: "control",
        request_type: "larkport.im.v1.Ping",
        response_type: null,
        description: "Ping",
      },
    ]);

    const diff = diffSchemas({
      baseCmdMap: cmdMap,
      nextCmdMap: cmdMap,
      baseDescriptor: compiled.descriptorBytes,
      nextDescriptor: compiled.descriptorBytes,
    });

    assert.equal(diff.hasBreakingChanges, false);
    assert.equal(diff.items.length, 0);
    assert.match(formatDiffReport(diff), /No differences detected/);
  });

  it("classifies breaking command/field/enum changes vs non-breaking additions", () => {
    const baseProto = `
      syntax = "proto3";
      package larkport.im.v1;

      enum Status {
        STATUS_UNKNOWN = 0;
        STATUS_OK = 1;
        STATUS_GONE = 2;
      }

      message PutMessageRequest {
        string chat_id = 1;
        string body = 2;
        string legacy = 3;
      }
    `;

    const nextProto = `
      syntax = "proto3";
      package larkport.im.v1;

      enum Status {
        STATUS_UNKNOWN = 0;
        STATUS_OK = 10;
        STATUS_NEW = 3;
      }

      message PutMessageRequest {
        string chat_id = 1;
        int32 body = 2;
        repeated string tags = 4;
      }

      message PutDraftRequest {
        string chat_id = 1;
      }
    `;

    const baseCompiled = compileProtoSources([{ name: "base.proto", content: baseProto }]);
    const nextCompiled = compileProtoSources([{ name: "next.proto", content: nextProto }]);

    const baseCmdMap = makeCmdMap([
      {
        cmd: 5,
        name: "PutMessage",
        aliases: [],
        direction: "rpc",
        category: "message",
        request_type: "larkport.im.v1.PutMessageRequest",
        response_type: null,
        description: "Send",
      },
      {
        cmd: 99,
        name: "OldCommand",
        aliases: [],
        direction: "rpc",
        category: "message",
        request_type: "larkport.im.v1.PutMessageRequest",
        response_type: null,
        description: "Old",
      },
    ]);

    const nextCmdMap = makeCmdMap([
      {
        cmd: 55, // renumbered!
        name: "PutMessage",
        aliases: [],
        direction: "rpc",
        category: "message",
        request_type: "larkport.im.v1.PutMessageRequest",
        response_type: null,
        description: "Send",
      },
      {
        cmd: 7001, // added!
        name: "PutDraft",
        aliases: [],
        direction: "rpc",
        category: "message",
        request_type: "larkport.im.v1.PutDraftRequest",
        response_type: null,
        description: "Draft",
      },
    ]);

    const diff = diffSchemas({
      baseCmdMap,
      nextCmdMap,
      baseDescriptor: baseCompiled.descriptorBytes,
      nextDescriptor: nextCompiled.descriptorBytes,
    });

    assert.equal(diff.hasBreakingChanges, true);
    assert.equal(diff.summary.commandsAdded, 1);
    assert.equal(diff.summary.commandsRemoved, 1);
    assert.equal(diff.summary.commandsChanged, 1);
    assert.equal(diff.summary.messagesAdded, 1);

    assert.ok(diff.items.some((i) => i.severity === "breaking" && i.kind === "cmd_renumbered"));
    assert.ok(diff.items.some((i) => i.severity === "breaking" && i.scope === "field" && i.kind === "type_changed"));
    assert.ok(diff.items.some((i) => i.severity === "breaking" && i.scope === "field" && i.kind === "removed"));
    assert.ok(diff.items.some((i) => i.severity === "breaking" && i.scope === "enum" && i.kind === "enum_value_changed"));
    assert.ok(diff.items.some((i) => i.severity === "non_breaking" && i.scope === "command" && i.target === "PutDraft"));
    assert.ok(diff.items.some((i) => i.severity === "non_breaking" && i.scope === "field" && i.target.includes("tags#4")));

    const formatted = formatDiffReport(diff);
    assert.match(formatted, /\[BREAKING\]/);
    assert.match(formatted, /\[ADDED\]/);
  });
});
