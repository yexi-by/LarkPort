import { describe, it } from "node:test";
import assert from "node:assert/strict";
import protobuf from "protobufjs";
import "protobufjs/ext/descriptor.js";
import {
  compileProtoSources,
  decodeDescriptorSetBytes,
  toProtoJsonName,
} from "../src/descriptor-compiler.ts";
import type { CmdMapFile } from "../src/types.ts";

describe("descriptor-compiler", () => {
  it("converts snake_case field names using exact protoc json_name rules", () => {
    assert.equal(toProtoJsonName("id"), "id");
    assert.equal(toProtoJsonName("chat_id"), "chatId");
    assert.equal(toProtoJsonName("messages_at_me"), "messagesAtMe");
    assert.equal(toProtoJsonName("is_at_me"), "isAtMe");
  });

  it("compiles multi-file proto3 into valid protoc/prost-reflect FileDescriptorSet wire bytes", () => {
    const commonProto = `
      syntax = "proto3";
      package demo.v1;

      enum Kind {
        KIND_UNKNOWN = 0;
        KIND_TEXT = 1;
      }

      message Payload {
        string text = 1;
        Kind kind = 2;
        map<string, string> meta = 3;
      }
    `;

    const serviceProto = `
      syntax = "proto3";
      package demo.v1;

      import "demo/v1/common.proto";

      message SendRequest {
        string chat_id = 1;
        Payload payload = 2;
        repeated string at_user_ids = 3;
        optional string reply_to = 4;
      }

      message SendResponse {
        string message_id = 1;
        map<string, Payload> echoed = 2;
      }
    `;

    const cmdMap: CmdMapFile = {
      schema_version: 1,
      generator: "@larkport/proto-extractor",
      descriptor_file: "descriptor.bin",
      default_package: "demo.v1",
      commands: [
        {
          cmd: 5,
          name: "Send",
          aliases: ["SendRequest"],
          direction: "rpc",
          category: "message",
          request_type: "demo.v1.SendRequest",
          response_type: "demo.v1.SendResponse",
          description: "Send message",
        },
      ],
    };

    // Intentionally pass serviceProto first to verify topological sort puts common.proto first
    const result = compileProtoSources(
      [
        { name: "demo/v1/service.proto", content: serviceProto },
        { name: "demo/v1/common.proto", content: commonProto },
      ],
      { cmdMap },
    );

    assert.equal(result.fileCount, 2);
    assert.equal(result.messageCount, 3);
    assert.equal(result.enumCount, 1);
    assert.equal(result.validatedCommands, 1);

    // Verify raw Protobuf wire format: first byte MUST be tag 1, wire type 2 => (1 << 3) | 2 = 0x0a
    assert.equal(result.descriptorBytes[0], 0x0a);

    const decoded = decodeDescriptorSetBytes(result.descriptorBytes);
    assert.equal(decoded.file.length, 2);
    assert.equal(decoded.file[0]?.name, "demo/v1/common.proto");
    assert.equal(decoded.file[0]?.syntax, "proto3");
    assert.deepEqual(decoded.file[0]?.dependency, []);

    assert.equal(decoded.file[1]?.name, "demo/v1/service.proto");
    assert.equal(decoded.file[1]?.syntax, "proto3");
    assert.deepEqual(decoded.file[1]?.dependency, ["demo/v1/common.proto"]);

    // Verify strict protoc invariants across all fields
    for (const file of decoded.file) {
      for (const msg of file.messageType ?? []) {
        const fields = (msg.field as Array<Record<string, unknown>>) ?? [];
        for (const f of fields) {
          assert.ok(typeof f.jsonName === "string" && f.jsonName.length > 0, `missing jsonName on ${String(f.name)}`);
          if (f.type === 11 || f.type === 14) {
            assert.ok(
              typeof f.typeName === "string" && f.typeName.startsWith("."),
              `typeName must be leading-dot FQN, got ${String(f.typeName)}`,
            );
          }
          // Ensure no spurious packed=false on non-repeated fields
          const opts = f.options as { packed?: boolean } | undefined;
          if (f.label !== 3) {
            assert.equal(opts?.packed, undefined);
          }
        }
      }
    }

    // Verify protobuf.Root.fromDescriptor round-trips JSON <-> Protobuf wire encoding
    const root = protobuf.Root.fromDescriptor(result.descriptorBytes);
    root.resolveAll();
    const SendRequestType = root.lookupType("demo.v1.SendRequest");
    const sample = {
      chatId: "chat_123",
      payload: {
        text: "hello world",
        kind: 1,
        meta: { trace: "abc" },
      },
      atUserIds: ["u_1", "u_2"],
      replyTo: "msg_0",
    };
    const encodedMsg = SendRequestType.encode(SendRequestType.fromObject(sample)).finish();
    const decodedObj = SendRequestType.toObject(SendRequestType.decode(encodedMsg), {
      arrays: true,
      objects: true,
    });
    assert.deepEqual(decodedObj, sample);
  });

  it("rejects invalid proto3 enums without zero value, circular imports, and broken cmd_map references", () => {
    assert.throws(
      () =>
        compileProtoSources([
          {
            name: "bad_enum.proto",
            content: 'syntax = "proto3"; package bad; enum E { ONE = 1; }',
          },
        ]),
      /number 0/,
    );

    assert.throws(
      () =>
        compileProtoSources([
          { name: "a.proto", content: 'syntax = "proto3"; import "b.proto"; message A { string x = 1; }' },
          { name: "b.proto", content: 'syntax = "proto3"; import "a.proto"; message B { string x = 1; }' },
        ]),
      /Circular proto import/,
    );

    const badCmdMap: CmdMapFile = {
      schema_version: 1,
      generator: "@larkport/proto-extractor",
      descriptor_file: "descriptor.bin",
      default_package: "ok",
      commands: [
        {
          cmd: 99,
          name: "Ghost",
          aliases: [],
          direction: "rpc",
          category: "message",
          request_type: "ok.DoesNotExistRequest",
          response_type: null,
          description: "Missing message",
        },
      ],
    };

    assert.throws(
      () =>
        compileProtoSources(
          [{ name: "ok.proto", content: 'syntax = "proto3"; package ok; message Real { string id = 1; }' }],
          { cmdMap: badCmdMap },
        ),
      /missing request_type/,
    );
  });
});
