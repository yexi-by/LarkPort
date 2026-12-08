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

describe("descriptor-compiler（描述符编译）", () => {
  it("严格按 protoc json_name 规则转换 snake_case 字段名", () => {
    assert.equal(toProtoJsonName("id"), "id");
    assert.equal(toProtoJsonName("chat_id"), "chatId");
    assert.equal(toProtoJsonName("messages_at_me"), "messagesAtMe");
    assert.equal(toProtoJsonName("is_at_me"), "isAtMe");
  });

  it("能够将多文件 proto3 编译为符合 protoc 与 prost-reflect 规范的 FileDescriptorSet 二进制流", () => {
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
          description: "发送消息",
        },
      ],
    };

    // 故意将 serviceProto 放在前面，验证拓扑排序会将 common.proto 排到首位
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

    // 验证原始 Protobuf 线格式：首字节必须为 tag 1、wire type 2，即 (1 << 3) | 2 = 0x0a
    assert.equal(result.descriptorBytes[0], 0x0a);

    const decoded = decodeDescriptorSetBytes(result.descriptorBytes);
    assert.equal(decoded.file.length, 2);
    assert.equal(decoded.file[0]?.name, "demo/v1/common.proto");
    assert.equal(decoded.file[0]?.syntax, "proto3");
    assert.deepEqual(decoded.file[0]?.dependency, []);

    assert.equal(decoded.file[1]?.name, "demo/v1/service.proto");
    assert.equal(decoded.file[1]?.syntax, "proto3");
    assert.deepEqual(decoded.file[1]?.dependency, ["demo/v1/common.proto"]);

    // 校验所有字段满足严格的 protoc 不变量
    for (const file of decoded.file) {
      for (const msg of file.messageType ?? []) {
        const fields = (msg.field as Array<Record<string, unknown>>) ?? [];
        for (const f of fields) {
          assert.ok(typeof f.jsonName === "string" && f.jsonName.length > 0, `字段 ${String(f.name)} 缺少 jsonName`);
          if (f.type === 11 || f.type === 14) {
            assert.ok(
              typeof f.typeName === "string" && f.typeName.startsWith("."),
              `typeName 必须为带前导点的 FQN，实际为 ${String(f.typeName)}`,
            );
          }
          // 确保非 repeated 字段不会错误写入 packed=false
          const opts = f.options as { packed?: boolean } | undefined;
          if (f.label !== 3) {
            assert.equal(opts?.packed, undefined);
          }
        }
      }
    }

    // 验证 protobuf.Root.fromDescriptor 的 JSON <-> Protobuf 线格式往返编解码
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

  it("能够拒绝缺少 0 值的 proto3 枚举、循环导入以及损坏的 cmd_map 引用", () => {
    assert.throws(
      () =>
        compileProtoSources([
          {
            name: "bad_enum.proto",
            content: 'syntax = "proto3"; package bad; enum E { ONE = 1; }',
          },
        ]),
      /编号为 0/,
    );

    assert.throws(
      () =>
        compileProtoSources([
          { name: "a.proto", content: 'syntax = "proto3"; import "b.proto"; message A { string x = 1; }' },
          { name: "b.proto", content: 'syntax = "proto3"; import "a.proto"; message B { string x = 1; }' },
        ]),
      /循环导入/,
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
          description: "缺失的消息定义",
        },
      ],
    };

    assert.throws(
      () =>
        compileProtoSources(
          [{ name: "ok.proto", content: 'syntax = "proto3"; package ok; message Real { string id = 1; }' }],
          { cmdMap: badCmdMap },
        ),
      /缺失的 request_type/,
    );
  });
});
