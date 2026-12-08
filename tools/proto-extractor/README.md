# LarkPort Protocol Extractor (`@larkport/proto-extractor`)

面向 LarkPort 的 Clean-room TypeScript 协议抽取、编译与差异追踪工具链，用于产出供 Rust 侧 `larkport-proto`（`prost-reflect`）直接加载的标准 Protobuf 二进制描述符（`proto/generated/descriptor.bin`）与 IM 网关命令映射表（`proto/generated/cmd_map.json`）。

## 技术基线

- **运行时与包管理**：Node 26 LTS + pnpm 12（通过 `mise.toml` 声明大版本通道，全量 ESM）
- **零系统 `protoc` 依赖**：纯 TypeScript/JS 基于 `protobufjs` 描述符编码生成符合 `protoc` 规范的 `google.protobuf.FileDescriptorSet` 二进制流
- **真实 AST 解析**：基于 `acorn` + `acorn-walk` 扫描前端 JS 资源，支持：
  1. `protobufjs` JSON 反射树（`Root.fromJSON` / `addJSON` / 嵌套 `nested` 结构）
  2. `protobufjs` 静态编解码类（`decode(reader, length)` 中基于 `tag >>> 3` 的字段分支、数组与 `map`）
  3. TypeScript 反向映射 `Command` 枚举与对象常量表
  4. IM 网关 RPC 路由注册表与分发映射

## 常用命令

在 `tools/proto-extractor/` 目录下执行：

```bash
# 安装依赖
pnpm install

# 编译 Clean-room 基线 Schema，生成 ../../proto/generated/{cmd_map.json,descriptor.bin}
pnpm run generate

# 从本地 JS Bundle 目录抽取 .proto 与 cmd_map.json
pnpm run extract -- --input ./path/to/js-chunks --out ./extracted --merge-baseline

# 从公开 Feishu / Lark Web 页面抓取并扫描 JS 分片（遇登录跳转自动降级提示）
pnpm run extract -- --region feishu --out ./extracted --merge-baseline

# 将 .proto 目录编译为标准 FileDescriptorSet 并校验 cmd_map.json 一致性
pnpm run compile -- --input ./schemas/baseline --proto-root ./schemas/baseline \
  --cmd-map ./schemas/baseline/command_registry.json \
  --out ../../proto/generated/descriptor.bin

# 对比新旧 cmd_map.json 与 descriptor.bin，输出破坏性变更与新增命令
pnpm run diff -- --base ../../proto/generated/cmd_map.json --next ./extracted/cmd_map.json \
  --base-desc ../../proto/generated/descriptor.bin --next-desc ./extracted/descriptor.bin \
  --fail-on-breaking

# 类型检查、构建与测试
pnpm run typecheck
pnpm run build
pnpm test
```

## 生成产物约定

- `proto/generated/cmd_map.json`：按 `cmd` 升序排列的命令映射表，每项包含 `cmd`、`name`、`aliases`、`direction`（`rpc` / `push` / `control`）、`category`、`request_type` 与 `response_type`（无前导点，直接匹配 `prost_reflect::DescriptorPool::get_message_by_name`）。
- `proto/generated/descriptor.bin`：标准 `google.protobuf.FileDescriptorSet` 二进制文件，所有 `FileDescriptorProto` 显式声明 `syntax = "proto3"`、拓扑排序的 `dependency`、带前导点的完全限定 `type_name`、标准 `MapEntry` 嵌套类型与全量 `json_name`，确保 `prost-reflect` 动态池无损加载并支持 JSON ↔ Protobuf 往返编解码。
