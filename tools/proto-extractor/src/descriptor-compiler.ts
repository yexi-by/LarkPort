import { readdir, readFile, stat } from "node:fs/promises";
import path from "node:path";
import protobuf from "protobufjs";
import descriptorExt from "protobufjs/ext/descriptor.js";
import type { CmdMapFile, CompileResult } from "./types.ts";

export interface ProtoSourceFile {
  /** 用作 FileDescriptorProto.name 的规范 POSIX 路径（如 "larkport/im/v1/common.proto"） */
  name: string;
  content: string;
}

export interface CompileOptions {
  /** 可选：用于与编译产物 FileDescriptorSet 交叉校验的 cmd_map.json */
  cmdMap?: CmdMapFile;
}

const SCALAR_TYPE_NUMBERS: Record<string, number> = {
  double: 1,
  float: 2,
  int64: 3,
  uint64: 4,
  int32: 5,
  fixed64: 6,
  fixed32: 7,
  bool: 8,
  string: 9,
  bytes: 12,
  uint32: 13,
  sfixed32: 15,
  sfixed64: 16,
  sint32: 17,
  sint64: 18,
};

const PACKABLE_TYPE_NUMBERS = new Set([1, 2, 3, 4, 5, 6, 7, 8, 13, 14, 15, 16, 17, 18]);

interface DescriptorNamespace {
  FileDescriptorSet: protobuf.Type;
  FileDescriptorProto: protobuf.Type;
  DescriptorProto: protobuf.Type;
  FieldDescriptorProto: protobuf.Type;
  EnumDescriptorProto: protobuf.Type;
  EnumValueDescriptorProto: protobuf.Type;
  OneofDescriptorProto: protobuf.Type;
  MessageOptions: protobuf.Type;
  FieldOptions: protobuf.Type;
  EnumOptions: protobuf.Type;
}

const descriptorNs = descriptorExt as unknown as DescriptorNamespace;

/**
 * 严格对齐 protoc ToJsonName() 规则的 lowerCamelCase 转换。
 */
export function toProtoJsonName(protoName: string): string {
  let result = "";
  let capNext = false;
  for (let i = 0; i < protoName.length; i++) {
    const ch = protoName[i]!;
    if (ch === "_") {
      capNext = true;
    } else if (capNext) {
      result += ch.toUpperCase();
      capNext = false;
    } else {
      result += ch;
    }
  }
  return result;
}

function toMapEntryName(protoFieldName: string): string {
  const parts = protoFieldName.split(/_+/).filter(Boolean);
  const pascal = parts
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join("");
  return `${pascal}Entry`;
}

/**
 * 从文件或目录加载全部 `.proto` 源码，并保留 POSIX 相对路径。
 */
export async function loadProtoSources(
  inputPath: string,
  protoRoot?: string,
): Promise<ProtoSourceFile[]> {
  const resolved = path.resolve(inputPath);
  const info = await stat(resolved);

  if (info.isFile()) {
    const baseDir = protoRoot ? path.resolve(protoRoot) : path.dirname(resolved);
    const content = await readFile(resolved, "utf8");
    return [
      {
        name: path.relative(baseDir, resolved).replaceAll("\\", "/"),
        content,
      },
    ];
  }

  if (!info.isDirectory()) {
    throw new Error(`Proto 输入路径既不是文件也不是目录：${resolved}`);
  }

  const baseDir = protoRoot ? path.resolve(protoRoot) : resolved;
  const filePaths: string[] = [];

  async function walkDir(dir: string): Promise<void> {
    const entries = await readdir(dir, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (entry.name.startsWith(".")) continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        await walkDir(full);
      } else if (entry.isFile() && entry.name.endsWith(".proto")) {
        filePaths.push(full);
      }
    }
  }

  await walkDir(resolved);
  const sources: ProtoSourceFile[] = [];
  for (const fp of filePaths) {
    const content = await readFile(fp, "utf8");
    sources.push({
      name: path.relative(baseDir, fp).replaceAll("\\", "/"),
      content,
    });
  }
  return sources;
}

interface ParsedFileMetadata {
  name: string;
  packageName: string;
  imports: string[];
  topLevelMessageNames: string[];
  topLevelEnumNames: string[];
}

function parseSingleFileMetadata(source: ProtoSourceFile): ParsedFileMetadata {
  const isolatedRoot = new protobuf.Root();
  const parsed = protobuf.parse(source.content, isolatedRoot, {
    keepCase: true,
    alternateCommentMode: true,
  });

  const packageName = parsed.package ?? "";
  const imports = (parsed.imports ?? []).map((imp) => imp.replaceAll("\\", "/"));

  const container: protobuf.NamespaceBase = packageName
    ? (isolatedRoot.lookup(packageName) as protobuf.NamespaceBase | null) ?? isolatedRoot
    : isolatedRoot;

  const topLevelMessageNames: string[] = [];
  const topLevelEnumNames: string[] = [];
  for (const nested of container.nestedArray) {
    if (nested instanceof protobuf.Type) {
      topLevelMessageNames.push(nested.name);
    } else if (nested instanceof protobuf.Enum) {
      topLevelEnumNames.push(nested.name);
    }
  }

  return {
    name: source.name,
    packageName,
    imports,
    topLevelMessageNames,
    topLevelEnumNames,
  };
}

function topologicalSortFiles(files: ParsedFileMetadata[]): ParsedFileMetadata[] {
  const byName = new Map<string, ParsedFileMetadata>();
  for (const f of files) {
    if (byName.has(f.name)) {
      throw new Error(`存在重复的 .proto 文件名：${f.name}`);
    }
    byName.set(f.name, f);
  }

  // 校验全部 import 目标均存在于输入文件集中
  for (const f of files) {
    for (const imp of f.imports) {
      if (!byName.has(imp)) {
        throw new Error(`Proto 文件 "${f.name}" 导入了缺失文件 "${imp}"`);
      }
    }
  }

  const state = new Map<string, "visiting" | "visited">();
  const ordered: ParsedFileMetadata[] = [];

  function visit(name: string, chain: string[]): void {
    const s = state.get(name);
    if (s === "visited") return;
    if (s === "visiting") {
      throw new Error(`检测到 Proto 循环导入：${[...chain, name].join(" -> ")}`);
    }
    state.set(name, "visiting");
    const meta = byName.get(name)!;
    for (const dep of [...meta.imports].sort()) {
      visit(dep, [...chain, name]);
    }
    state.set(name, "visited");
    ordered.push(meta);
  }

  for (const name of [...byName.keys()].sort()) {
    visit(name, []);
  }

  return ordered;
}

function resolveFieldDescriptorType(field: protobuf.FieldBase): {
  type: number;
  typeName?: string;
} {
  const scalar = SCALAR_TYPE_NUMBERS[field.type];
  if (scalar !== undefined) {
    return { type: scalar };
  }
  const resolved = field.resolvedType;
  if (!resolved) {
    throw new Error(
      `字段 "${field.parent?.fullName ?? ""}.${field.name}" 引用了未解析的类型 "${field.type}"`,
    );
  }
  if (resolved instanceof protobuf.Type) {
    return { type: 11, typeName: resolved.fullName };
  }
  if (resolved instanceof protobuf.Enum) {
    return { type: 14, typeName: resolved.fullName };
  }
  throw new Error(
    `字段 "${field.name}" 的已解析类型 "${field.type}" 种类不受支持`,
  );
}

function buildEnumDescriptor(en: protobuf.Enum): Record<string, unknown> {
  const entries = Object.entries(en.values);
  if (entries.length === 0) {
    throw new Error(`枚举 "${en.fullName}" 至少需声明一个枚举值`);
  }

  const allowAlias = Boolean(en.options?.allow_alias);
  // 确保编号 0 的枚举值排在首位（prost-reflect 严格执行该 proto3 规范）
  const zeroEntry = entries.find(([, num]) => num === 0);
  if (!zeroEntry) {
    throw new Error(
      `proto3 枚举 "${en.fullName}" 必须定义编号为 0 的枚举值`,
    );
  }

  const orderedEntries = [
    zeroEntry,
    ...entries.filter(([name]) => name !== zeroEntry[0]).sort((a, b) => a[1] - b[1] || a[0].localeCompare(b[0])),
  ];

  const seenNumbers = new Set<number>();
  const values: Record<string, unknown>[] = [];
  for (const [name, number] of orderedEntries) {
    if (!allowAlias && seenNumbers.has(number)) {
      throw new Error(
        `枚举 "${en.fullName}" 未开启 allow_alias，却存在重复编号 ${number}`,
      );
    }
    seenNumbers.add(number);
    values.push({ name, number });
  }

  const desc: Record<string, unknown> = {
    name: en.name,
    value: values,
  };
  if (allowAlias) {
    desc.options = { allowAlias: true };
  }
  return desc;
}

function buildMessageDescriptor(
  type: protobuf.Type,
  referencedTypes: Set<string>,
): Record<string, unknown> {
  const fields: Record<string, unknown>[] = [];
  const nestedTypes: Record<string, unknown>[] = [];
  const nestedEnums: Record<string, unknown>[] = [];
  const oneofDecls: Record<string, unknown>[] = [];

  // 建立 oneof 名称到索引的映射
  const oneofIndexByName = new Map<string, number>();
  for (const oneof of type.oneofsArray) {
    oneofIndexByName.set(oneof.name, oneofDecls.length);
    oneofDecls.push({ name: oneof.name });
  }

  const seenNumbers = new Set<number>();
  const sortedFields = [...type.fieldsArray].sort((a, b) => a.id - b.id);

  for (const field of sortedFields) {
    if (
      !Number.isInteger(field.id) ||
      field.id < 1 ||
      field.id > 536_870_911 ||
      (field.id >= 19000 && field.id <= 19999)
    ) {
      throw new Error(
        `字段 "${type.fullName}.${field.name}" 的编号 ${field.id} 非法`,
      );
    }
    if (seenNumbers.has(field.id)) {
      throw new Error(
        `消息 "${type.fullName}" 中存在重复字段编号 ${field.id}`,
      );
    }
    seenNumbers.add(field.id);

    const jsonName = toProtoJsonName(field.name);

    if (field instanceof protobuf.MapField) {
      const mapField = field;
      const keyTypeNum = SCALAR_TYPE_NUMBERS[mapField.keyType];
      if (keyTypeNum === undefined) {
        throw new Error(
          `map 字段 "${type.fullName}.${field.name}" 的键类型 "${mapField.keyType}" 非法`,
        );
      }
      const valueResolved = resolveFieldDescriptorType(mapField);
      if (valueResolved.typeName) {
        referencedTypes.add(valueResolved.typeName);
      }

      const entryName = toMapEntryName(field.name);
      const entryFullName = `${type.fullName}.${entryName}`;

      nestedTypes.push({
        name: entryName,
        field: [
          {
            name: "key",
            number: 1,
            label: 1,
            type: keyTypeNum,
            jsonName: "key",
          },
          {
            name: "value",
            number: 2,
            label: 1,
            type: valueResolved.type,
            ...(valueResolved.typeName ? { typeName: valueResolved.typeName } : {}),
            jsonName: "value",
          },
        ],
        options: { mapEntry: true },
      });

      fields.push({
        name: field.name,
        number: field.id,
        label: 3, // LABEL_REPEATED（重复字段）
        type: 11, // TYPE_MESSAGE（消息类型）
        typeName: entryFullName,
        jsonName,
      });
      continue;
    }

    const resolved = resolveFieldDescriptorType(field);
    if (resolved.typeName) {
      referencedTypes.add(resolved.typeName);
    }

    const fieldDesc: Record<string, unknown> = {
      name: field.name,
      number: field.id,
      label: field.repeated ? 3 : 1,
      type: resolved.type,
      ...(resolved.typeName ? { typeName: resolved.typeName } : {}),
      jsonName,
    };

    const isProto3Optional = Boolean(field.options?.proto3_optional);
    if (field.partOf) {
      const idx = oneofIndexByName.get(field.partOf.name);
      if (idx !== undefined) {
        fieldDesc.oneofIndex = idx;
      }
    } else if (isProto3Optional) {
      const synthName = `_${field.name}`;
      const idx = oneofDecls.length;
      oneofIndexByName.set(synthName, idx);
      oneofDecls.push({ name: synthName });
      fieldDesc.oneofIndex = idx;
    }

    if (isProto3Optional) {
      fieldDesc.proto3Optional = true;
    }

    // 仅在字段选项确实存在且适用于当前字段类型时才写入 FieldOptions
    const fieldOpts: Record<string, unknown> = {};
    if (
      field.repeated &&
      PACKABLE_TYPE_NUMBERS.has(resolved.type) &&
      field.options &&
      typeof field.options.packed === "boolean" &&
      field.options.packed === false
    ) {
      fieldOpts.packed = false;
    }
    if (field.options?.deprecated === true) {
      fieldOpts.deprecated = true;
    }
    if (Object.keys(fieldOpts).length > 0) {
      fieldDesc.options = fieldOpts;
    }

    fields.push(fieldDesc);
  }

  for (const nested of type.nestedArray) {
    if (nested instanceof protobuf.Type) {
      nestedTypes.push(buildMessageDescriptor(nested, referencedTypes));
    } else if (nested instanceof protobuf.Enum) {
      nestedEnums.push(buildEnumDescriptor(nested));
    }
  }

  const desc: Record<string, unknown> = {
    name: type.name,
    field: fields,
  };
  if (nestedTypes.length > 0) desc.nestedType = nestedTypes;
  if (nestedEnums.length > 0) desc.enumType = nestedEnums;
  if (oneofDecls.length > 0) desc.oneofDecl = oneofDecls;

  return desc;
}

function collectDefinedSymbolsInFile(
  packageName: string,
  messages: Record<string, unknown>[],
  enums: Record<string, unknown>[],
): Set<string> {
  const out = new Set<string>();
  const prefix = packageName ? `.${packageName}` : "";

  function visitMsg(parentPrefix: string, msg: Record<string, unknown>): void {
    const fqn = `${parentPrefix}.${String(msg.name)}`;
    out.add(fqn);
    const nestedMsgs = (msg.nestedType as Record<string, unknown>[] | undefined) ?? [];
    for (const nm of nestedMsgs) {
      visitMsg(fqn, nm);
    }
    const nestedEnums = (msg.enumType as Record<string, unknown>[] | undefined) ?? [];
    for (const ne of nestedEnums) {
      out.add(`${fqn}.${String(ne.name)}`);
    }
  }

  for (const en of enums) {
    out.add(`${prefix}.${String(en.name)}`);
  }
  for (const msg of messages) {
    visitMsg(prefix, msg);
  }
  return out;
}

/**
 * 将 `.proto` 源码编译为符合 protoc 规范、可被 Rust 侧 `prost-reflect`
 * 动态 DescriptorPool 直接加载的二进制 `FileDescriptorSet`。
 */
export function compileProtoSources(
  sources: ProtoSourceFile[],
  options: CompileOptions = {},
): CompileResult {
  if (sources.length === 0) {
    throw new Error("未提供任何可供编译的 .proto 源码文件");
  }

  const metadataList = sources.map((s) => parseSingleFileMetadata(s));
  const sortedMeta = topologicalSortFiles(metadataList);
  const sourceByName = new Map(sources.map((s) => [s.name, s]));

  // 按拓扑顺序将全部文件解析至同一个 protobuf.Root（保留原始字段名大小写 keepCase: true）
  const root = new protobuf.Root();
  for (const meta of sortedMeta) {
    const src = sourceByName.get(meta.name)!;
    protobuf.parse(src.content, root, {
      keepCase: true,
      alternateCommentMode: true,
    });
  }
  root.resolveAll();

  const fileDescriptors: Record<string, unknown>[] = [];
  const symbolsByFile = new Map<string, Set<string>>();
  const allMessagesNoDot = new Set<string>();
  let totalMessages = 0;
  let totalEnums = 0;
  const warnings: string[] = [];

  for (const meta of sortedMeta) {
    const container: protobuf.NamespaceBase = meta.packageName
      ? (root.lookup(meta.packageName) as protobuf.NamespaceBase)
      : root;

    const referencedTypes = new Set<string>();
    const messageType: Record<string, unknown>[] = [];
    const enumType: Record<string, unknown>[] = [];

    for (const enumName of meta.topLevelEnumNames) {
      const en = container.get(enumName);
      if (en instanceof protobuf.Enum) {
        enumType.push(buildEnumDescriptor(en));
        totalEnums++;
      }
    }

    for (const msgName of meta.topLevelMessageNames) {
      const msg = container.get(msgName);
      if (msg instanceof protobuf.Type) {
        messageType.push(buildMessageDescriptor(msg, referencedTypes));
        totalMessages++;
        const fqnNoDot = msg.fullName.replace(/^\./, "");
        allMessagesNoDot.add(fqnNoDot);
      }
    }

    const definedHere = collectDefinedSymbolsInFile(meta.packageName, messageType, enumType);
    symbolsByFile.set(meta.name, definedHere);

    // 确保每个引用的外部符号都已在声明的依赖文件中定义
    const depSet = new Set(meta.imports);
    for (const refType of referencedTypes) {
      if (definedHere.has(refType)) continue;
      let foundInDep = false;
      for (const dep of depSet) {
        if (symbolsByFile.get(dep)?.has(refType)) {
          foundInDep = true;
          break;
        }
      }
      if (!foundInDep) {
        // 若该符号定义在更早的文件中，自动补齐隐式依赖并记录告警
        for (const [prevFile, prevSymbols] of symbolsByFile) {
          if (prevFile !== meta.name && prevSymbols.has(refType)) {
            depSet.add(prevFile);
            foundInDep = true;
            warnings.push(
              `已为 "${meta.name}" 自动补充隐式依赖 "${prevFile}"（用于解析符号 "${refType}"）`,
            );
            break;
          }
        }
      }
      if (!foundInDep) {
        throw new Error(
          `文件 "${meta.name}" 引用的符号 "${refType}" 未在本文件及其依赖中定义`,
        );
      }
    }

    const fileProto: Record<string, unknown> = {
      name: meta.name,
      syntax: "proto3",
      messageType,
      enumType,
    };
    if (meta.packageName) {
      fileProto.package = meta.packageName;
    }
    if (depSet.size > 0) {
      fileProto.dependency = [...depSet].sort();
    }

    fileDescriptors.push(fileProto);
  }

  const fdsMessage = descriptorNs.FileDescriptorSet.fromObject({
    file: fileDescriptors,
  });
  const verifyErr = descriptorNs.FileDescriptorSet.verify(fdsMessage);
  if (verifyErr) {
    throw new Error(`FileDescriptorSet 校验失败：${verifyErr}`);
  }

  const encoded = descriptorNs.FileDescriptorSet.encode(fdsMessage).finish();
  const descriptorBytes = new Uint8Array(encoded.buffer, encoded.byteOffset, encoded.byteLength);

  // 通过原生 FileDescriptorSet 解码与 protobuf.Root.fromDescriptor 进行二进制往返自检
  const decodedCheck = descriptorNs.FileDescriptorSet.decode(descriptorBytes);
  const decodedFiles = (decodedCheck as unknown as { file?: unknown[] }).file ?? [];
  if (decodedFiles.length !== fileDescriptors.length) {
    throw new Error(
      `二进制往返校验不匹配：预期 ${fileDescriptors.length} 个文件，实际解码 ${decodedFiles.length} 个`,
    );
  }
  const roundTrippedRoot = protobuf.Root.fromDescriptor(descriptorBytes, { keepCase: true });
  roundTrippedRoot.resolveAll();

  // 若传入 cmd_map.json，则进行交叉校验
  let validatedCommands = 0;
  if (options.cmdMap) {
    validateCmdMapAgainstMessages(options.cmdMap, allMessagesNoDot);
    validatedCommands = options.cmdMap.commands.length;
  }

  return {
    descriptorBytes,
    fileCount: fileDescriptors.length,
    messageCount: totalMessages,
    enumCount: totalEnums,
    validatedCommands,
    warnings,
  };
}

/**
 * 将二进制 FileDescriptorSet 解码为结构化普通 JS 对象，便于检查与差异比对。
 */
export function decodeDescriptorSetBytes(bytes: Uint8Array): {
  file: Array<{
    name?: string;
    package?: string;
    syntax?: string;
    dependency?: string[];
    messageType?: Array<Record<string, unknown>>;
    enumType?: Array<Record<string, unknown>>;
  }>;
} {
  const msg = descriptorNs.FileDescriptorSet.decode(bytes);
  return descriptorNs.FileDescriptorSet.toObject(msg, {
    arrays: true,
    defaults: false,
  }) as {
    file: Array<{
      name?: string;
      package?: string;
      syntax?: string;
      dependency?: string[];
      messageType?: Array<Record<string, unknown>>;
      enumType?: Array<Record<string, unknown>>;
    }>;
  };
}

/**
 * 校验 cmd_map.json 中的命令唯一性，并确保所有引用的消息均存在于 descriptor.bin 中。
 */
export function validateCmdMapAgainstMessages(
  cmdMap: CmdMapFile,
  availableMessagesNoDot: ReadonlySet<string>,
): void {
  const seenCmds = new Set<number>();
  const seenNames = new Set<string>();
  const errors: string[] = [];

  for (const entry of cmdMap.commands) {
    if (!Number.isInteger(entry.cmd) || entry.cmd <= 0) {
      errors.push(`命令 "${entry.name}" 的 cmd 编号非法：${entry.cmd}`);
    }
    if (seenCmds.has(entry.cmd)) {
      errors.push(`存在重复的命令编号 ${entry.cmd}（命令 "${entry.name}"）`);
    }
    seenCmds.add(entry.cmd);

    if (!entry.name.trim()) {
      errors.push(`编号为 ${entry.cmd} 的命令缺少名称`);
    }
    if (seenNames.has(entry.name)) {
      errors.push(`存在重复的命令名称 "${entry.name}"`);
    }
    seenNames.add(entry.name);

    const reqName = entry.request_type.replace(/^\./, "");
    if (!availableMessagesNoDot.has(reqName)) {
      errors.push(
        `命令 "${entry.name}"（cmd ${entry.cmd}）引用了缺失的 request_type "${entry.request_type}"`,
      );
    }

    if (entry.response_type !== null) {
      const resName = entry.response_type.replace(/^\./, "");
      if (!availableMessagesNoDot.has(resName)) {
        errors.push(
          `命令 "${entry.name}"（cmd ${entry.cmd}）引用了缺失的 response_type "${entry.response_type}"`,
        );
      }
    }
  }

  if (errors.length > 0) {
    throw new Error(`cmd_map.json 校验失败：\n- ${errors.join("\n- ")}`);
  }
}

/**
 * 便捷入口：编译磁盘上的单个 `.proto` 文件或整个目录。
 */
export async function compileProtoDirectory(
  inputPath: string,
  options: CompileOptions & { protoRoot?: string } = {},
): Promise<CompileResult> {
  const sources = await loadProtoSources(inputPath, options.protoRoot);
  return compileProtoSources(sources, options);
}
