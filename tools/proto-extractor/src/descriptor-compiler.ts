import { readdir, readFile, stat } from "node:fs/promises";
import path from "node:path";
import protobuf from "protobufjs";
import descriptorExt from "protobufjs/ext/descriptor.js";
import type { CmdMapFile, CompileResult } from "./types.ts";

export interface ProtoSourceFile {
  /** Normalized POSIX path used as FileDescriptorProto.name (e.g. "larkport/im/v1/common.proto") */
  name: string;
  content: string;
}

export interface CompileOptions {
  /** Optional cmd_map.json to cross-validate against compiled FileDescriptorSet */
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
 * Exact protoc ToJsonName() lowerCamelCase conversion.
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
 * Load all `.proto` files from a file or directory, preserving POSIX relative paths.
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
    throw new Error(`Proto input path is neither a file nor a directory: ${resolved}`);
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
      throw new Error(`Duplicate proto file name: ${f.name}`);
    }
    byName.set(f.name, f);
  }

  // Validate all imports exist in the input file set
  for (const f of files) {
    for (const imp of f.imports) {
      if (!byName.has(imp)) {
        throw new Error(`Proto file "${f.name}" imports missing file "${imp}"`);
      }
    }
  }

  const state = new Map<string, "visiting" | "visited">();
  const ordered: ParsedFileMetadata[] = [];

  function visit(name: string, chain: string[]): void {
    const s = state.get(name);
    if (s === "visited") return;
    if (s === "visiting") {
      throw new Error(`Circular proto import detected: ${[...chain, name].join(" -> ")}`);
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
      `Unresolved type "${field.type}" on field "${field.parent?.fullName ?? ""}.${field.name}"`,
    );
  }
  if (resolved instanceof protobuf.Type) {
    return { type: 11, typeName: resolved.fullName };
  }
  if (resolved instanceof protobuf.Enum) {
    return { type: 14, typeName: resolved.fullName };
  }
  throw new Error(
    `Unsupported resolved type kind for "${field.type}" on field "${field.name}"`,
  );
}

function buildEnumDescriptor(en: protobuf.Enum): Record<string, unknown> {
  const entries = Object.entries(en.values);
  if (entries.length === 0) {
    throw new Error(`Enum "${en.fullName}" must declare at least one value`);
  }

  const allowAlias = Boolean(en.options?.allow_alias);
  // Ensure the 0 value is placed first (strict proto3 requirement enforced by prost-reflect)
  const zeroEntry = entries.find(([, num]) => num === 0);
  if (!zeroEntry) {
    throw new Error(
      `Proto3 enum "${en.fullName}" must define an enum value with number 0`,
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
        `Duplicate enum value number ${number} in "${en.fullName}" without allow_alias`,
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

  // Map oneof name -> index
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
        `Invalid field number ${field.id} on "${type.fullName}.${field.name}"`,
      );
    }
    if (seenNumbers.has(field.id)) {
      throw new Error(
        `Duplicate field number ${field.id} in message "${type.fullName}"`,
      );
    }
    seenNumbers.add(field.id);

    const jsonName = toProtoJsonName(field.name);

    if (field instanceof protobuf.MapField) {
      const mapField = field;
      const keyTypeNum = SCALAR_TYPE_NUMBERS[mapField.keyType];
      if (keyTypeNum === undefined) {
        throw new Error(
          `Invalid map key type "${mapField.keyType}" on "${type.fullName}.${field.name}"`,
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
        label: 3, // LABEL_REPEATED
        type: 11, // TYPE_MESSAGE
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

    // Only emit FieldOptions when actually present and valid for the field type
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
 * Compile `.proto` source files into a protoc-compliant binary `FileDescriptorSet`
 * compatible with Rust's `prost-reflect` dynamic DescriptorPool.
 */
export function compileProtoSources(
  sources: ProtoSourceFile[],
  options: CompileOptions = {},
): CompileResult {
  if (sources.length === 0) {
    throw new Error("No .proto source files provided for compilation");
  }

  const metadataList = sources.map((s) => parseSingleFileMetadata(s));
  const sortedMeta = topologicalSortFiles(metadataList);
  const sourceByName = new Map(sources.map((s) => [s.name, s]));

  // Parse all files into a unified protobuf.Root (in topological order) with keepCase: true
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

    // Ensure every referenced external symbol is available in declared dependencies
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
        // Check if defined in an earlier file and add missing dependency automatically
        for (const [prevFile, prevSymbols] of symbolsByFile) {
          if (prevFile !== meta.name && prevSymbols.has(refType)) {
            depSet.add(prevFile);
            foundInDep = true;
            warnings.push(
              `Added implicit dependency "${prevFile}" to "${meta.name}" for symbol "${refType}"`,
            );
            break;
          }
        }
      }
      if (!foundInDep) {
        throw new Error(
          `File "${meta.name}" references symbol "${refType}" which is not defined in this file or its dependencies`,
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
    throw new Error(`FileDescriptorSet verification failed: ${verifyErr}`);
  }

  const encoded = descriptorNs.FileDescriptorSet.encode(fdsMessage).finish();
  const descriptorBytes = new Uint8Array(encoded.buffer, encoded.byteOffset, encoded.byteLength);

  // Self-verify binary round-trip via both raw FileDescriptorSet decode and protobuf.Root.fromDescriptor
  const decodedCheck = descriptorNs.FileDescriptorSet.decode(descriptorBytes);
  const decodedFiles = (decodedCheck as unknown as { file?: unknown[] }).file ?? [];
  if (decodedFiles.length !== fileDescriptors.length) {
    throw new Error(
      `Binary round-trip mismatch: expected ${fileDescriptors.length} files, decoded ${decodedFiles.length}`,
    );
  }
  const roundTrippedRoot = protobuf.Root.fromDescriptor(descriptorBytes, { keepCase: true });
  roundTrippedRoot.resolveAll();

  // Cross-validate cmd_map.json if provided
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
 * Decode a binary FileDescriptorSet into a structured plain JS object for inspection/diffing.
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
 * Validate cmd_map.json uniqueness and ensure every referenced message exists in descriptor.bin.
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
      errors.push(`Command "${entry.name}" has invalid cmd id: ${entry.cmd}`);
    }
    if (seenCmds.has(entry.cmd)) {
      errors.push(`Duplicate command id ${entry.cmd} (command "${entry.name}")`);
    }
    seenCmds.add(entry.cmd);

    if (!entry.name.trim()) {
      errors.push(`Command with id ${entry.cmd} has empty name`);
    }
    if (seenNames.has(entry.name)) {
      errors.push(`Duplicate command name "${entry.name}"`);
    }
    seenNames.add(entry.name);

    const reqName = entry.request_type.replace(/^\./, "");
    if (!availableMessagesNoDot.has(reqName)) {
      errors.push(
        `Command "${entry.name}" (cmd ${entry.cmd}) references missing request_type "${entry.request_type}"`,
      );
    }

    if (entry.response_type !== null) {
      const resName = entry.response_type.replace(/^\./, "");
      if (!availableMessagesNoDot.has(resName)) {
        errors.push(
          `Command "${entry.name}" (cmd ${entry.cmd}) references missing response_type "${entry.response_type}"`,
        );
      }
    }
  }

  if (errors.length > 0) {
    throw new Error(`cmd_map.json validation failed:\n- ${errors.join("\n- ")}`);
  }
}

/**
 * Convenience helper: compile a directory or file of `.proto` sources on disk.
 */
export async function compileProtoDirectory(
  inputPath: string,
  options: CompileOptions & { protoRoot?: string } = {},
): Promise<CompileResult> {
  const sources = await loadProtoSources(inputPath, options.protoRoot);
  return compileProtoSources(sources, options);
}
