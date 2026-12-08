import {
  PROTO_SCALAR_TYPES,
  type CmdMapFile,
  type CommandDirection,
  type CommandEntry,
  type ExtractedCommandRaw,
  type ExtractionReport,
  type ProtoEnumIR,
  type ProtoFieldIR,
  type ProtoFileIR,
  type ProtoMessageIR,
} from "./types.ts";
import { toSnakeCase } from "./ast-extractor.ts";

export interface NormalizedProtoFile {
  relativePath: string;
  packageName: string;
  content: string;
}

export interface NormalizeOptions {
  defaultPackage?: string;
  descriptorFileName?: string;
  baselineCmdMap?: CmdMapFile;
  /** Replace unresolved custom message/enum field types with bytes + comment instead of keeping dangling refs */
  degradeUnresolvedTypes?: boolean;
}

const DEFAULT_PACKAGE = "larkport.im.v1";

function isScalar(typeName: string): boolean {
  return (PROTO_SCALAR_TYPES as ReadonlySet<string>).has(typeName);
}

function sanitizeIdentifier(name: string, fallback: string): string {
  let clean = name.replace(/[^A-Za-z0-9_]/g, "_");
  if (!clean) clean = fallback;
  if (/^[0-9]/.test(clean)) clean = `_${clean}`;
  return clean;
}

function collectDefinedSymbols(files: ProtoFileIR[]): Set<string> {
  const symbols = new Set<string>();

  function visitMessage(pkg: string, prefix: string, msg: ProtoMessageIR): void {
    const fqn = prefix ? `${prefix}.${msg.name}` : msg.name;
    symbols.add(msg.name);
    symbols.add(fqn);
    symbols.add(`${pkg}.${fqn}`);
    symbols.add(`.${pkg}.${fqn}`);
    for (const nestedEnum of msg.nestedEnums ?? []) {
      const eFqn = `${fqn}.${nestedEnum.name}`;
      symbols.add(nestedEnum.name);
      symbols.add(eFqn);
      symbols.add(`${pkg}.${eFqn}`);
      symbols.add(`.${pkg}.${eFqn}`);
    }
    for (const nestedMsg of msg.nestedMessages ?? []) {
      visitMessage(pkg, fqn, nestedMsg);
    }
  }

  for (const file of files) {
    for (const en of file.enums) {
      symbols.add(en.name);
      symbols.add(`${file.packageName}.${en.name}`);
      symbols.add(`.${file.packageName}.${en.name}`);
    }
    for (const msg of file.messages) {
      visitMessage(file.packageName, "", msg);
    }
  }

  return symbols;
}

function normalizeEnum(en: ProtoEnumIR): ProtoEnumIR {
  const seenNumbers = new Set<number>();
  const seenNames = new Set<string>();
  const values = [];

  for (const v of en.values) {
    const cleanName = sanitizeIdentifier(v.name, `VALUE_${Math.abs(v.number)}`);
    if (seenNames.has(cleanName)) continue;
    if (!en.allowAlias && seenNumbers.has(v.number)) continue;
    seenNames.add(cleanName);
    seenNumbers.add(v.number);
    values.push({ name: cleanName, number: v.number });
  }

  // Proto3 requires first enum value to be 0
  const zeroIdx = values.findIndex((v) => v.number === 0);
  if (zeroIdx === -1) {
    const prefix = toSnakeCase(en.name).toUpperCase();
    values.unshift({ name: `${prefix}_UNSPECIFIED`, number: 0 });
  } else if (zeroIdx > 0) {
    const [zeroVal] = values.splice(zeroIdx, 1);
    if (zeroVal) values.unshift(zeroVal);
  }

  return {
    name: sanitizeIdentifier(en.name, "UnknownEnum"),
    values,
    ...(en.allowAlias ? { allowAlias: true } : {}),
  };
}

function formatEnum(en: ProtoEnumIR, indent: string): string[] {
  const normalized = normalizeEnum(en);
  const lines: string[] = [`${indent}enum ${normalized.name} {`];
  if (normalized.allowAlias) {
    lines.push(`${indent}  option allow_alias = true;`);
  }
  for (const val of normalized.values) {
    lines.push(`${indent}  ${val.name} = ${val.number};`);
  }
  lines.push(`${indent}}`);
  return lines;
}

function formatField(
  field: ProtoFieldIR,
  indent: string,
  knownSymbols: Set<string>,
  degradeUnresolved: boolean,
): string {
  const fieldName = sanitizeIdentifier(field.name, `field_${field.number}`);
  let fieldType = field.type;
  let comment = "";

  if (!isScalar(fieldType) && degradeUnresolved && !knownSymbols.has(fieldType)) {
    comment = ` // unresolved type: ${fieldType}`;
    fieldType = "bytes";
  }

  if (field.rule === "map") {
    const keyType = field.keyType ?? "string";
    return `${indent}map<${keyType}, ${fieldType}> ${fieldName} = ${field.number};${comment}`;
  }
  if (field.rule === "repeated") {
    return `${indent}repeated ${fieldType} ${fieldName} = ${field.number};${comment}`;
  }
  if (field.proto3Optional && !field.oneof) {
    return `${indent}optional ${fieldType} ${fieldName} = ${field.number};${comment}`;
  }
  return `${indent}${fieldType} ${fieldName} = ${field.number};${comment}`;
}

function formatMessage(
  msg: ProtoMessageIR,
  indent: string,
  knownSymbols: Set<string>,
  degradeUnresolved: boolean,
): string[] {
  const lines: string[] = [`${indent}message ${sanitizeIdentifier(msg.name, "UnknownMessage")} {`];

  const nestedEnums = [...(msg.nestedEnums ?? [])].sort((a, b) => a.name.localeCompare(b.name));
  for (const nestedEnum of nestedEnums) {
    lines.push(...formatEnum(nestedEnum, `${indent}  `));
    lines.push("");
  }

  const nestedMsgs = [...(msg.nestedMessages ?? [])].sort((a, b) => a.name.localeCompare(b.name));
  for (const nestedMsg of nestedMsgs) {
    lines.push(...formatMessage(nestedMsg, `${indent}  `, knownSymbols, degradeUnresolved));
    lines.push("");
  }

  // Deduplicate fields by number and skip reserved protobuf tag range 19000..19999
  const seenNumbers = new Set<number>();
  const seenNames = new Set<string>();
  const cleanFields = [...msg.fields]
    .filter((f) => f.number >= 1 && f.number <= 536_870_911 && (f.number < 19000 || f.number > 19999))
    .sort((a, b) => a.number - b.number)
    .filter((f) => {
      const name = sanitizeIdentifier(f.name, `field_${f.number}`);
      if (seenNumbers.has(f.number) || seenNames.has(name)) return false;
      seenNumbers.add(f.number);
      seenNames.add(name);
      return true;
    });

  const oneofGroups = new Map<string, ProtoFieldIR[]>();
  const regularFields: ProtoFieldIR[] = [];

  for (const f of cleanFields) {
    if (f.oneof && !f.proto3Optional) {
      const list = oneofGroups.get(f.oneof) ?? [];
      list.push(f);
      oneofGroups.set(f.oneof, list);
    } else {
      regularFields.push(f);
    }
  }

  for (const field of regularFields) {
    lines.push(formatField(field, `${indent}  `, knownSymbols, degradeUnresolved));
  }

  for (const [groupName, members] of oneofGroups) {
    lines.push(`${indent}  oneof ${sanitizeIdentifier(groupName, "choice")} {`);
    for (const member of members) {
      lines.push(formatField({ ...member, rule: "optional" }, `${indent}    `, knownSymbols, degradeUnresolved));
    }
    lines.push(`${indent}  }`);
  }

  // Trim trailing empty line inside message block
  if (lines[lines.length - 1] === "") {
    lines.pop();
  }
  lines.push(`${indent}}`);
  return lines;
}

/**
 * Render an extracted ProtoFileIR collection into clean, deterministic proto3 files.
 */
export function renderNormalizedProtoFiles(
  files: ProtoFileIR[],
  options: NormalizeOptions = {},
): NormalizedProtoFile[] {
  const degradeUnresolved = options.degradeUnresolvedTypes ?? true;
  const knownSymbols = collectDefinedSymbols(files);
  const sortedFiles = [...files].sort((a, b) => a.fileName.localeCompare(b.fileName));

  return sortedFiles.map((file) => {
    const lines: string[] = [
      "// Generated by @larkport/proto-extractor (clean-room normalizer)",
      'syntax = "proto3";',
      "",
      `package ${file.packageName};`,
      "",
    ];

    const imports = [...new Set(file.imports)].sort();
    if (imports.length > 0) {
      for (const imp of imports) {
        lines.push(`import "${imp}";`);
      }
      lines.push("");
    }

    const sortedEnums = [...file.enums].sort((a, b) => a.name.localeCompare(b.name));
    for (const en of sortedEnums) {
      lines.push(...formatEnum(en, ""));
      lines.push("");
    }

    const sortedMsgs = [...file.messages].sort((a, b) => a.name.localeCompare(b.name));
    for (const msg of sortedMsgs) {
      lines.push(...formatMessage(msg, "", knownSymbols, degradeUnresolved));
      lines.push("");
    }

    return {
      relativePath: file.fileName,
      packageName: file.packageName,
      content: `${lines.join("\n").trimEnd()}\n`,
    };
  });
}

function inferDirectionAndCategory(name: string): { direction: CommandDirection; category: string } {
  if (/^(Ack|Ping|Heartbeat)$/i.test(name)) {
    return { direction: "control", category: "control" };
  }
  if (/^Push/i.test(name)) {
    return { direction: "push", category: "push" };
  }
  if (/Reaction/i.test(name)) {
    return { direction: "rpc", category: "reaction" };
  }
  if (/Feed/i.test(name)) {
    return { direction: "rpc", category: "feed" };
  }
  if (/Chatter/i.test(name)) {
    return { direction: "rpc", category: "chatter" };
  }
  if (/Chat/i.test(name)) {
    return { direction: "rpc", category: "chat" };
  }
  if (/Search/i.test(name)) {
    return { direction: "rpc", category: "search" };
  }
  if (/^Pull/i.test(name)) {
    return { direction: "rpc", category: "pull" };
  }
  return { direction: "rpc", category: "message" };
}

function qualifyTypeName(
  rawType: string | undefined,
  defaultPackage: string,
  knownMessageFqns: Map<string, string>,
): string | undefined {
  if (!rawType) return undefined;
  const trimmed = rawType.replace(/^\./, "");
  if (knownMessageFqns.has(trimmed)) {
    return knownMessageFqns.get(trimmed);
  }
  const shortName = trimmed.includes(".") ? trimmed.slice(trimmed.lastIndexOf(".") + 1) : trimmed;
  if (knownMessageFqns.has(shortName)) {
    return knownMessageFqns.get(shortName);
  }
  if (trimmed.includes(".")) return trimmed;
  return `${defaultPackage}.${shortName}`;
}

function buildAliases(name: string, category: string, requestShortName: string): string[] {
  const aliases = new Set<string>();
  const prefixMap: Record<string, string> = {
    message: "messages",
    push: "messages",
    pull: "messages",
    chat: "chats",
    chatter: "chatters",
    reaction: "reactions",
    feed: "feed",
    search: "search",
    control: "control",
  };
  const domain = prefixMap[category] ?? "im";
  aliases.add(`${domain}.${requestShortName}`);
  aliases.add(requestShortName);
  aliases.add(`${domain}.${name}`);
  return [...aliases];
}

/**
 * Normalize extracted commands + optional baseline into a canonical CmdMapFile.
 */
export function buildNormalizedCmdMap(
  report: ExtractionReport,
  options: NormalizeOptions = {},
): CmdMapFile {
  const defaultPackage = options.defaultPackage ?? DEFAULT_PACKAGE;
  const descriptorFile = options.descriptorFileName ?? "descriptor.bin";

  const knownMessageFqns = new Map<string, string>();
  for (const file of report.packages.values()) {
    for (const msg of file.messages) {
      const fqn = `${file.packageName}.${msg.name}`;
      knownMessageFqns.set(fqn, fqn);
      knownMessageFqns.set(msg.name, fqn);
    }
  }

  const byName = new Map<string, CommandEntry>();

  if (options.baselineCmdMap) {
    for (const entry of options.baselineCmdMap.commands) {
      byName.set(entry.name, {
        ...entry,
        aliases: [...entry.aliases],
        source: entry.source ?? "baseline",
      });
    }
  }

  const mergeOne = (raw: ExtractedCommandRaw): void => {
    const existing = byName.get(raw.normalizedName);
    const { direction, category } = inferDirectionAndCategory(raw.normalizedName);
    const reqDefault = `${raw.normalizedName}Request`;
    const resDefault = direction === "push" || raw.normalizedName === "Ack" ? null : `${raw.normalizedName}Response`;

    const requestType =
      qualifyTypeName(raw.requestType, defaultPackage, knownMessageFqns) ??
      existing?.request_type ??
      qualifyTypeName(reqDefault, defaultPackage, knownMessageFqns) ??
      `${defaultPackage}.${reqDefault}`;

    let responseType: string | null;
    if (raw.responseType === null) {
      responseType = null;
    } else if (raw.responseType !== undefined) {
      responseType = qualifyTypeName(raw.responseType, defaultPackage, knownMessageFqns) ?? null;
    } else if (existing) {
      responseType = existing.response_type;
    } else if (resDefault) {
      responseType = qualifyTypeName(resDefault, defaultPackage, knownMessageFqns) ?? `${defaultPackage}.${resDefault}`;
    } else {
      responseType = null;
    }

    const reqShort = requestType.includes(".") ? requestType.slice(requestType.lastIndexOf(".") + 1) : requestType;
    const aliases = existing
      ? [...new Set([...existing.aliases, ...buildAliases(raw.normalizedName, existing.category, reqShort)])]
      : buildAliases(raw.normalizedName, category, reqShort);

    byName.set(raw.normalizedName, {
      cmd: raw.cmd,
      name: raw.normalizedName,
      aliases,
      direction: existing?.direction ?? direction,
      category: existing?.category ?? category,
      request_type: requestType,
      response_type: responseType,
      description: existing?.description ?? `Extracted IM gateway command ${raw.normalizedName}`,
      source: existing ? "merged" : "extracted",
    });
  };

  for (const cmd of report.commands) {
    mergeOne(cmd);
  }

  const commands = [...byName.values()].sort((a, b) => a.cmd - b.cmd || a.name.localeCompare(b.name));

  return {
    schema_version: 1,
    generator: "@larkport/proto-extractor",
    descriptor_file: descriptorFile,
    default_package: defaultPackage,
    commands,
  };
}
