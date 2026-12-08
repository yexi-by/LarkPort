import * as acorn from "acorn";
import * as walk from "acorn-walk";
import {
  PROTO_SCALAR_TYPES,
  type ExtractedCommandRaw,
  type ExtractionReport,
  type ProtoEnumIR,
  type ProtoEnumValueIR,
  type ProtoFieldIR,
  type ProtoFileIR,
  type ProtoMessageIR,
  type ProtoScalarType,
} from "./types.ts";

export interface SourceUnit {
  sourceName: string;
  code: string;
}

export interface ExtractOptions {
  defaultPackage?: string;
}

const DEFAULT_PACKAGE = "larkport.im.v1";

const COMMAND_PREFIX_RE =
  /^(PUT|PUSH|PULL|GET|MGET|DELETE|REMOVE|CREATE|UPDATE|PATCH|SEARCH|SYNC|SEND|RECALL|ACK|PING|HEARTBEAT|BATCH|SUBSCRIBE|UNSUBSCRIBE)_?/i;

const KNOWN_COMMAND_NAMES = new Set([
  "ACK",
  "PING",
  "HEARTBEAT",
  "PUT_MESSAGE",
  "PUSH_MESSAGES",
  "PUSH_BATCH_COPY_MESSAGES",
  "PUSH_SID",
  "PULL_PACKETS_BY_SIDS",
  "PULL_MESSAGES_BY_IDS",
  "PULL_MESSAGES_BY_POSITIONS",
  "PULL_CHATS_BY_IDS",
  "PULL_FEED_CARDS",
  "PULL_CHATTERS_BY_IDS",
  "PULL_CHAT_MEMBERS",
  "DELETE_MESSAGE",
  "PUT_REACTION",
  "DELETE_REACTION",
  "PUT_TRANSMIT_MESSAGE",
  "PUT_MERGE_FORWARD_MESSAGE",
  "PUT_READ_MESSAGES",
  "SEARCH",
  "CREATE_CHAT",
  "UPDATE_CHAT",
]);

const READER_METHOD_TO_PROTO_TYPE: Record<string, ProtoScalarType> = {
  double: "double",
  float: "float",
  int64: "int64",
  uint64: "uint64",
  int32: "int32",
  fixed64: "fixed64",
  fixed32: "fixed32",
  bool: "bool",
  string: "string",
  bytes: "bytes",
  uint32: "uint32",
  sfixed32: "sfixed32",
  sfixed64: "sfixed64",
  sint32: "sint32",
  sint64: "sint64",
};

/**
 * Convert camelCase / PascalCase / SCREAMING_SNAKE_CASE identifiers to proto snake_case.
 */
export function toSnakeCase(input: string): string {
  const cleaned = input.replace(/[^A-Za-z0-9_]/g, "_");
  if (/^[A-Z0-9_]+$/.test(cleaned)) {
    return cleaned.toLowerCase().replace(/^_+|_+$/g, "");
  }
  return cleaned
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1_$2")
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .replace(/_+/g, "_")
    .replace(/^_+|_+$/g, "")
    .toLowerCase();
}

/**
 * Normalize command names like PUT_MESSAGE or put_message or PutMessage -> PutMessage.
 */
export function normalizeCommandName(rawName: string): string {
  const trimmed = rawName.trim();
  if (!trimmed) return trimmed;
  if (trimmed.includes("_") || /^[A-Z0-9]+$/.test(trimmed)) {
    return trimmed
      .toLowerCase()
      .split(/_+/)
      .filter(Boolean)
      .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
      .join("");
  }
  return trimmed.charAt(0).toUpperCase() + trimmed.slice(1);
}

function isProtoScalar(t: string): t is ProtoScalarType {
  return (PROTO_SCALAR_TYPES as ReadonlySet<string>).has(t);
}

function parseJsAst(code: string): { ast: acorn.Program | null; warning?: string } {
  try {
    return {
      ast: acorn.parse(code, {
        ecmaVersion: "latest",
        sourceType: "module",
        allowHashBang: true,
      }),
    };
  } catch (moduleErr) {
    try {
      return {
        ast: acorn.parse(code, {
          ecmaVersion: "latest",
          sourceType: "script",
          allowHashBang: true,
        }),
      };
    } catch (scriptErr) {
      const msg =
        scriptErr instanceof Error
          ? scriptErr.message
          : moduleErr instanceof Error
            ? moduleErr.message
            : String(scriptErr);
      return { ast: null, warning: msg };
    }
  }
}

function getPropertyKeyName(key: acorn.Expression | acorn.PrivateIdentifier, computed: boolean): string | null {
  if (!computed && key.type === "Identifier") {
    return key.name;
  }
  if (key.type === "Literal" && (typeof key.value === "string" || typeof key.value === "number")) {
    return String(key.value);
  }
  return null;
}

function extractNumericLiteral(node: acorn.Expression | acorn.SpreadElement | null | undefined): number | null {
  if (!node) return null;
  if (node.type === "Literal" && typeof node.value === "number") {
    return node.value;
  }
  if (node.type === "UnaryExpression" && node.operator === "-" && node.argument.type === "Literal" && typeof node.argument.value === "number") {
    return -node.argument.value;
  }
  if (node.type === "UnaryExpression" && node.operator === "+" && node.argument.type === "Literal" && typeof node.argument.value === "number") {
    return node.argument.value;
  }
  return null;
}

function extractStringLiteral(node: acorn.Expression | acorn.SpreadElement | null | undefined): string | null {
  if (!node) return null;
  if (node.type === "Literal" && typeof node.value === "string") {
    return node.value;
  }
  if (node.type === "TemplateLiteral" && node.expressions.length === 0 && node.quasis.length === 1) {
    return node.quasis[0]?.value.cooked ?? node.quasis[0]?.value.raw ?? null;
  }
  return null;
}

type StaticJsonValue =
  | string
  | number
  | boolean
  | null
  | StaticJsonValue[]
  | { [key: string]: StaticJsonValue };

function extractStaticValue(node: acorn.Expression | acorn.SpreadElement): StaticJsonValue | undefined {
  if (node.type === "Literal") {
    if (
      typeof node.value === "string" ||
      typeof node.value === "number" ||
      typeof node.value === "boolean" ||
      node.value === null
    ) {
      return node.value;
    }
    return undefined;
  }
  if (node.type === "UnaryExpression") {
    const num = extractNumericLiteral(node);
    if (num !== null) return num;
    if (node.operator === "!" && node.argument.type === "Literal") {
      return !node.argument.value;
    }
    return undefined;
  }
  if (node.type === "ArrayExpression") {
    const items: StaticJsonValue[] = [];
    for (const elem of node.elements) {
      if (!elem || elem.type === "SpreadElement") return undefined;
      const v = extractStaticValue(elem);
      if (v === undefined) return undefined;
      items.push(v);
    }
    return items;
  }
  if (node.type === "ObjectExpression") {
    const obj: Record<string, StaticJsonValue> = {};
    for (const prop of node.properties) {
      if (prop.type !== "Property") return undefined;
      const key = getPropertyKeyName(prop.key, prop.computed);
      if (key === null) return undefined;
      const val = extractStaticValue(prop.value);
      if (val === undefined) return undefined;
      obj[key] = val;
    }
    return obj;
  }
  return undefined;
}

function isRecord(value: StaticJsonValue | undefined): value is Record<string, StaticJsonValue> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function getOrCreatePackage(packages: Map<string, ProtoFileIR>, packageName: string): ProtoFileIR {
  const pkg = packageName || DEFAULT_PACKAGE;
  let existing = packages.get(pkg);
  if (!existing) {
    existing = {
      fileName: `${pkg.replace(/\./g, "/")}/extracted.proto`,
      packageName: pkg,
      imports: [],
      messages: [],
      enums: [],
    };
    packages.set(pkg, existing);
  }
  return existing;
}

function mergeMessageIntoFile(file: ProtoFileIR, incoming: ProtoMessageIR): void {
  const existing = file.messages.find((m) => m.name === incoming.name);
  if (!existing) {
    file.messages.push(incoming);
    return;
  }
  const byNumber = new Map<number, ProtoFieldIR>();
  for (const field of existing.fields) {
    byNumber.set(field.number, field);
  }
  for (const field of incoming.fields) {
    const current = byNumber.get(field.number);
    if (!current) {
      existing.fields.push(field);
      byNumber.set(field.number, field);
    } else if (current.type === "bytes" && field.type !== "bytes") {
      // Prefer more specific type over raw bytes fallback
      current.type = field.type;
      current.rule = field.rule;
      current.keyType = field.keyType;
    }
  }
  if (incoming.nestedEnums?.length) {
    existing.nestedEnums ??= [];
    for (const en of incoming.nestedEnums) {
      if (!existing.nestedEnums.some((e) => e.name === en.name)) {
        existing.nestedEnums.push(en);
      }
    }
  }
  if (incoming.nestedMessages?.length) {
    existing.nestedMessages ??= [];
    for (const nm of incoming.nestedMessages) {
      if (!existing.nestedMessages.some((m) => m.name === nm.name)) {
        existing.nestedMessages.push(nm);
      }
    }
  }
}

function mergeEnumIntoFile(file: ProtoFileIR, incoming: ProtoEnumIR): void {
  const existing = file.enums.find((e) => e.name === incoming.name);
  if (!existing) {
    file.enums.push(incoming);
    return;
  }
  for (const val of incoming.values) {
    if (!existing.values.some((v) => v.name === val.name)) {
      existing.values.push(val);
    }
  }
}

/**
 * Pattern 1: Parse protobufjs JSON reflection descriptor objects ({ nested: { ... } }).
 */
function parseProtobufJsJsonNode(
  name: string,
  node: Record<string, StaticJsonValue>,
  parentPath: string[],
  packages: Map<string, ProtoFileIR>,
  stats: ExtractionReport["stats"],
  defaultPackage: string,
): ProtoMessageIR | ProtoEnumIR | null {
  // Enum definition: { values: { NAME: number, ... } }
  if (isRecord(node.values) && !isRecord(node.fields)) {
    const values: ProtoEnumValueIR[] = [];
    for (const [valName, valNum] of Object.entries(node.values)) {
      if (typeof valNum === "number" && Number.isInteger(valNum)) {
        values.push({ name: valName, number: valNum });
      }
    }
    if (values.length > 0) {
      values.sort((a, b) => a.number - b.number || a.name.localeCompare(b.name));
      const enumIr: ProtoEnumIR = { name, values };
      if (isRecord(node.options) && node.options.allow_alias === true) {
        enumIr.allowAlias = true;
      }
      stats.enumsExtracted++;
      return enumIr;
    }
  }

  // Message definition: { fields: { fieldName: { id, type, rule?, keyType? } } }
  if (isRecord(node.fields)) {
    const oneofMemberToGroup = new Map<string, string>();
    const oneofs: string[] = [];
    if (isRecord(node.oneofs)) {
      for (const [groupName, groupDef] of Object.entries(node.oneofs)) {
        if (isRecord(groupDef) && Array.isArray(groupDef.oneof)) {
          oneofs.push(groupName);
          for (const member of groupDef.oneof) {
            if (typeof member === "string") {
              oneofMemberToGroup.set(member, groupName);
            }
          }
        }
      }
    }

    const fields: ProtoFieldIR[] = [];
    for (const [rawFieldName, rawFieldDef] of Object.entries(node.fields)) {
      if (!isRecord(rawFieldDef)) continue;
      const id = rawFieldDef.id;
      const type = rawFieldDef.type;
      if (typeof id !== "number" || !Number.isInteger(id) || id <= 0) continue;
      if (typeof type !== "string" || !type) continue;

      const fieldName = toSnakeCase(rawFieldName) || rawFieldName;
      const keyType = typeof rawFieldDef.keyType === "string" && isProtoScalar(rawFieldDef.keyType)
        ? rawFieldDef.keyType
        : undefined;
      const rule =
        keyType !== undefined
          ? "map"
          : rawFieldDef.rule === "repeated"
            ? "repeated"
            : "optional";

      const proto3Optional =
        isRecord(rawFieldDef.options) && rawFieldDef.options.proto3_optional === true;

      const oneof = oneofMemberToGroup.get(rawFieldName) ?? oneofMemberToGroup.get(fieldName);

      fields.push({
        name: fieldName,
        number: id,
        type,
        rule,
        ...(keyType ? { keyType } : {}),
        ...(proto3Optional ? { proto3Optional: true } : {}),
        ...(oneof ? { oneof } : {}),
      });
    }

    fields.sort((a, b) => a.number - b.number);
    const msgIr: ProtoMessageIR = {
      name,
      fields,
      ...(oneofs.length > 0 ? { oneofs } : {}),
    };

    if (isRecord(node.nested)) {
      const nestedMessages: ProtoMessageIR[] = [];
      const nestedEnums: ProtoEnumIR[] = [];
      for (const [childName, childDef] of Object.entries(node.nested)) {
        if (!isRecord(childDef)) continue;
        const parsed = parseProtobufJsJsonNode(
          childName,
          childDef,
          [...parentPath, name],
          packages,
          stats,
          defaultPackage,
        );
        if (parsed) {
          if ("fields" in parsed) {
            nestedMessages.push(parsed);
          } else {
            nestedEnums.push(parsed);
          }
        }
      }
      if (nestedMessages.length > 0) msgIr.nestedMessages = nestedMessages;
      if (nestedEnums.length > 0) msgIr.nestedEnums = nestedEnums;
    }

    stats.jsonReflectionMessages++;
    return msgIr;
  }

  // Namespace container: { nested: { ... } }
  if (isRecord(node.nested)) {
    const nextPath = name ? [...parentPath, name] : [...parentPath];
    const pkgName = nextPath.length > 0 ? nextPath.join(".") : defaultPackage;
    for (const [childName, childDef] of Object.entries(node.nested)) {
      if (!isRecord(childDef)) continue;
      const parsed = parseProtobufJsJsonNode(
        childName,
        childDef,
        nextPath,
        packages,
        stats,
        defaultPackage,
      );
      if (parsed) {
        const file = getOrCreatePackage(packages, pkgName);
        if ("fields" in parsed) {
          mergeMessageIntoFile(file, parsed);
        } else {
          mergeEnumIntoFile(file, parsed);
        }
      }
    }
  }

  return null;
}

function looksLikeProtobufJsRoot(obj: Record<string, StaticJsonValue>): boolean {
  if (!isRecord(obj.nested)) return false;
  const queue: Record<string, StaticJsonValue>[] = [obj.nested];
  let visited = 0;
  while (queue.length > 0 && visited < 200) {
    const current = queue.shift()!;
    visited++;
    for (const val of Object.values(current)) {
      if (!isRecord(val)) continue;
      if (isRecord(val.fields)) {
        // Verify at least one field has numeric id and string type
        for (const f of Object.values(val.fields)) {
          if (isRecord(f) && typeof f.id === "number" && typeof f.type === "string") {
            return true;
          }
        }
      }
      if (isRecord(val.values)) {
        const entries = Object.values(val.values);
        if (entries.length > 0 && entries.every((v) => typeof v === "number")) {
          return true;
        }
      }
      if (isRecord(val.nested)) {
        queue.push(val.nested);
      }
    }
  }
  return false;
}

/**
 * Pattern 2: Extract static protobufjs decode(reader, length) message codecs.
 */
function resolveDottedName(node: acorn.Expression | acorn.Super | acorn.Pattern): string | null {
  if (node.type === "Identifier") {
    return node.name;
  }
  if (node.type === "MemberExpression" && !node.computed) {
    const left = resolveDottedName(node.object);
    const right = node.property.type === "Identifier" ? node.property.name : null;
    if (left && right) return `${left}.${right}`;
  }
  return null;
}

function isWireTagShift(expr: acorn.Expression): boolean {
  return (
    expr.type === "BinaryExpression" &&
    (expr.operator === ">>>" || expr.operator === ">>") &&
    extractNumericLiteral(expr.right) === 3
  );
}

function inferTypeFromReaderCall(expr: acorn.Expression): { type: string; isMessage: boolean } | null {
  // Handle e.g. `reader.string()` or `r.int32()`
  if (expr.type === "CallExpression") {
    if (expr.callee.type === "MemberExpression" && !expr.callee.computed && expr.callee.property.type === "Identifier") {
      const method = expr.callee.property.name;
      const scalar = READER_METHOD_TO_PROTO_TYPE[method];
      if (scalar) {
        return { type: scalar, isMessage: false };
      }
      if (method === "decode") {
        const target = resolveDottedName(expr.callee.object);
        if (target) {
          const shortName = target.includes(".") ? target.slice(target.lastIndexOf(".") + 1) : target;
          return { type: shortName, isMessage: true };
        }
      }
    }
  }
  // Handle Long/number conversion wrapper like `Number(reader.int64())` or `reader.int64().toString()`
  if (expr.type === "CallExpression" && expr.arguments.length === 1 && expr.arguments[0]?.type !== "SpreadElement") {
    const inner = inferTypeFromReaderCall(expr.arguments[0] as acorn.Expression);
    if (inner) return inner;
  }
  if (
    expr.type === "CallExpression" &&
    expr.callee.type === "MemberExpression" &&
    expr.callee.object.type === "CallExpression"
  ) {
    return inferTypeFromReaderCall(expr.callee.object);
  }
  return null;
}

function extractFieldFromSwitchCase(
  fieldNumber: number,
  consequent: acorn.Statement[],
): ProtoFieldIR | null {
  let detectedField: ProtoFieldIR | null = null;

  // First check for map entry sub-switch (nested switch on tag >>> 3 with case 1 = key, case 2 = value)
  let nestedMapKeyType: ProtoScalarType | undefined;
  let nestedMapValType: string | undefined;
  let mapFieldName: string | undefined;

  const syntheticBody: acorn.BlockStatement = {
    type: "BlockStatement",
    start: 0,
    end: 0,
    body: consequent,
  };

  walk.simple(syntheticBody, {
    SwitchStatement(sw) {
      if (!isWireTagShift(sw.discriminant)) return;
      for (const c of sw.cases) {
        const caseNum = extractNumericLiteral(c.test);
        if (caseNum !== 1 && caseNum !== 2) continue;
        const innerBlock: acorn.BlockStatement = {
          type: "BlockStatement",
          start: 0,
          end: 0,
          body: c.consequent,
        };
        walk.simple(innerBlock, {
          AssignmentExpression(assign) {
            const inferred = inferTypeFromReaderCall(assign.right);
            if (!inferred) return;
            if (caseNum === 1 && isProtoScalar(inferred.type)) {
              nestedMapKeyType = inferred.type;
            } else if (caseNum === 2) {
              nestedMapValType = inferred.type;
            }
          },
        });
      }
    },
    AssignmentExpression(assign) {
      // Map assignment: message.headers[k] = v  (computed MemberExpression)
      if (
        assign.left.type === "MemberExpression" &&
        assign.left.computed &&
        assign.left.object.type === "MemberExpression" &&
        !assign.left.object.computed &&
        assign.left.object.property.type === "Identifier"
      ) {
        mapFieldName = assign.left.object.property.name;
        return;
      }

      // Direct assignment: message.chatId = reader.string()  OR  message.content = Content.decode(...)
      if (
        assign.left.type === "MemberExpression" &&
        !assign.left.computed &&
        assign.left.property.type === "Identifier"
      ) {
        const inferred = inferTypeFromReaderCall(assign.right);
        if (inferred && !detectedField) {
          detectedField = {
            name: toSnakeCase(assign.left.property.name) || assign.left.property.name,
            number: fieldNumber,
            type: inferred.type,
            rule: "optional",
          };
        }
      }
    },
    CallExpression(call) {
      // Repeated field: message.items.push(reader.string()) or message.items.push(Item.decode(...))
      if (
        call.callee.type === "MemberExpression" &&
        !call.callee.computed &&
        call.callee.property.type === "Identifier" &&
        call.callee.property.name === "push" &&
        call.callee.object.type === "MemberExpression" &&
        !call.callee.object.computed &&
        call.callee.object.property.type === "Identifier" &&
        call.arguments.length >= 1 &&
        call.arguments[0]?.type !== "SpreadElement"
      ) {
        const inferred = inferTypeFromReaderCall(call.arguments[0] as acorn.Expression);
        if (inferred) {
          detectedField = {
            name: toSnakeCase(call.callee.object.property.name) || call.callee.object.property.name,
            number: fieldNumber,
            type: inferred.type,
            rule: "repeated",
          };
        }
      }
    },
  });

  if (mapFieldName && nestedMapKeyType && nestedMapValType) {
    return {
      name: toSnakeCase(mapFieldName) || mapFieldName,
      number: fieldNumber,
      type: nestedMapValType,
      rule: "map",
      keyType: nestedMapKeyType,
    };
  }

  return detectedField;
}

function extractMessageFromDecodeFunction(
  messageName: string,
  fnNode: acorn.Function,
): ProtoMessageIR | null {
  const fields: ProtoFieldIR[] = [];
  const seenNumbers = new Set<number>();

  walk.simple(fnNode.body, {
    SwitchStatement(sw) {
      if (!isWireTagShift(sw.discriminant)) return;
      // Ignore inner map-entry switches (those only have case 1 and 2 and assign to local key/value vars)
      for (const sc of sw.cases) {
        const num = extractNumericLiteral(sc.test);
        if (num === null || num <= 0 || seenNumbers.has(num)) continue;
        const field = extractFieldFromSwitchCase(num, sc.consequent);
        if (field) {
          seenNumbers.add(num);
          fields.push(field);
        }
      }
    },
  });

  if (fields.length === 0) return null;
  fields.sort((a, b) => a.number - b.number);
  const cleanName = messageName.includes(".")
    ? messageName.slice(messageName.lastIndexOf(".") + 1)
    : messageName;
  return { name: cleanName, fields };
}

/**
 * Pattern 3: Detect IM Gateway Command enum tables (TS IIFE enums & plain object maps).
 */
function looksLikeCommandTable(tableName: string | null, entries: Map<string, number>): boolean {
  if (entries.size === 0) return false;
  const nameHint = tableName !== null && /(command|cmd)/i.test(tableName);
  let knownHits = 0;
  let prefixHits = 0;

  for (const [k, v] of entries) {
    if (!Number.isInteger(v) || v <= 0) continue;
    const upper = toSnakeCase(k).toUpperCase();
    if (KNOWN_COMMAND_NAMES.has(upper)) {
      knownHits++;
    }
    if (COMMAND_PREFIX_RE.test(upper)) {
      prefixHits++;
    }
  }

  if (knownHits >= 2) return true;
  if (nameHint && (knownHits >= 1 || prefixHits >= 2)) return true;
  if (prefixHits >= 4 && entries.size >= 4) return true;
  return false;
}

function recordCommandsFromTable(
  entries: Map<string, number>,
  sourceName: string,
  commandsByCmd: Map<number, ExtractedCommandRaw>,
): number {
  let added = 0;
  for (const [rawName, cmd] of entries) {
    if (!Number.isInteger(cmd) || cmd <= 0) continue;
    const normalizedName = normalizeCommandName(rawName);
    const existing = commandsByCmd.get(cmd);
    if (!existing) {
      commandsByCmd.set(cmd, {
        cmd,
        rawName,
        normalizedName,
        sourceFile: sourceName,
      });
      added++;
    } else if (!existing.rawName && rawName) {
      existing.rawName = rawName;
      existing.normalizedName = normalizedName;
    }
  }
  return added;
}

/**
 * Extract schemas and command mappings from one or more JS source files.
 */
export function extractFromSources(
  sources: SourceUnit[],
  options: ExtractOptions = {},
): ExtractionReport {
  const defaultPackage = options.defaultPackage ?? DEFAULT_PACKAGE;
  const packages = new Map<string, ProtoFileIR>();
  const commandsByCmd = new Map<number, ExtractedCommandRaw>();
  const commandNameToCmd = new Map<string, number>();
  const parseWarnings: string[] = [];
  const stats: ExtractionReport["stats"] = {
    jsonReflectionMessages: 0,
    staticCodecMessages: 0,
    enumsExtracted: 0,
    commandEntriesExtracted: 0,
  };

  for (const source of sources) {
    const { ast, warning } = parseJsAst(source.code);
    if (!ast) {
      parseWarnings.push(`${source.sourceName}: failed to parse JS (${warning ?? "unknown error"})`);
      continue;
    }

    const jsonRootCandidates: Array<{
      node: acorn.ObjectExpression;
      ancestors: acorn.AnyNode[];
    }> = [];
    const pendingRpcBindings: Array<{
      cmdRef?: number;
      cmdNameRef?: string;
      requestType?: string;
      responseType?: string | null;
    }> = [];

    walk.ancestor(ast, {
      // Pattern 1: collect protobufjs JSON reflection root candidates (post-order safe)
      ObjectExpression(node, _state, ancestors) {
        // Fast pre-check: does object have a "nested" property?
        const hasNestedProp = node.properties.some(
          (p) => p.type === "Property" && getPropertyKeyName(p.key, p.computed) === "nested",
        );
        if (hasNestedProp) {
          jsonRootCandidates.push({ node, ancestors: [...ancestors] });
          return;
        }

        // Pattern 3a: Plain JS object Command table (const Command = { PUT_MESSAGE: 5, ... })
        const numericEntries = new Map<string, number>();
        let allNumeric = node.properties.length >= 2;
        for (const prop of node.properties) {
          if (prop.type !== "Property") {
            allNumeric = false;
            break;
          }
          const k = getPropertyKeyName(prop.key, prop.computed);
          const v = extractNumericLiteral(prop.value);
          if (k !== null && v !== null && Number.isInteger(v)) {
            numericEntries.set(k, v);
          } else {
            allNumeric = false;
            break;
          }
        }
        if (allNumeric && numericEntries.size >= 2) {
          let tableName: string | null = null;
          const parent = ancestors[ancestors.length - 2];
          if (parent?.type === "VariableDeclarator" && parent.id.type === "Identifier") {
            tableName = parent.id.name;
          } else if (parent?.type === "AssignmentExpression") {
            tableName = resolveDottedName(parent.left);
          } else if (parent?.type === "Property") {
            tableName = getPropertyKeyName(parent.key, parent.computed);
          }
          if (looksLikeCommandTable(tableName, numericEntries)) {
            stats.commandEntriesExtracted += recordCommandsFromTable(
              numericEntries,
              source.sourceName,
              commandsByCmd,
            );
            for (const [k, v] of numericEntries) {
              commandNameToCmd.set(k, v);
              commandNameToCmd.set(normalizeCommandName(k), v);
            }
          }
        }

        // Pattern 4a: RPC dispatch object { [Command.PUT_MESSAGE]: { request: PutMessageRequest, response: PutMessageResponse } }
        for (const prop of node.properties) {
          if (prop.type !== "Property" || prop.value.type !== "ObjectExpression") continue;
          let cmdRef: number | undefined;
          let cmdNameRef: string | undefined;
          if (prop.computed && prop.key.type === "MemberExpression" && prop.key.property.type === "Identifier") {
            cmdNameRef = prop.key.property.name;
          } else {
            const keyStr = getPropertyKeyName(prop.key, prop.computed);
            if (keyStr && /^\d+$/.test(keyStr)) {
              cmdRef = Number(keyStr);
            }
          }
          if (cmdRef === undefined && cmdNameRef === undefined) continue;

          let reqType: string | undefined;
          let resType: string | null | undefined;
          for (const inner of prop.value.properties) {
            if (inner.type !== "Property") continue;
            const ik = getPropertyKeyName(inner.key, inner.computed);
            if (!ik) continue;
            if (ik === "request" || ik === "req" || ik === "requestType") {
              reqType = extractStringLiteral(inner.value) ?? resolveDottedName(inner.value) ?? undefined;
            } else if (ik === "response" || ik === "res" || ik === "responseType") {
              if (inner.value.type === "Literal" && inner.value.value === null) {
                resType = null;
              } else {
                resType = extractStringLiteral(inner.value) ?? resolveDottedName(inner.value) ?? undefined;
              }
            }
          }
          if (reqType) {
            pendingRpcBindings.push({ cmdRef, cmdNameRef, requestType: reqType, responseType: resType });
          }
        }
      },

      // Pattern 3b: TypeScript reverse-mapped enum IIFE:
      // (function(e) { e[e.PUT_MESSAGE = 5] = "PUT_MESSAGE"; })(Command || (Command = {}))
      CallExpression(node) {
        if (
          (node.callee.type === "FunctionExpression" || node.callee.type === "ArrowFunctionExpression") &&
          node.callee.params.length === 1 &&
          node.callee.params[0]?.type === "Identifier" &&
          node.callee.body.type === "BlockStatement"
        ) {
          const enumParam = node.callee.params[0].name;
          const entries = new Map<string, number>();

          for (const stmt of node.callee.body.body) {
            if (stmt.type !== "ExpressionStatement" || stmt.expression.type !== "AssignmentExpression") {
              continue;
            }
            const expr = stmt.expression;
            // e[e.PUT_MESSAGE = 5] = "PUT_MESSAGE"
            if (
              expr.left.type === "MemberExpression" &&
              expr.left.computed &&
              expr.left.object.type === "Identifier" &&
              expr.left.object.name === enumParam &&
              expr.left.property.type === "AssignmentExpression" &&
              expr.left.property.left.type === "MemberExpression"
            ) {
              const keyName = getPropertyKeyName(
                expr.left.property.left.property,
                expr.left.property.left.computed,
              );
              const valNum = extractNumericLiteral(expr.left.property.right);
              if (keyName && valNum !== null && Number.isInteger(valNum)) {
                entries.set(keyName, valNum);
              }
            }
          }

          if (entries.size > 0) {
            let tableName: string | null = null;
            const arg0 = node.arguments[0];
            if (arg0?.type === "LogicalExpression" && arg0.left.type === "Identifier") {
              tableName = arg0.left.name;
            } else if (arg0?.type === "Identifier") {
              tableName = arg0.name;
            }
            if (looksLikeCommandTable(tableName, entries)) {
              stats.commandEntriesExtracted += recordCommandsFromTable(
                entries,
                source.sourceName,
                commandsByCmd,
              );
              for (const [k, v] of entries) {
                commandNameToCmd.set(k, v);
                commandNameToCmd.set(normalizeCommandName(k), v);
              }
            }
          }
        }

        // Pattern 4b: registerCommand(5, "PutMessage", PutMessageRequest, PutMessageResponse)
        const calleeName = node.callee.type !== "Super" ? resolveDottedName(node.callee) : null;
        if (calleeName && /(registerCommand|defineCommand|registerRpc|defineGatewayRpc)/i.test(calleeName)) {
          if (node.arguments.length === 1 && node.arguments[0]?.type === "ObjectExpression") {
            let cmd: number | null = null;
            let name: string | null = null;
            let req: string | undefined;
            let res: string | null | undefined;
            for (const p of node.arguments[0].properties) {
              if (p.type !== "Property") continue;
              const k = getPropertyKeyName(p.key, p.computed);
              if (k === "cmd" || k === "id") cmd = extractNumericLiteral(p.value);
              else if (k === "name") name = extractStringLiteral(p.value);
              else if (k === "request" || k === "requestType" || k === "req") {
                req = extractStringLiteral(p.value) ?? resolveDottedName(p.value) ?? undefined;
              } else if (k === "response" || k === "responseType" || k === "res") {
                res =
                  p.value.type === "Literal" && p.value.value === null
                    ? null
                    : extractStringLiteral(p.value) ?? resolveDottedName(p.value) ?? undefined;
              }
            }
            if (cmd !== null && name) {
              commandsByCmd.set(cmd, {
                cmd,
                rawName: name,
                normalizedName: normalizeCommandName(name),
                requestType: req,
                responseType: res,
                sourceFile: source.sourceName,
              });
              stats.commandEntriesExtracted++;
            }
          } else if (node.arguments.length >= 3) {
            const cmd = extractNumericLiteral(node.arguments[0]);
            const name = extractStringLiteral(node.arguments[1]);
            const reqArg = node.arguments[2];
            const resArg = node.arguments[3];
            const req =
              reqArg && reqArg.type !== "SpreadElement"
                ? extractStringLiteral(reqArg) ?? resolveDottedName(reqArg) ?? undefined
                : undefined;
            const res =
              !resArg || (resArg.type === "Literal" && resArg.value === null)
                ? null
                : resArg.type !== "SpreadElement"
                  ? extractStringLiteral(resArg) ?? resolveDottedName(resArg) ?? undefined
                  : undefined;
            if (cmd !== null && name) {
              commandsByCmd.set(cmd, {
                cmd,
                rawName: name,
                normalizedName: normalizeCommandName(name),
                requestType: req,
                responseType: res,
                sourceFile: source.sourceName,
              });
              stats.commandEntriesExtracted++;
            }
          }
        }
      },

      // Pattern 2a: Static codec assignment: Foo.decode = function(reader, length) { ... }
      AssignmentExpression(node) {
        if (
          node.left.type === "MemberExpression" &&
          !node.left.computed &&
          node.left.property.type === "Identifier" &&
          node.left.property.name === "decode" &&
          (node.right.type === "FunctionExpression" || node.right.type === "ArrowFunctionExpression")
        ) {
          const targetName = resolveDottedName(node.left.object);
          if (!targetName) return;
          const msg = extractMessageFromDecodeFunction(targetName, node.right);
          if (msg) {
            const file = getOrCreatePackage(packages, defaultPackage);
            mergeMessageIntoFile(file, msg);
            stats.staticCodecMessages++;
          }
        }
      },

      // Pattern 2b: ES Class with static decode(reader, length) { ... }
      ClassDeclaration(node) {
        if (!node.id) return;
        for (const elem of node.body.body) {
          if (
            elem.type === "MethodDefinition" &&
            elem.static &&
            elem.key.type === "Identifier" &&
            elem.key.name === "decode" &&
            elem.value.type === "FunctionExpression"
          ) {
            const msg = extractMessageFromDecodeFunction(node.id.name, elem.value);
            if (msg) {
              const file = getOrCreatePackage(packages, defaultPackage);
              mergeMessageIntoFile(file, msg);
              stats.staticCodecMessages++;
            }
          }
        }
      },

      // Pattern 2c: Variable holding object literal with decode(reader, length) method
      VariableDeclarator(node) {
        if (node.id.type !== "Identifier" || node.init?.type !== "ObjectExpression") return;
        for (const prop of node.init.properties) {
          if (
            prop.type === "Property" &&
            getPropertyKeyName(prop.key, prop.computed) === "decode" &&
            (prop.value.type === "FunctionExpression" || prop.value.type === "ArrowFunctionExpression")
          ) {
            const msg = extractMessageFromDecodeFunction(node.id.name, prop.value);
            if (msg) {
              const file = getOrCreatePackage(packages, defaultPackage);
              mergeMessageIntoFile(file, msg);
              stats.staticCodecMessages++;
            }
          }
        }
      },
    });

    // Parse only outermost valid protobufjs JSON reflection roots (avoid double-counting nested namespaces)
    const validRootNodes = new Map<acorn.ObjectExpression, Record<string, StaticJsonValue>>();
    for (const candidate of jsonRootCandidates) {
      const val = extractStaticValue(candidate.node);
      if (isRecord(val) && looksLikeProtobufJsRoot(val)) {
        validRootNodes.set(candidate.node, val);
      }
    }
    for (const candidate of jsonRootCandidates) {
      const val = validRootNodes.get(candidate.node);
      if (!val) continue;
      const hasValidAncestor = candidate.ancestors.some(
        (anc) => anc !== candidate.node && validRootNodes.has(anc as acorn.ObjectExpression),
      );
      if (hasValidAncestor) continue;
      parseProtobufJsJsonNode("", val, [], packages, stats, defaultPackage);
    }

    // Resolve deferred RPC route table bindings against discovered command IDs
    for (const binding of pendingRpcBindings) {
      const cmd =
        binding.cmdRef ??
        (binding.cmdNameRef ? commandNameToCmd.get(binding.cmdNameRef) ?? commandNameToCmd.get(normalizeCommandName(binding.cmdNameRef)) : undefined);
      if (cmd === undefined) continue;
      const existing = commandsByCmd.get(cmd);
      if (existing) {
        if (binding.requestType) existing.requestType = binding.requestType;
        if (binding.responseType !== undefined) existing.responseType = binding.responseType;
      } else if (binding.cmdNameRef) {
        commandsByCmd.set(cmd, {
          cmd,
          rawName: binding.cmdNameRef,
          normalizedName: normalizeCommandName(binding.cmdNameRef),
          requestType: binding.requestType,
          responseType: binding.responseType,
          sourceFile: source.sourceName,
        });
      }
    }
  }

  const commands = [...commandsByCmd.values()].sort((a, b) => a.cmd - b.cmd);

  return {
    filesScanned: sources.length,
    parseWarnings,
    packages,
    commands,
    stats,
  };
}
