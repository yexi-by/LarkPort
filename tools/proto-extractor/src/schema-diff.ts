import { decodeDescriptorSetBytes } from "./descriptor-compiler.ts";
import type { CmdMapFile, SchemaDiffItem, SchemaDiffReport } from "./types.ts";

interface DescriptorFieldInfo {
  name: string;
  number: number;
  label: number;
  type: number;
  typeName?: string;
}

interface DescriptorMessageInfo {
  fullName: string;
  fieldsByNumber: Map<number, DescriptorFieldInfo>;
}

interface DescriptorEnumInfo {
  fullName: string;
  valuesByName: Map<string, number>;
}

const PROTO_TYPE_NAMES: Record<number, string> = {
  1: "double",
  2: "float",
  3: "int64",
  4: "uint64",
  5: "int32",
  6: "fixed64",
  7: "fixed32",
  8: "bool",
  9: "string",
  10: "group",
  11: "message",
  12: "bytes",
  13: "uint32",
  14: "enum",
  15: "sfixed32",
  16: "sfixed64",
  17: "sint32",
  18: "sint64",
};

const LABEL_NAMES: Record<number, string> = {
  1: "optional",
  2: "required",
  3: "repeated",
};

function indexDescriptorSet(bytes: Uint8Array): {
  messages: Map<string, DescriptorMessageInfo>;
  enums: Map<string, DescriptorEnumInfo>;
} {
  const decoded = decodeDescriptorSetBytes(bytes);
  const messages = new Map<string, DescriptorMessageInfo>();
  const enums = new Map<string, DescriptorEnumInfo>();

  function visitEnum(prefix: string, en: Record<string, unknown>): void {
    const fullName = prefix ? `${prefix}.${String(en.name)}` : String(en.name);
    const valuesByName = new Map<string, number>();
    const vals = (en.value as Array<{ name?: string; number?: number }> | undefined) ?? [];
    for (const v of vals) {
      if (v.name !== undefined && v.number !== undefined) {
        valuesByName.set(v.name, v.number);
      }
    }
    enums.set(fullName, { fullName, valuesByName });
  }

  function visitMessage(prefix: string, msg: Record<string, unknown>): void {
    // Skip synthetic mapEntry types when comparing top-level schemas directly;
    // map fields are still compared via parent message's field descriptor.
    const opts = msg.options as { mapEntry?: boolean } | undefined;
    if (opts?.mapEntry) return;

    const fullName = prefix ? `${prefix}.${String(msg.name)}` : String(msg.name);
    const fieldsByNumber = new Map<number, DescriptorFieldInfo>();
    const fields =
      (msg.field as Array<{
        name?: string;
        number?: number;
        label?: number;
        type?: number;
        typeName?: string;
      }> | undefined) ?? [];
    for (const f of fields) {
      if (f.number === undefined || f.name === undefined) continue;
      fieldsByNumber.set(f.number, {
        name: f.name,
        number: f.number,
        label: f.label ?? 1,
        type: f.type ?? 0,
        typeName: f.typeName,
      });
    }
    messages.set(fullName, { fullName, fieldsByNumber });

    const nestedMsgs = (msg.nestedType as Record<string, unknown>[] | undefined) ?? [];
    for (const nm of nestedMsgs) {
      visitMessage(fullName, nm);
    }
    const nestedEnums = (msg.enumType as Record<string, unknown>[] | undefined) ?? [];
    for (const ne of nestedEnums) {
      visitEnum(fullName, ne);
    }
  }

  for (const file of decoded.file ?? []) {
    const pkg = file.package ?? "";
    for (const en of file.enumType ?? []) {
      visitEnum(pkg, en);
    }
    for (const msg of file.messageType ?? []) {
      visitMessage(pkg, msg);
    }
  }

  return { messages, enums };
}

function describeFieldType(f: DescriptorFieldInfo): string {
  if (f.typeName) return f.typeName;
  return PROTO_TYPE_NAMES[f.type] ?? `type(${f.type})`;
}

/**
 * Diff an older baseline cmd_map.json (and optional descriptor.bin) against a newer one.
 */
export function diffSchemas(params: {
  baseCmdMap: CmdMapFile;
  nextCmdMap: CmdMapFile;
  baseDescriptor?: Uint8Array;
  nextDescriptor?: Uint8Array;
}): SchemaDiffReport {
  const items: SchemaDiffItem[] = [];
  let commandsAdded = 0;
  let commandsRemoved = 0;
  let commandsChanged = 0;
  let messagesAdded = 0;
  let messagesRemoved = 0;
  let fieldsChanged = 0;

  // 1. Diff cmd_map.json commands
  const baseByName = new Map(params.baseCmdMap.commands.map((c) => [c.name, c]));
  const nextByName = new Map(params.nextCmdMap.commands.map((c) => [c.name, c]));

  for (const [name, oldCmd] of baseByName) {
    const newCmd = nextByName.get(name);
    if (!newCmd) {
      commandsRemoved++;
      items.push({
        severity: "breaking",
        scope: "command",
        target: name,
        kind: "removed",
        before: oldCmd.cmd,
        after: null,
        detail: `Command "${name}" (cmd ${oldCmd.cmd}) was removed`,
      });
      continue;
    }

    let changed = false;
    if (oldCmd.cmd !== newCmd.cmd) {
      changed = true;
      items.push({
        severity: "breaking",
        scope: "command",
        target: name,
        kind: "cmd_renumbered",
        before: oldCmd.cmd,
        after: newCmd.cmd,
        detail: `Command "${name}" renumbered from cmd ${oldCmd.cmd} to ${newCmd.cmd}`,
      });
    }
    if (oldCmd.request_type !== newCmd.request_type) {
      changed = true;
      items.push({
        severity: "breaking",
        scope: "command",
        target: name,
        kind: "request_changed",
        before: oldCmd.request_type,
        after: newCmd.request_type,
        detail: `Command "${name}" request_type changed: ${oldCmd.request_type} -> ${newCmd.request_type}`,
      });
    }
    if (oldCmd.response_type !== newCmd.response_type) {
      changed = true;
      items.push({
        severity: "breaking",
        scope: "command",
        target: name,
        kind: "response_changed",
        before: oldCmd.response_type,
        after: newCmd.response_type,
        detail: `Command "${name}" response_type changed: ${oldCmd.response_type ?? "null"} -> ${newCmd.response_type ?? "null"}`,
      });
    }
    if (oldCmd.direction !== newCmd.direction) {
      changed = true;
      items.push({
        severity: "info",
        scope: "command",
        target: name,
        kind: "metadata_changed",
        before: oldCmd.direction,
        after: newCmd.direction,
        detail: `Command "${name}" direction changed: ${oldCmd.direction} -> ${newCmd.direction}`,
      });
    }
    if (changed) commandsChanged++;
  }

  for (const [name, newCmd] of nextByName) {
    if (!baseByName.has(name)) {
      commandsAdded++;
      items.push({
        severity: "non_breaking",
        scope: "command",
        target: name,
        kind: "added",
        before: null,
        after: newCmd.cmd,
        detail: `Command "${name}" (cmd ${newCmd.cmd}, req=${newCmd.request_type}) added`,
      });
    }
  }

  // 2. Optionally diff binary FileDescriptorSet messages, fields, and enums
  if (params.baseDescriptor && params.nextDescriptor) {
    const baseIdx = indexDescriptorSet(params.baseDescriptor);
    const nextIdx = indexDescriptorSet(params.nextDescriptor);

    for (const [msgName, oldMsg] of baseIdx.messages) {
      const newMsg = nextIdx.messages.get(msgName);
      if (!newMsg) {
        messagesRemoved++;
        items.push({
          severity: "breaking",
          scope: "message",
          target: msgName,
          kind: "removed",
          detail: `Message "${msgName}" was removed`,
        });
        continue;
      }

      for (const [num, oldField] of oldMsg.fieldsByNumber) {
        const newField = newMsg.fieldsByNumber.get(num);
        if (!newField) {
          fieldsChanged++;
          items.push({
            severity: "breaking",
            scope: "field",
            target: `${msgName}.${oldField.name}#${num}`,
            kind: "removed",
            before: describeFieldType(oldField),
            after: null,
            detail: `Field "${oldField.name}" (tag #${num}) removed from ${msgName}`,
          });
          continue;
        }
        const oldTypeDesc = describeFieldType(oldField);
        const newTypeDesc = describeFieldType(newField);
        if (oldField.type !== newField.type || oldTypeDesc !== newTypeDesc) {
          fieldsChanged++;
          items.push({
            severity: "breaking",
            scope: "field",
            target: `${msgName}.${newField.name}#${num}`,
            kind: "type_changed",
            before: oldTypeDesc,
            after: newTypeDesc,
            detail: `Field #${num} in ${msgName} changed wire type: ${oldTypeDesc} -> ${newTypeDesc}`,
          });
        }
        if (oldField.label !== newField.label) {
          fieldsChanged++;
          items.push({
            severity: "breaking",
            scope: "field",
            target: `${msgName}.${newField.name}#${num}`,
            kind: "label_changed",
            before: LABEL_NAMES[oldField.label] ?? String(oldField.label),
            after: LABEL_NAMES[newField.label] ?? String(newField.label),
            detail: `Field #${num} in ${msgName} changed cardinality: ${LABEL_NAMES[oldField.label]} -> ${LABEL_NAMES[newField.label]}`,
          });
        }
        if (oldField.name !== newField.name) {
          fieldsChanged++;
          items.push({
            severity: "info",
            scope: "field",
            target: `${msgName}#${num}`,
            kind: "metadata_changed",
            before: oldField.name,
            after: newField.name,
            detail: `Field #${num} in ${msgName} renamed: ${oldField.name} -> ${newField.name} (wire compatible, JSON name changed)`,
          });
        }
      }

      for (const [num, newField] of newMsg.fieldsByNumber) {
        if (!oldMsg.fieldsByNumber.has(num)) {
          fieldsChanged++;
          items.push({
            severity: "non_breaking",
            scope: "field",
            target: `${msgName}.${newField.name}#${num}`,
            kind: "added",
            before: null,
            after: describeFieldType(newField),
            detail: `Field "${newField.name}" (tag #${num}, ${describeFieldType(newField)}) added to ${msgName}`,
          });
        }
      }
    }

    for (const msgName of nextIdx.messages.keys()) {
      if (!baseIdx.messages.has(msgName)) {
        messagesAdded++;
        items.push({
          severity: "non_breaking",
          scope: "message",
          target: msgName,
          kind: "added",
          detail: `Message "${msgName}" added`,
        });
      }
    }

    for (const [enumName, oldEnum] of baseIdx.enums) {
      const newEnum = nextIdx.enums.get(enumName);
      if (!newEnum) {
        items.push({
          severity: "breaking",
          scope: "enum",
          target: enumName,
          kind: "removed",
          detail: `Enum "${enumName}" was removed`,
        });
        continue;
      }
      for (const [vName, vNum] of oldEnum.valuesByName) {
        const nextNum = newEnum.valuesByName.get(vName);
        if (nextNum === undefined) {
          items.push({
            severity: "breaking",
            scope: "enum",
            target: `${enumName}.${vName}`,
            kind: "removed",
            before: vNum,
            after: null,
            detail: `Enum value ${enumName}.${vName} (= ${vNum}) was removed`,
          });
        } else if (nextNum !== vNum) {
          items.push({
            severity: "breaking",
            scope: "enum",
            target: `${enumName}.${vName}`,
            kind: "enum_value_changed",
            before: vNum,
            after: nextNum,
            detail: `Enum value ${enumName}.${vName} changed number: ${vNum} -> ${nextNum}`,
          });
        }
      }
      for (const [vName, vNum] of newEnum.valuesByName) {
        if (!oldEnum.valuesByName.has(vName)) {
          items.push({
            severity: "non_breaking",
            scope: "enum",
            target: `${enumName}.${vName}`,
            kind: "added",
            before: null,
            after: vNum,
            detail: `Enum value ${enumName}.${vName} (= ${vNum}) added`,
          });
        }
      }
    }

    for (const enumName of nextIdx.enums.keys()) {
      if (!baseIdx.enums.has(enumName)) {
        items.push({
          severity: "non_breaking",
          scope: "enum",
          target: enumName,
          kind: "added",
          detail: `Enum "${enumName}" added`,
        });
      }
    }
  }

  let breaking = 0;
  let nonBreaking = 0;
  let info = 0;
  for (const item of items) {
    if (item.severity === "breaking") breaking++;
    else if (item.severity === "non_breaking") nonBreaking++;
    else info++;
  }

  // Deterministic ordering: breaking first, then non_breaking, then info
  const order: Record<SchemaDiffItem["severity"], number> = {
    breaking: 0,
    non_breaking: 1,
    info: 2,
  };
  items.sort((a, b) => order[a.severity] - order[b.severity] || a.target.localeCompare(b.target));

  return {
    hasBreakingChanges: breaking > 0,
    summary: {
      breaking,
      nonBreaking,
      info,
      commandsAdded,
      commandsRemoved,
      commandsChanged,
      messagesAdded,
      messagesRemoved,
      fieldsChanged,
    },
    items,
  };
}

/**
 * Format a SchemaDiffReport into readable terminal text.
 */
export function formatDiffReport(report: SchemaDiffReport): string {
  const { summary, items } = report;
  const lines: string[] = [
    `Schema Diff Summary: ${summary.breaking} breaking, ${summary.nonBreaking} added/non-breaking, ${summary.info} info`,
    `  Commands: +${summary.commandsAdded} added, -${summary.commandsRemoved} removed, ~${summary.commandsChanged} changed`,
    `  Messages: +${summary.messagesAdded} added, -${summary.messagesRemoved} removed, ~${summary.fieldsChanged} field changes`,
  ];

  if (items.length === 0) {
    lines.push("  No differences detected.");
    return lines.join("\n");
  }

  lines.push("");
  for (const item of items) {
    const badge =
      item.severity === "breaking"
        ? "[BREAKING]"
        : item.severity === "non_breaking"
          ? "[ADDED]   "
          : "[INFO]    ";
    lines.push(`  ${badge} (${item.scope}) ${item.detail}`);
  }
  return lines.join("\n");
}
