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
    // 直接对比顶层 Schema 时跳过合成的 mapEntry 类型；
    // map 字段本身的变更仍会通过父消息的字段描述符进行比对。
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
 * 对比旧基线与新版 cmd_map.json（及可选的 descriptor.bin），产出 Schema 差异报告。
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

  // 1. 对比 cmd_map.json 中的命令定义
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
        detail: `命令 "${name}"（cmd ${oldCmd.cmd}）已移除`,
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
        detail: `命令 "${name}" 的 cmd 编号发生变更：${oldCmd.cmd} -> ${newCmd.cmd}`,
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
        detail: `命令 "${name}" 的 request_type 发生变更：${oldCmd.request_type} -> ${newCmd.request_type}`,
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
        detail: `命令 "${name}" 的 response_type 发生变更：${oldCmd.response_type ?? "null"} -> ${newCmd.response_type ?? "null"}`,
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
        detail: `命令 "${name}" 的 direction 发生变更：${oldCmd.direction} -> ${newCmd.direction}`,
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
        detail: `新增命令 "${name}"（cmd ${newCmd.cmd}，req=${newCmd.request_type}）`,
      });
    }
  }

  // 2. 如提供二进制 FileDescriptorSet，则继续对比消息、字段与枚举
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
          detail: `消息 "${msgName}" 已移除`,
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
            detail: `消息 ${msgName} 移除了字段 "${oldField.name}"（tag #${num}）`,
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
            detail: `消息 ${msgName} 的字段 #${num} 线格式类型发生变更：${oldTypeDesc} -> ${newTypeDesc}`,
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
            detail: `消息 ${msgName} 的字段 #${num} 基数规则发生变更：${LABEL_NAMES[oldField.label]} -> ${LABEL_NAMES[newField.label]}`,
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
            detail: `消息 ${msgName} 的字段 #${num} 重命名：${oldField.name} -> ${newField.name}（线格式兼容，JSON 字段名变更）`,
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
            detail: `消息 ${msgName} 新增字段 "${newField.name}"（tag #${num}，${describeFieldType(newField)}）`,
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
          detail: `新增消息 "${msgName}"`,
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
          detail: `枚举 "${enumName}" 已移除`,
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
            detail: `枚举值 ${enumName}.${vName}（= ${vNum}）已移除`,
          });
        } else if (nextNum !== vNum) {
          items.push({
            severity: "breaking",
            scope: "enum",
            target: `${enumName}.${vName}`,
            kind: "enum_value_changed",
            before: vNum,
            after: nextNum,
            detail: `枚举值 ${enumName}.${vName} 编号发生变更：${vNum} -> ${nextNum}`,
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
            detail: `新增枚举值 ${enumName}.${vName}（= ${vNum}）`,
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
          detail: `新增枚举 "${enumName}"`,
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

  // 确定性排序：破坏性变更优先，其次非破坏性新增，最后提示信息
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
 * 将 SchemaDiffReport 格式化为可读的终端报告文本。
 */
export function formatDiffReport(report: SchemaDiffReport): string {
  const { summary, items } = report;
  const lines: string[] = [
    `Schema 差异摘要：${summary.breaking} 项破坏性变更，${summary.nonBreaking} 项新增/兼容变更，${summary.info} 项提示`,
    `  命令：+${summary.commandsAdded} 新增，-${summary.commandsRemoved} 移除，~${summary.commandsChanged} 变更`,
    `  消息：+${summary.messagesAdded} 新增，-${summary.messagesRemoved} 移除，~${summary.fieldsChanged} 处字段变更`,
  ];

  if (items.length === 0) {
    lines.push("  未检测到差异。");
    return lines.join("\n");
  }

  lines.push("");
  for (const item of items) {
    const badge =
      item.severity === "breaking"
        ? "[破坏性]"
        : item.severity === "non_breaking"
          ? "[新增]  "
          : "[提示]  ";
    lines.push(`  ${badge} (${item.scope}) ${item.detail}`);
  }
  return lines.join("\n");
}
