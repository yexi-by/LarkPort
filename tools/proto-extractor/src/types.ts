/**
 * Clean-room intermediate representation (IR) for extracted Protobuf schemas,
 * IM Gateway command mappings, compilation outputs, and schema diff reports.
 */

export const PROTO_SCALAR_TYPES = new Set([
  "double",
  "float",
  "int64",
  "uint64",
  "int32",
  "fixed64",
  "fixed32",
  "bool",
  "string",
  "bytes",
  "uint32",
  "sfixed32",
  "sfixed64",
  "sint32",
  "sint64",
] as const);

export type ProtoScalarType =
  | "double"
  | "float"
  | "int64"
  | "uint64"
  | "int32"
  | "fixed64"
  | "fixed32"
  | "bool"
  | "string"
  | "bytes"
  | "uint32"
  | "sfixed32"
  | "sfixed64"
  | "sint32"
  | "sint64";

export type FieldRule = "optional" | "repeated" | "map";

export interface ProtoFieldIR {
  name: string;
  number: number;
  type: string;
  rule: FieldRule;
  /** Present when rule === "map" */
  keyType?: ProtoScalarType;
  /** Optional proto3 explicit presence */
  proto3Optional?: boolean;
  /** Optional oneof group name */
  oneof?: string;
}

export interface ProtoEnumValueIR {
  name: string;
  number: number;
}

export interface ProtoEnumIR {
  name: string;
  values: ProtoEnumValueIR[];
  allowAlias?: boolean;
}

export interface ProtoMessageIR {
  name: string;
  fields: ProtoFieldIR[];
  oneofs?: string[];
  nestedMessages?: ProtoMessageIR[];
  nestedEnums?: ProtoEnumIR[];
}

export interface ProtoFileIR {
  fileName: string;
  packageName: string;
  imports: string[];
  messages: ProtoMessageIR[];
  enums: ProtoEnumIR[];
}

export type CommandDirection = "rpc" | "push" | "control";

export interface CommandEntry {
  cmd: number;
  name: string;
  aliases: string[];
  direction: CommandDirection;
  category: string;
  request_type: string;
  response_type: string | null;
  description: string;
  source?: "baseline" | "extracted" | "merged";
}

export interface CmdMapFile {
  schema_version: number;
  generator: string;
  descriptor_file: string;
  default_package: string;
  commands: CommandEntry[];
}

export interface ExtractedCommandRaw {
  cmd: number;
  rawName: string;
  normalizedName: string;
  requestType?: string;
  responseType?: string | null;
  sourceFile: string;
}

export interface ExtractionReport {
  filesScanned: number;
  parseWarnings: string[];
  packages: Map<string, ProtoFileIR>;
  commands: ExtractedCommandRaw[];
  stats: {
    jsonReflectionMessages: number;
    staticCodecMessages: number;
    enumsExtracted: number;
    commandEntriesExtracted: number;
  };
}

export interface FetchChunkResult {
  url: string;
  content: string;
  bytes: number;
}

export interface LiveFetchReport {
  entryUrl: string;
  finalUrl: string;
  authRedirectDetected: boolean;
  discoveredScripts: string[];
  downloadedChunks: FetchChunkResult[];
  warnings: string[];
}

export interface CompileResult {
  descriptorBytes: Uint8Array;
  fileCount: number;
  messageCount: number;
  enumCount: number;
  validatedCommands: number;
  warnings: string[];
}

export type DiffSeverity = "breaking" | "non_breaking" | "info";

export interface SchemaDiffItem {
  severity: DiffSeverity;
  scope: "command" | "message" | "field" | "enum";
  target: string;
  kind:
    | "added"
    | "removed"
    | "cmd_renumbered"
    | "type_changed"
    | "label_changed"
    | "request_changed"
    | "response_changed"
    | "enum_value_changed"
    | "metadata_changed";
  before?: string | number | null;
  after?: string | number | null;
  detail: string;
}

export interface SchemaDiffReport {
  hasBreakingChanges: boolean;
  summary: {
    breaking: number;
    nonBreaking: number;
    info: number;
    commandsAdded: number;
    commandsRemoved: number;
    commandsChanged: number;
    messagesAdded: number;
    messagesRemoved: number;
    fieldsChanged: number;
  };
  items: SchemaDiffItem[];
}
