export * from "./types.ts";
export {
  extractFromSources,
  normalizeCommandName,
  toSnakeCase,
  type ExtractOptions,
  type SourceUnit,
} from "./ast-extractor.ts";
export {
  REGION_MESSENGER_URLS,
  discoverChunkUrlsFromJs,
  discoverScriptUrlsFromHtml,
  fetchLiveWebChunks,
  loadLocalJsSources,
  type FetchLiveOptions,
  type Region,
} from "./fetcher.ts";
export {
  buildNormalizedCmdMap,
  renderNormalizedProtoFiles,
  type NormalizeOptions,
  type NormalizedProtoFile,
} from "./proto-normalizer.ts";
export {
  compileProtoDirectory,
  compileProtoSources,
  decodeDescriptorSetBytes,
  loadProtoSources,
  toProtoJsonName,
  validateCmdMapAgainstMessages,
  type CompileOptions,
  type ProtoSourceFile,
} from "./descriptor-compiler.ts";
export { diffSchemas, formatDiffReport } from "./schema-diff.ts";
export {
  BASELINE_CMD_REGISTRY_PATH,
  BASELINE_SCHEMAS_DIR,
  DEFAULT_GENERATED_DIR,
  PACKAGE_ROOT,
  REPO_ROOT,
  generateBaselineArtifacts,
  loadBaselineCmdMap,
  type GenerateBaselineOptions,
  type GenerateBaselineResult,
} from "./baseline.ts";
