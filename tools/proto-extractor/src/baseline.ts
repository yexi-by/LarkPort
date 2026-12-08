import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { compileProtoDirectory } from "./descriptor-compiler.ts";
import type { CmdMapFile, CompileResult } from "./types.ts";

export const PACKAGE_ROOT = path.resolve(import.meta.dirname, "..");
export const REPO_ROOT = path.resolve(PACKAGE_ROOT, "..", "..");
export const BASELINE_SCHEMAS_DIR = path.join(PACKAGE_ROOT, "schemas", "baseline");
export const BASELINE_CMD_REGISTRY_PATH = path.join(
  BASELINE_SCHEMAS_DIR,
  "command_registry.json",
);
export const DEFAULT_GENERATED_DIR = path.join(REPO_ROOT, "proto", "generated");

export async function loadBaselineCmdMap(): Promise<CmdMapFile> {
  const raw = await readFile(BASELINE_CMD_REGISTRY_PATH, "utf8");
  return JSON.parse(raw) as CmdMapFile;
}

export interface GenerateBaselineOptions {
  outDir?: string;
}

export interface GenerateBaselineResult {
  cmdMapPath: string;
  descriptorPath: string;
  cmdMap: CmdMapFile;
  compileResult: CompileResult;
}

/**
 * Compile the clean-room baseline schemas and emit verified
 * `cmd_map.json` and `descriptor.bin` into the target output directory.
 */
export async function generateBaselineArtifacts(
  options: GenerateBaselineOptions = {},
): Promise<GenerateBaselineResult> {
  const outDir = path.resolve(options.outDir ?? DEFAULT_GENERATED_DIR);
  const cmdMap = await loadBaselineCmdMap();

  const compileResult = await compileProtoDirectory(BASELINE_SCHEMAS_DIR, {
    protoRoot: BASELINE_SCHEMAS_DIR,
    cmdMap,
  });

  await mkdir(outDir, { recursive: true });
  const cmdMapPath = path.join(outDir, "cmd_map.json");
  const descriptorPath = path.join(outDir, "descriptor.bin");

  await writeFile(cmdMapPath, `${JSON.stringify(cmdMap, null, 2)}\n`, "utf8");
  await writeFile(descriptorPath, compileResult.descriptorBytes);

  return {
    cmdMapPath,
    descriptorPath,
    cmdMap,
    compileResult,
  };
}
