#!/usr/bin/env node
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { parseArgs } from "node:util";
import { extractFromSources, type SourceUnit } from "./ast-extractor.ts";
import {
  DEFAULT_GENERATED_DIR,
  generateBaselineArtifacts,
  loadBaselineCmdMap,
} from "./baseline.ts";
import { compileProtoDirectory } from "./descriptor-compiler.ts";
import { fetchLiveWebChunks, loadLocalJsSources, type Region } from "./fetcher.ts";
import { buildNormalizedCmdMap, renderNormalizedProtoFiles } from "./proto-normalizer.ts";
import { diffSchemas, formatDiffReport } from "./schema-diff.ts";
import type { CmdMapFile } from "./types.ts";

const HELP_TEXT = `larkport-proto-extractor — Clean-room Protobuf & IM command extractor for LarkPort

Usage:
  larkport-proto-extractor <command> [options]

Commands:
  extract   Scan local JS bundles or fetch public Feishu/Lark Web assets into .proto + cmd_map.json
  compile   Compile .proto files into a binary FileDescriptorSet (descriptor.bin) and validate cmd_map.json
  diff      Compare two cmd_map.json (and optional descriptor.bin) baselines for schema drift
  generate  Compile clean-room baseline schemas into proto/generated/{cmd_map.json,descriptor.bin}

Options (extract):
  -i, --input <path>        Local JS file or directory of JS chunks to scan
  -u, --url <url>           Live Web messenger URL to fetch
  -r, --region <region>     Region shortcut when fetching live: feishu | lark (default: feishu)
      --cookie <string>     Optional Cookie header (or LARKPORT_FEISHU_COOKIE env)
  -o, --out <dir>           Output directory for extracted .proto files and cmd_map.json (default: ./extracted)
      --package <name>      Default protobuf package name (default: larkport.im.v1)
      --merge-baseline      Merge extracted commands onto the clean-room baseline registry
      --max-chunks <n>      Max JS chunks to download in live mode (default: 40)
      --json                Emit machine-readable JSON summary to stdout

Options (compile):
  -i, --input <path>        Input .proto file or directory
      --proto-root <dir>    Root directory for computing relative FileDescriptorProto names
  -o, --out <file>          Output FileDescriptorSet path (default: ../../proto/generated/descriptor.bin)
      --cmd-map <file>      Optional cmd_map.json to validate against compiled message descriptors
      --json                Emit machine-readable JSON summary to stdout

Options (diff):
      --base <file>         Baseline cmd_map.json
      --next <file>         Candidate cmd_map.json
      --base-desc <file>    Optional baseline descriptor.bin
      --next-desc <file>    Optional candidate descriptor.bin
      --fail-on-breaking    Exit with status 2 if breaking changes are detected
      --json                Emit machine-readable JSON diff report to stdout

Options (generate):
  -o, --out-dir <dir>       Target directory (default: ../../proto/generated)
      --json                Emit machine-readable JSON summary to stdout
`;

async function runExtract(args: string[]): Promise<number> {
  const { values } = parseArgs({
    args,
    options: {
      input: { type: "string", short: "i" },
      url: { type: "string", short: "u" },
      region: { type: "string", short: "r" },
      cookie: { type: "string" },
      out: { type: "string", short: "o", default: "./extracted" },
      package: { type: "string", default: "larkport.im.v1" },
      "merge-baseline": { type: "boolean", default: false },
      "max-chunks": { type: "string" },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
    },
  });

  if (values.help) {
    process.stdout.write(HELP_TEXT);
    return 0;
  }

  let sources: SourceUnit[] = [];
  const fetchWarnings: string[] = [];
  let authRedirectDetected = false;

  if (values.input) {
    sources = await loadLocalJsSources(values.input);
  } else {
    const region = (values.region === "lark" ? "lark" : "feishu") as Region;
    const maxChunks = values["max-chunks"] ? Number.parseInt(values["max-chunks"], 10) : undefined;
    const liveReport = await fetchLiveWebChunks({
      url: values.url,
      region,
      cookie: values.cookie ?? process.env.LARKPORT_FEISHU_COOKIE,
      ...(maxChunks && Number.isFinite(maxChunks) ? { maxChunks } : {}),
    });
    authRedirectDetected = liveReport.authRedirectDetected;
    fetchWarnings.push(...liveReport.warnings);
    sources = liveReport.downloadedChunks.map((c) => ({
      sourceName: c.url,
      code: c.content,
    }));
  }

  const report = extractFromSources(sources, { defaultPackage: values.package });
  const baselineCmdMap = values["merge-baseline"] ? await loadBaselineCmdMap() : undefined;

  const protoFiles = renderNormalizedProtoFiles([...report.packages.values()], {
    defaultPackage: values.package,
    degradeUnresolvedTypes: true,
  });
  const cmdMap = buildNormalizedCmdMap(report, {
    defaultPackage: values.package,
    baselineCmdMap,
  });

  const outDir = path.resolve(values.out);
  const protoOutDir = path.join(outDir, "proto");
  await mkdir(protoOutDir, { recursive: true });

  const writtenProtoPaths: string[] = [];
  for (const pf of protoFiles) {
    const target = path.join(protoOutDir, pf.relativePath);
    await mkdir(path.dirname(target), { recursive: true });
    await writeFile(target, pf.content, "utf8");
    writtenProtoPaths.push(target);
  }

  const cmdMapPath = path.join(outDir, "cmd_map.json");
  await writeFile(cmdMapPath, `${JSON.stringify(cmdMap, null, 2)}\n`, "utf8");

  const summary = {
    filesScanned: report.filesScanned,
    authRedirectDetected,
    protoFilesWritten: writtenProtoPaths,
    cmdMapPath,
    commandCount: cmdMap.commands.length,
    stats: report.stats,
    warnings: [...fetchWarnings, ...report.parseWarnings],
  };

  if (values.json) {
    process.stdout.write(`${JSON.stringify(summary, null, 2)}\n`);
  } else {
    process.stdout.write(
      `Extracted ${report.filesScanned} JS file(s): ${protoFiles.length} .proto file(s), ${cmdMap.commands.length} command(s) -> ${outDir}\n`,
    );
    for (const w of summary.warnings) {
      process.stderr.write(`warn: ${w}\n`);
    }
  }
  return 0;
}

async function runCompile(args: string[]): Promise<number> {
  const { values } = parseArgs({
    args,
    options: {
      input: { type: "string", short: "i" },
      "proto-root": { type: "string" },
      out: { type: "string", short: "o", default: path.join(DEFAULT_GENERATED_DIR, "descriptor.bin") },
      "cmd-map": { type: "string" },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
    },
  });

  if (values.help) {
    process.stdout.write(HELP_TEXT);
    return 0;
  }

  if (!values.input) {
    process.stderr.write("error: compile requires --input <proto-file-or-dir>\n");
    return 2;
  }

  let cmdMap: CmdMapFile | undefined;
  if (values["cmd-map"]) {
    const raw = await readFile(path.resolve(values["cmd-map"]), "utf8");
    cmdMap = JSON.parse(raw) as CmdMapFile;
  }

  const result = await compileProtoDirectory(values.input, {
    protoRoot: values["proto-root"],
    cmdMap,
  });

  const outPath = path.resolve(values.out);
  await mkdir(path.dirname(outPath), { recursive: true });
  await writeFile(outPath, result.descriptorBytes);

  const summary = {
    outputPath: outPath,
    bytes: result.descriptorBytes.byteLength,
    fileCount: result.fileCount,
    messageCount: result.messageCount,
    enumCount: result.enumCount,
    validatedCommands: result.validatedCommands,
    warnings: result.warnings,
  };

  if (values.json) {
    process.stdout.write(`${JSON.stringify(summary, null, 2)}\n`);
  } else {
    process.stdout.write(
      `Compiled ${result.fileCount} .proto file(s) (${result.messageCount} messages, ${result.enumCount} enums, ${result.descriptorBytes.byteLength} bytes) -> ${outPath}\n`,
    );
    if (result.validatedCommands > 0) {
      process.stdout.write(`Validated ${result.validatedCommands} command mappings in cmd_map.json\n`);
    }
    for (const w of result.warnings) {
      process.stderr.write(`warn: ${w}\n`);
    }
  }
  return 0;
}

async function runDiff(args: string[]): Promise<number> {
  const { values } = parseArgs({
    args,
    options: {
      base: { type: "string" },
      next: { type: "string" },
      "base-desc": { type: "string" },
      "next-desc": { type: "string" },
      "fail-on-breaking": { type: "boolean", default: false },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
    },
  });

  if (values.help) {
    process.stdout.write(HELP_TEXT);
    return 0;
  }

  if (!values.base || !values.next) {
    process.stderr.write("error: diff requires --base <cmd_map.json> and --next <cmd_map.json>\n");
    return 2;
  }

  const baseCmdMap = JSON.parse(await readFile(path.resolve(values.base), "utf8")) as CmdMapFile;
  const nextCmdMap = JSON.parse(await readFile(path.resolve(values.next), "utf8")) as CmdMapFile;
  const baseDescriptor = values["base-desc"]
    ? new Uint8Array(await readFile(path.resolve(values["base-desc"])))
    : undefined;
  const nextDescriptor = values["next-desc"]
    ? new Uint8Array(await readFile(path.resolve(values["next-desc"])))
    : undefined;

  const report = diffSchemas({
    baseCmdMap,
    nextCmdMap,
    baseDescriptor,
    nextDescriptor,
  });

  if (values.json) {
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  } else {
    process.stdout.write(`${formatDiffReport(report)}\n`);
  }

  if (values["fail-on-breaking"] && report.hasBreakingChanges) {
    return 2;
  }
  return 0;
}

async function runGenerate(args: string[]): Promise<number> {
  const { values } = parseArgs({
    args,
    options: {
      "out-dir": { type: "string", short: "o", default: DEFAULT_GENERATED_DIR },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
    },
  });

  if (values.help) {
    process.stdout.write(HELP_TEXT);
    return 0;
  }

  const result = await generateBaselineArtifacts({ outDir: values["out-dir"] });
  const summary = {
    cmdMapPath: result.cmdMapPath,
    descriptorPath: result.descriptorPath,
    descriptorBytes: result.compileResult.descriptorBytes.byteLength,
    fileCount: result.compileResult.fileCount,
    messageCount: result.compileResult.messageCount,
    enumCount: result.compileResult.enumCount,
    commandCount: result.cmdMap.commands.length,
  };

  if (values.json) {
    process.stdout.write(`${JSON.stringify(summary, null, 2)}\n`);
  } else {
    process.stdout.write(
      `Generated baseline artifacts:\n  - ${result.cmdMapPath} (${result.cmdMap.commands.length} commands)\n  - ${result.descriptorPath} (${result.compileResult.descriptorBytes.byteLength} bytes, ${result.compileResult.messageCount} messages, ${result.compileResult.enumCount} enums)\n`,
    );
  }
  return 0;
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<number> {
  const [command, ...rest] = argv;
  if (!command || command === "-h" || command === "--help") {
    process.stdout.write(HELP_TEXT);
    return 0;
  }

  switch (command) {
    case "extract":
      return runExtract(rest);
    case "compile":
      return runCompile(rest);
    case "diff":
      return runDiff(rest);
    case "generate":
      return runGenerate(rest);
    default:
      process.stderr.write(`error: unknown command "${command}"\n\n${HELP_TEXT}`);
      return 2;
  }
}

// Run when invoked directly as CLI
const isDirectExecution =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === path.resolve(import.meta.filename);

if (isDirectExecution) {
  main()
    .then((code) => {
      process.exitCode = code;
    })
    .catch((err) => {
      process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`);
      process.exitCode = 1;
    });
}
