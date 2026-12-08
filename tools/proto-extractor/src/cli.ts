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

const HELP_TEXT = `larkport-proto-extractor —— LarkPort 独立实现的 Protobuf 与 IM 命令抽取工具

用法：
  larkport-proto-extractor <command> [options]

命令：
  extract   扫描本地 JS Bundle 或抓取公开飞书 / Lark Web 资源，生成 .proto 与 cmd_map.json
  compile   将 .proto 文件编译为二进制 FileDescriptorSet（descriptor.bin）并校验 cmd_map.json
  diff      对比两份 cmd_map.json（及可选的 descriptor.bin）以检测 Schema 变更
  generate  编译基线 Schema 并生成 proto/generated/{cmd_map.json,descriptor.bin}

选项（extract）：
  -i, --input <path>        待扫描的本地 JS 文件或分片目录
  -u, --url <url>           待抓取的在线 Web 消息页 URL
  -r, --region <region>     在线抓取的区域快捷选项：feishu | lark（默认：feishu）
      --cookie <string>     可选 Cookie 请求头（默认读取环境变量 LARKPORT_FEISHU_COOKIE）
  -o, --out <dir>           输出抽取后的 .proto 与 cmd_map.json 的目录（默认：./extracted）
      --package <name>      默认 Protobuf 包名（默认：larkport.im.v1）
      --merge-baseline      将抽取结果合并到基线命令注册表之上
      --max-chunks <n>      在线抓取模式下最多下载的 JS 分片数（默认：40）
      --json                向 stdout 输出机器可读的 JSON 摘要

选项（compile）：
  -i, --input <path>        输入的 .proto 文件或目录
      --proto-root <dir>    用于计算 FileDescriptorProto 相对路径名的根目录
  -o, --out <file>          输出 FileDescriptorSet 的文件路径（默认：../../proto/generated/descriptor.bin）
      --cmd-map <file>      可选：与编译产物消息描述符交叉校验的 cmd_map.json
      --json                向 stdout 输出机器可读的 JSON 摘要

选项（diff）：
      --base <file>         基线 cmd_map.json
      --next <file>         待比对的新版 cmd_map.json
      --base-desc <file>    可选：基线 descriptor.bin
      --next-desc <file>    可选：待比对的新版 descriptor.bin
      --fail-on-breaking    检测到破坏性变更时以退出码 2 结束
      --json                向 stdout 输出机器可读的 JSON 差异报告

选项（generate）：
  -o, --out-dir <dir>       产物输出目录（默认：../../proto/generated）
      --json                向 stdout 输出机器可读的 JSON 摘要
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
      `已扫描 ${report.filesScanned} 个 JS 文件：生成 ${protoFiles.length} 个 .proto 文件、${cmdMap.commands.length} 条命令 -> ${outDir}\n`,
    );
    for (const w of summary.warnings) {
      process.stderr.write(`警告：${w}\n`);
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
    process.stderr.write("错误：compile 命令必须提供 --input <proto文件或目录>\n");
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
      `已编译 ${result.fileCount} 个 .proto 文件（${result.messageCount} 个消息，${result.enumCount} 个枚举，${result.descriptorBytes.byteLength} 字节）-> ${outPath}\n`,
    );
    if (result.validatedCommands > 0) {
      process.stdout.write(`已校验 cmd_map.json 中的 ${result.validatedCommands} 条命令映射\n`);
    }
    for (const w of result.warnings) {
      process.stderr.write(`警告：${w}\n`);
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
    process.stderr.write("错误：diff 命令必须提供 --base <cmd_map.json> 与 --next <cmd_map.json>\n");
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
      `已生成基线产物：\n  - ${result.cmdMapPath}（${result.cmdMap.commands.length} 条命令）\n  - ${result.descriptorPath}（${result.compileResult.descriptorBytes.byteLength} 字节，${result.compileResult.messageCount} 个消息，${result.compileResult.enumCount} 个枚举）\n`,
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
      process.stderr.write(`错误：未知命令 "${command}"\n\n${HELP_TEXT}`);
      return 2;
  }
}

// 直接作为 CLI 执行时启动入口
const isDirectExecution =
  process.argv[1] !== undefined &&
  path.resolve(process.argv[1]) === path.resolve(import.meta.filename);

if (isDirectExecution) {
  main()
    .then((code) => {
      process.exitCode = code;
    })
    .catch((err) => {
      process.stderr.write(`错误：${err instanceof Error ? err.message : String(err)}\n`);
      process.exitCode = 1;
    });
}
