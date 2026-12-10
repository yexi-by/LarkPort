#!/usr/bin/env python3
"""通用 Agent（Claude Code / Codex / 自定义命令）飞书监听与唤醒脚本模板（Python 3.14+ 纯标准库）。

支持：
1. 回放干跑验证（不触发外部 Agent）：
   larkport replay --last 100 --json | python generic_watcher.py --chat <chat_id> --agent claude --dry-run
2. 正式常驻监听（消费 larkport watch --cursor-file ... --json）：
   python generic_watcher.py --chat <chat_id> --agent claude --from-now
   python generic_watcher.py --self-chat-only --agent codex --from-now
   python generic_watcher.py --chat <chat_id> --agent custom --cmd "my-agent run --chat {chat_id}"
"""

import argparse
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Literal

from watcher_core import (
    BackfillPolicy,
    BaseWatcherConfig,
    ChatBatch,
    ChatBatchDispatcher,
    ChatDebouncer,
    FilterDecision,
    HistoryFetcher,
    JsonDict,
    add_common_filter_args,
    build_wakeup_prompt,
    build_watch_command,
    evaluate_message_event,
    extract_event_timestamp,
    fetch_chat_history,
    handle_parsed_event as _core_handle_parsed_event,
    log_err,
    parse_timestamp,
    render_command_template,
    resolve_allowed_chats,
    resolve_effective_account,
    run_dry_run_lines as _core_run_dry_run_lines,
    run_live as _core_run_live,
    split_command_template,
    validate_chat_guardrail,
)

__all__ = [
    "AGENT_PRESETS",
    "AgentPreset",
    "BackfillPolicy",
    "ChatBatch",
    "ChatBatchDispatcher",
    "ChatDebouncer",
    "DEFAULT_ALLOWED_CHATS",
    "FilterDecision",
    "GenericWatcherConfig",
    "HistoryFetcher",
    "JsonDict",
    "append_archive_jsonl",
    "build_command_invocation",
    "build_wakeup_prompt",
    "build_watch_command",
    "config_from_args",
    "dispatch_batch",
    "evaluate_message_event",
    "extract_event_timestamp",
    "fetch_chat_history",
    "handle_parsed_event",
    "log_err",
    "main",
    "parse_args",
    "parse_timestamp",
    "run_dry_run_lines",
    "run_live",
    "split_command_template",
]

type AgentPreset = Literal["claude", "codex", "custom"]

# 可按需直接把固定监听的会话 ID 写入此处，省去每次传 --chat
DEFAULT_ALLOWED_CHATS: set[str] = set()

AGENT_PRESETS: dict[str, tuple[str, ...]] = {
    "claude": ("claude", "-p", "{prompt}"),
    "codex": ("codex", "exec", "{prompt}"),
}


@dataclass(slots=True)
class GenericWatcherConfig(BaseWatcherConfig):
    agent: AgentPreset = "claude"
    cmd_template: tuple[str, ...] = ("claude", "-p", "{prompt}")
    archive_jsonl: Path | None = None
    dispatch_timeout_sec: float = 120.0
    cursor_file: Path = field(default_factory=lambda: Path.home() / ".larkport" / "generic.seq")


def append_archive_jsonl(path: Path, event: JsonDict) -> None:
    """零 Token 机械归档示例：将命中的标准化事件追加至本地 JSONL。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event, ensure_ascii=False) + "\n")


def build_command_invocation(
    batch: ChatBatch,
    prompt: str,
    config: GenericWatcherConfig,
) -> JsonDict:
    return render_command_template(batch, prompt, config.cmd_template, account=config.account)


def dispatch_batch(
    batch: ChatBatch,
    config: GenericWatcherConfig,
    *,
    history_fetcher: HistoryFetcher | None = None,
) -> JsonDict:
    effective_account = resolve_effective_account(batch, config.account)
    should_fetch = config.history_limit > 0 and (not config.dry_run or config.dry_run_fetch_history)
    if should_fetch:
        fetcher = history_fetcher or (
            lambda cid, lim, acc: fetch_chat_history(
                config.larkport_bin,
                cid,
                lim,
                acc,
                profile=config.profile,
            )
        )
        history = fetcher(batch.chat_id, config.history_limit, effective_account)
    else:
        history = []

    prompt = build_wakeup_prompt(
        batch,
        history,
        profile=config.profile,
        account=config.account,
    )
    invocation = build_command_invocation(batch, prompt, config)

    if config.dry_run:
        record: JsonDict = {
            "dry_run": True,
            "agent": config.agent,
            "account_id": effective_account or "",
            "chat_id": batch.chat_id,
            "chat_name": batch.chat_label,
            "seq_ids": batch.seq_ids,
            "msg_ids": batch.msg_ids,
            "dispatch": invocation,
        }
        print(json.dumps(record, ensure_ascii=False), flush=True)
        return record

    completed = subprocess.run(
        invocation["argv"],
        input=invocation["stdin"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=config.dispatch_timeout_sec,
        check=False,
    )
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise RuntimeError(f"目标命令 {invocation['argv'][0]} 返回码 {completed.returncode}: {detail}")
    log_err(f"已完成唤醒（agent={config.agent} chat={batch.chat_label} msgs={len(batch.events)}）")
    return {
        "ok": True,
        "agent": config.agent,
        "returncode": completed.returncode,
        "stdout": completed.stdout,
    }


def _archive_hook(config: GenericWatcherConfig) -> Callable[[JsonDict], None] | None:
    if config.archive_jsonl is None or config.dry_run:
        return None
    archive_path = config.archive_jsonl
    return lambda event: append_archive_jsonl(archive_path, event)


def handle_parsed_event(
    event: JsonDict,
    config: GenericWatcherConfig,
    debouncer: ChatDebouncer,
    clock_now: float,
    *,
    epoch_now: float | None = None,
) -> list[ChatBatch]:
    return _core_handle_parsed_event(
        event,
        config,
        debouncer,
        clock_now,
        epoch_now=epoch_now,
        on_accepted=_archive_hook(config),
    )


def run_dry_run_lines(
    lines: Iterable[str],
    config: GenericWatcherConfig,
    *,
    epoch_now: float | None = None,
    history_fetcher: HistoryFetcher | None = None,
) -> list[JsonDict]:
    return _core_run_dry_run_lines(
        lines,
        config,
        dispatch_fn=lambda batch, cfg, fetcher: dispatch_batch(batch, cfg, history_fetcher=fetcher),
        epoch_now=epoch_now,
        history_fetcher=history_fetcher,
        on_accepted=_archive_hook(config),
    )


def run_live(
    config: GenericWatcherConfig,
    *,
    dispatcher: Callable[[ChatBatch, GenericWatcherConfig], JsonDict] = dispatch_batch,
) -> int:
    return _core_run_live(
        config,
        dispatcher=dispatcher,
        on_accepted=_archive_hook(config),
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LarkPort 通用 Agent 监听与唤醒脚本（支持 Claude Code / Codex / 自定义命令）"
    )
    add_common_filter_args(
        parser,
        default_cursor_name="generic.seq",
        default_timeout_sec=120.0,
    )
    parser.add_argument(
        "--agent",
        choices=("claude", "codex", "custom"),
        default="claude",
        help="目标 Agent 预设：claude | codex | custom",
    )
    parser.add_argument(
        "--cmd",
        default="",
        help="custom 模式命令模板（支持 {prompt} / {chat_id} / {chat_name} / {account_id} / {msg_count}；省略 {prompt} 则走 stdin）",
    )
    parser.add_argument("--archive-jsonl", type=Path, default=None, help="可选：将命中事件零 Token 追加归档到本地 JSONL")
    return parser.parse_args(argv)


def config_from_args(args: argparse.Namespace) -> GenericWatcherConfig:
    allowed_chats = resolve_allowed_chats(DEFAULT_ALLOWED_CHATS, args.chat)
    allowed_senders = {s.strip() for s in args.sender if s.strip()}
    ignore_pattern = re.compile(args.ignore_regex) if args.ignore_regex else None

    if args.agent == "custom":
        tokens = split_command_template(args.cmd)
        if not tokens:
            raise ValueError("--agent custom 必须提供非空的 --cmd 模板")
        cmd_template = tokens
    else:
        cmd_template = AGENT_PRESETS[args.agent]

    return GenericWatcherConfig(
        allowed_chats=allowed_chats,
        allow_all_chats=args.allow_all_chats,
        self_chat_only=args.self_chat_only,
        allowed_senders=allowed_senders,
        at_me_only=args.at_me_only,
        ignore_self=args.ignore_self,
        ignore_bots=args.ignore_bots,
        keywords=tuple(k for k in args.keyword if k),
        ignore_regex=ignore_pattern,
        backfill_policy=args.backfill_policy,
        backfill_max_age_sec=args.backfill_max_age_sec,
        debounce_sec=args.debounce_sec,
        max_wait_sec=args.max_wait_sec,
        history_limit=max(0, args.history_limit),
        dry_run=args.dry_run,
        dry_run_fetch_history=args.dry_run_fetch_history,
        max_workers=max(1, args.max_workers),
        agent=args.agent,
        cmd_template=cmd_template,
        archive_jsonl=args.archive_jsonl,
        dispatch_timeout_sec=args.timeout_sec,
        larkport_bin=args.larkport_bin,
        cursor_file=args.cursor_file,
        profile=(args.profile or "").strip() or None,
        account=(args.account or "").strip() or None,
        from_now=args.from_now,
    )


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    args = parse_args(argv)
    try:
        config = config_from_args(args)
    except (ValueError, re.error) as exc:
        log_err(f"参数错误：{exc}")
        return 2

    if not validate_chat_guardrail(config):
        return 2

    if config.dry_run:
        run_dry_run_lines(sys.stdin, config)
        return 0

    return run_live(config)


if __name__ == "__main__":
    raise SystemExit(main())
