#!/usr/bin/env python3
"""Antigravity 飞书监听与双模式唤醒脚本参考模板（Python 3.14+ 纯标准库）。

支持两种运行形态：
1. 回放干跑验证（上线前必跑，零实际唤醒）：
   larkport replay --last 100 --json | python antigravity_watcher.py --chat <chat_id> --dry-run
2. 正式常驻监听（消费 larkport watch 的自动重连与游标续传）：
   python antigravity_watcher.py --chat <chat_id> --mode desktop --from-now
   python antigravity_watcher.py --self-chat-only --mode desktop --from-now
   python antigravity_watcher.py --chat <chat_id> --mode cli --cli-cmd "agy -p {prompt}"
"""

import argparse
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Literal
import urllib.error
import urllib.request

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
    handle_parsed_event,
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
    "BackfillPolicy",
    "CONNECT_CREATE_PATH",
    "ChatBatch",
    "ChatBatchDispatcher",
    "ChatDebouncer",
    "DEFAULT_ALLOWED_CHATS",
    "FilterDecision",
    "HistoryFetcher",
    "JsonDict",
    "WakeupMode",
    "WatcherConfig",
    "build_cli_invocation",
    "build_desktop_request",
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

type WakeupMode = Literal["desktop", "cli"]

# 可按需直接把固定监听的会话 ID 写入此处，省去每次传 --chat
DEFAULT_ALLOWED_CHATS: set[str] = set()

CONNECT_CREATE_PATH = "/product.v1.ConversationService/CreateConversation"


@dataclass(slots=True)
class WatcherConfig(BaseWatcherConfig):
    mode: WakeupMode = "desktop"
    ls_address: str = ""
    csrf_token: str = ""
    project_id: str = ""
    environment_id: str = ""
    model: str = ""
    extra_tags: tuple[str, ...] = ()
    cli_cmd: tuple[str, ...] = ("agy", "-p", "{prompt}")
    cursor_file: Path = field(default_factory=lambda: Path.home() / ".larkport" / "antigravity.seq")


def build_desktop_request(
    batch: ChatBatch,
    prompt: str,
    config: WatcherConfig,
    *,
    redact_token: bool = False,
) -> JsonDict:
    address = config.ls_address.strip() or "<ANTIGRAVITY_LS_ADDRESS>"
    if address.startswith(("http://", "https://")):
        url = f"{address.rstrip('/')}{CONNECT_CREATE_PATH}"
    else:
        url = f"http://{address.rstrip('/')}{CONNECT_CREATE_PATH}"

    raw_token = config.csrf_token.strip()
    if redact_token:
        header_token = "<REDACTED>" if raw_token else "<ANTIGRAVITY_CSRF_TOKEN>"
    else:
        header_token = raw_token

    tags = ["larkport", f"chat:{batch.chat_id}", *config.extra_tags]
    payload: JsonDict = {
        "title": f"飞书消息 · {batch.chat_label} ({len(batch.events)}条)",
        "tags": tags,
        "prompt": [{"text": prompt}],
    }
    if config.project_id:
        payload["projectId"] = config.project_id
        if config.environment_id:
            payload["environmentId"] = config.environment_id
    if config.model:
        payload["model"] = config.model

    return {
        "url": url,
        "headers": {
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": header_token,
        },
        "payload": payload,
    }


def build_cli_invocation(batch: ChatBatch, prompt: str, config: WatcherConfig) -> JsonDict:
    return render_command_template(batch, prompt, config.cli_cmd, account=config.account)


def dispatch_batch(
    batch: ChatBatch,
    config: WatcherConfig,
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

    if config.dry_run:
        dispatch_preview = (
            build_desktop_request(batch, prompt, config, redact_token=True)
            if config.mode == "desktop"
            else build_cli_invocation(batch, prompt, config)
        )
        record: JsonDict = {
            "dry_run": True,
            "mode": config.mode,
            "account_id": effective_account or "",
            "chat_id": batch.chat_id,
            "chat_name": batch.chat_label,
            "seq_ids": batch.seq_ids,
            "msg_ids": batch.msg_ids,
            "dispatch": dispatch_preview,
        }
        print(json.dumps(record, ensure_ascii=False), flush=True)
        return record

    if config.mode == "desktop":
        return _dispatch_desktop(batch, prompt, config)
    return _dispatch_cli(batch, prompt, config)


def _dispatch_desktop(batch: ChatBatch, prompt: str, config: WatcherConfig) -> JsonDict:
    if not config.ls_address.strip() or not config.csrf_token.strip():
        raise RuntimeError(
            "Antigravity desktop 模式需要 ANTIGRAVITY_LS_ADDRESS 与 ANTIGRAVITY_CSRF_TOKEN"
        )
    req_spec = build_desktop_request(batch, prompt, config, redact_token=False)
    body = json.dumps(req_spec["payload"], ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        req_spec["url"],
        data=body,
        headers=req_spec["headers"],
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=config.dispatch_timeout_sec) as response:
            raw = response.read().decode("utf-8", errors="replace")
            parsed = json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"调用 CreateConversation 失败（HTTP {exc.code}）：{detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"连接 Antigravity Language Server 失败：{exc.reason}") from exc

    conv_id = parsed.get("conversation", {}).get("id") if isinstance(parsed, dict) else None
    log_err(
        f"已创建 Antigravity 桌面会话：id={conv_id or '未知'}，"
        f"chat={batch.chat_label}，msgs={len(batch.events)}"
    )
    return {"ok": True, "mode": "desktop", "conversation_id": conv_id, "response": parsed}


def _dispatch_cli(batch: ChatBatch, prompt: str, config: WatcherConfig) -> JsonDict:
    invocation = build_cli_invocation(batch, prompt, config)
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
        raise RuntimeError(f"无头 CLI 退出码 {completed.returncode}: {detail}")
    log_err(f"无头 CLI 执行完成：chat={batch.chat_label}，msgs={len(batch.events)}")
    return {
        "ok": True,
        "mode": "cli",
        "returncode": completed.returncode,
        "stdout": completed.stdout,
    }


def run_dry_run_lines(
    lines: Iterable[str],
    config: WatcherConfig,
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
    )


def run_live(
    config: WatcherConfig,
    *,
    dispatcher: Callable[[ChatBatch, WatcherConfig], JsonDict] = dispatch_batch,
) -> int:
    return _core_run_live(config, dispatcher=dispatcher)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LarkPort Antigravity 监听与唤醒脚本（支持桌面可见会话与无头 CLI 双模式）"
    )
    add_common_filter_args(
        parser,
        default_cursor_name="antigravity.seq",
        default_timeout_sec=60.0,
    )
    parser.add_argument(
        "--mode",
        choices=("desktop", "cli"),
        default="desktop",
        help="唤醒模式：desktop（ConversationService/CreateConversation）或 cli（无头命令行）",
    )
    parser.add_argument(
        "--ls-address",
        default=os.environ.get("ANTIGRAVITY_LS_ADDRESS", ""),
        help="Antigravity Language Server 地址（默认读取 ANTIGRAVITY_LS_ADDRESS）",
    )
    parser.add_argument(
        "--csrf-token",
        default=os.environ.get("ANTIGRAVITY_CSRF_TOKEN", ""),
        help="Antigravity CSRF Token（默认读取 ANTIGRAVITY_CSRF_TOKEN）",
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("ANTIGRAVITY_PROJECT_ID", ""),
        help="可选目标项目 ID（默认读取 ANTIGRAVITY_PROJECT_ID）",
    )
    parser.add_argument(
        "--environment-id",
        default=os.environ.get("ANTIGRAVITY_ENVIRONMENT_ID", ""),
        help="可选目标环境 ID（需配合 --project-id）",
    )
    parser.add_argument("--model", default="", help="可选覆盖模型别名或 ID（省略则使用 Antigravity 默认值）")
    parser.add_argument("--tag", action="append", default=[], help="附加到桌面会话的额外 tag（可重复）")
    parser.add_argument(
        "--cli-cmd",
        default="agy -p {prompt}",
        help="cli 模式命令模板（支持 {prompt} / {chat_id} / {chat_name} / {account_id} / {msg_count}，省略 {prompt} 则走 stdin）",
    )
    return parser.parse_args(argv)


def config_from_args(args: argparse.Namespace) -> WatcherConfig:
    allowed_chats = resolve_allowed_chats(DEFAULT_ALLOWED_CHATS, args.chat)
    allowed_senders = {s.strip() for s in args.sender if s.strip()}
    ignore_pattern = re.compile(args.ignore_regex) if args.ignore_regex else None
    cli_tokens = split_command_template(args.cli_cmd)
    if not cli_tokens:
        raise ValueError("--cli-cmd 不能为空")

    return WatcherConfig(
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
        mode=args.mode,
        ls_address=args.ls_address,
        csrf_token=args.csrf_token,
        project_id=args.project_id,
        environment_id=args.environment_id,
        model=args.model,
        extra_tags=tuple(t.strip() for t in args.tag if t.strip()),
        cli_cmd=cli_tokens,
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

    if config.mode == "desktop" and (not config.ls_address.strip() or not config.csrf_token.strip()):
        log_err(
            "desktop 模式缺少 ANTIGRAVITY_LS_ADDRESS 或 ANTIGRAVITY_CSRF_TOKEN；"
            "请从 Antigravity 环境运行，或切换 --mode cli。"
        )
        return 2

    return run_live(config)


if __name__ == "__main__":
    raise SystemExit(main())
