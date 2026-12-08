#!/usr/bin/env python3
"""通用 Agent（Claude Code / Codex / 自定义命令）飞书监听与唤醒脚本模板（Python 3.14+ 纯标准库）。

支持：
1. 回放干跑验证（不触发外部 Agent）：
   larkport replay --last 100 --json | python generic_watcher.py --chat <chat_id> --agent claude --dry-run
2. 正式常驻监听（消费 larkport watch --cursor-file ... --json）：
   python generic_watcher.py --chat <chat_id> --agent claude
   python generic_watcher.py --chat <chat_id> --agent codex
   python generic_watcher.py --chat <chat_id> --agent custom --cmd "my-agent run --chat {chat_id}"
"""

import argparse
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import queue
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Literal

type JsonDict = dict[str, Any]
type BackfillPolicy = Literal["drop", "recent", "allow"]
type AgentPreset = Literal["claude", "codex", "custom"]
type HistoryFetcher = Callable[[str, int, str | None], list[JsonDict]]

# 可按需直接把固定监听的会话 ID 写入此处，省去每次传 --chat
DEFAULT_ALLOWED_CHATS: set[str] = set()

AGENT_PRESETS: dict[str, tuple[str, ...]] = {
    "claude": ("claude", "-p", "{prompt}"),
    "codex": ("codex", "exec", "{prompt}"),
}


@dataclass(slots=True)
class GenericWatcherConfig:
    allowed_chats: set[str] = field(default_factory=set)
    allow_all_chats: bool = False
    at_me_only: bool = False
    ignore_self: bool = False
    keywords: tuple[str, ...] = ()
    ignore_regex: re.Pattern[str] | None = None
    backfill_policy: BackfillPolicy = "recent"
    backfill_max_age_sec: float = 600.0
    debounce_sec: float = 3.0
    max_wait_sec: float = 15.0
    history_limit: int = 10
    dry_run: bool = False
    dry_run_fetch_history: bool = False
    agent: AgentPreset = "claude"
    cmd_template: tuple[str, ...] = ("claude", "-p", "{prompt}")
    archive_jsonl: Path | None = None
    dispatch_timeout_sec: float = 120.0
    larkport_bin: str = "larkport"
    cursor_file: Path = field(default_factory=lambda: Path.home() / ".larkport" / "generic.seq")
    account: str | None = None
    from_now: bool = False


@dataclass(slots=True)
class ChatBatch:
    chat_id: str
    chat_name: str
    chat_type: str
    account_id: str
    events: list[JsonDict]

    @property
    def chat_label(self) -> str:
        return self.chat_name or self.chat_id

    @property
    def seq_ids(self) -> list[int]:
        return [int(ev["seq_id"]) for ev in self.events if "seq_id" in ev]

    @property
    def msg_ids(self) -> list[str]:
        return [str(ev.get("data", {}).get("msg_id", "")) for ev in self.events]


@dataclass(slots=True)
class FilterDecision:
    accepted: bool
    reason: str


@dataclass(slots=True)
class _PendingChat:
    events: list[JsonDict]
    first_seen: float
    due_at: float


def log_err(message: str) -> None:
    print(f"[larkport-watcher] {message}", file=sys.stderr, flush=True)


def parse_timestamp(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        ts = float(value)
        return ts / 1000.0 if ts > 1e11 else ts
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    return None


def extract_event_timestamp(event: JsonDict) -> float | None:
    data = event.get("data")
    if isinstance(data, dict):
        ts = parse_timestamp(data.get("created_at"))
        if ts is not None:
            return ts
    return parse_timestamp(event.get("emitted_at"))


def evaluate_message_event(
    event: JsonDict,
    config: GenericWatcherConfig,
    *,
    now_epoch: float | None = None,
) -> FilterDecision:
    if event.get("event_type") != "message.received":
        return FilterDecision(False, "non_message_event")

    data = event.get("data")
    if not isinstance(data, dict):
        return FilterDecision(False, "missing_data")

    flags = data.get("flags") if isinstance(data.get("flags"), dict) else {}
    # 硬守卫 1：凡 LarkPort 主动发出的回声消息，无条件丢弃
    if flags.get("sent_by_larkport") is True:
        return FilterDecision(False, "sent_by_larkport")

    # 硬守卫 2：缺口补拉控制
    if event.get("delivery_mode") == "backfill":
        if config.backfill_policy == "drop":
            return FilterDecision(False, "backfill_dropped")
        if config.backfill_policy == "recent":
            created_ts = extract_event_timestamp(event)
            ref_now = time.time() if now_epoch is None else now_epoch
            if created_ts is None or (ref_now - created_ts) > config.backfill_max_age_sec:
                return FilterDecision(False, "backfill_stale")

    chat = data.get("chat") if isinstance(data.get("chat"), dict) else {}
    chat_id = str(chat.get("chat_id", "")).strip()
    if not chat_id:
        return FilterDecision(False, "missing_chat_id")

    # 硬守卫 3：会话白名单
    if config.allowed_chats:
        if chat_id not in config.allowed_chats:
            return FilterDecision(False, "chat_not_whitelisted")
    elif not config.allow_all_chats:
        return FilterDecision(False, "empty_chat_whitelist")

    sender = data.get("sender") if isinstance(data.get("sender"), dict) else {}
    if config.ignore_self and sender.get("is_self") is True:
        return FilterDecision(False, "sender_is_self")

    if config.at_me_only and flags.get("at_me") is not True:
        return FilterDecision(False, "not_at_me")

    content = data.get("content") if isinstance(data.get("content"), dict) else {}
    title = str(content.get("title") or "")
    text = str(content.get("text") or "")
    combined = f"{title}\n{text}".strip() if title else text.strip()

    if config.ignore_regex is not None and combined and config.ignore_regex.search(combined):
        return FilterDecision(False, "matched_ignore_regex")

    if config.keywords:
        lowered = combined.lower()
        if not any(kw.lower() in lowered for kw in config.keywords):
            return FilterDecision(False, "keyword_mismatch")

    return FilterDecision(True, "accepted")


class ChatDebouncer:
    """按 chat_id 合并短时间连发消息，并处理撤回事件。"""

    def __init__(self, debounce_sec: float = 3.0, max_wait_sec: float = 15.0) -> None:
        self.debounce_sec = max(0.0, debounce_sec)
        self.max_wait_sec = max(self.debounce_sec, max_wait_sec)
        self._pending: dict[str, _PendingChat] = {}

    def add(self, event: JsonDict, now: float) -> list[ChatBatch]:
        flushed = self.flush_due(now)
        chat_id = str(event["data"]["chat"]["chat_id"])

        if self.debounce_sec <= 0.0:
            flushed.append(self._make_batch(chat_id, [event]))
            return flushed

        pending = self._pending.get(chat_id)
        if pending is None:
            due_at = min(now + self.debounce_sec, now + self.max_wait_sec)
            self._pending[chat_id] = _PendingChat(
                events=[event],
                first_seen=now,
                due_at=due_at,
            )
        else:
            pending.events.append(event)
            hard_cap = pending.first_seen + self.max_wait_sec
            pending.due_at = min(now + self.debounce_sec, hard_cap)

        flushed.extend(self.flush_due(now))
        return flushed

    def recall(self, chat_id: str, msg_id: str) -> bool:
        pending = self._pending.get(chat_id)
        if pending is None or not msg_id:
            return False
        before = len(pending.events)
        pending.events = [
            ev for ev in pending.events if str(ev.get("data", {}).get("msg_id", "")) != msg_id
        ]
        removed = len(pending.events) < before
        if not pending.events:
            del self._pending[chat_id]
        return removed

    def next_due(self) -> float | None:
        if not self._pending:
            return None
        return min(item.due_at for item in self._pending.values())

    def flush_due(self, now: float) -> list[ChatBatch]:
        due_chats = [
            (item.first_seen, chat_id)
            for chat_id, item in self._pending.items()
            if item.due_at <= now
        ]
        due_chats.sort()
        return [self._pop_batch(chat_id) for _, chat_id in due_chats]

    def flush_all(self) -> list[ChatBatch]:
        ordered = sorted((item.first_seen, chat_id) for chat_id, item in self._pending.items())
        return [self._pop_batch(chat_id) for _, chat_id in ordered]

    def _pop_batch(self, chat_id: str) -> ChatBatch:
        pending = self._pending.pop(chat_id)
        return self._make_batch(chat_id, pending.events)

    @staticmethod
    def _make_batch(chat_id: str, events: list[JsonDict]) -> ChatBatch:
        last_event = events[-1]
        data = last_event.get("data", {})
        chat = data.get("chat", {}) if isinstance(data, dict) else {}
        return ChatBatch(
            chat_id=chat_id,
            chat_name=str(chat.get("name") or ""),
            chat_type=str(chat.get("chat_type") or "unknown"),
            account_id=str(last_event.get("account_id") or ""),
            events=events,
        )


def append_archive_jsonl(path: Path, event: JsonDict) -> None:
    """零 Token 机械归档示例：将命中的标准化事件追加至本地 JSONL。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event, ensure_ascii=False) + "\n")


def fetch_chat_history(
    larkport_bin: str,
    chat_id: str,
    limit: int,
    account: str | None = None,
    timeout_sec: float = 15.0,
) -> list[JsonDict]:
    if limit <= 0:
        return []
    cmd = [larkport_bin, "history", chat_id, "--limit", str(limit), "--json"]
    if account:
        cmd.extend(["--account", account])
    try:
        completed = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_sec,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log_err(f"拉取会话 {chat_id} 历史失败：{exc}")
        return []

    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip()
        log_err(f"larkport history 返回码 {completed.returncode}：{detail}")
        return []

    try:
        parsed = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        log_err(f"解析 larkport history 输出失败：{exc}")
        return []

    if isinstance(parsed, list):
        return [item for item in parsed if isinstance(item, dict)]
    if isinstance(parsed, dict):
        for key in ("messages", "items", "data"):
            value = parsed.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
    return []


def build_wakeup_prompt(batch: ChatBatch, history: list[JsonDict] | None = None) -> str:
    trigger_payload = [
        {
            "seq_id": ev.get("seq_id"),
            "delivery_mode": ev.get("delivery_mode"),
            "data": ev.get("data"),
        }
        for ev in batch.events
    ]
    lines = [
        "你由 LarkPort 飞书新消息唤醒。",
        "请结合下方触发消息与上下文自主决定下一步行动：",
        "- 若无需回复，可直接静默结束；",
        "- 若需查证信息、执行本地任务或下载附件，请自行调用对应工具；",
        "- 若决定回复，请自行调用 `larkport reply <msg_id> --text ... --json` 或 `larkport send --chat <chat_id> ... --json`。",
        "",
        "## 会话摘要",
        f"- account_id: {batch.account_id or '(default)'}",
        f"- chat_id: {batch.chat_id}",
        f"- chat_name: {batch.chat_label}",
        f"- chat_type: {batch.chat_type}",
        f"- batch_size: {len(batch.events)}",
        f"- seq_ids: {batch.seq_ids}",
        "",
        "## 触发消息（Event Envelope v1）",
        "```json",
        json.dumps(trigger_payload, ensure_ascii=False, indent=2),
        "```",
    ]
    if history:
        lines.extend(
            [
                "",
                f"## 近期历史上下文（最近 {len(history)} 条）",
                "```json",
                json.dumps(history, ensure_ascii=False, indent=2),
                "```",
            ]
        )
    return "\n".join(lines)


def build_command_invocation(
    batch: ChatBatch,
    prompt: str,
    config: GenericWatcherConfig,
) -> JsonDict:
    variables = {
        "prompt": prompt,
        "chat_id": batch.chat_id,
        "chat_name": batch.chat_label,
        "account_id": batch.account_id,
        "msg_count": str(len(batch.events)),
    }
    uses_prompt_arg = False
    argv: list[str] = []
    for token in config.cmd_template:
        if "{prompt}" in token:
            uses_prompt_arg = True
        rendered = token
        for key, value in variables.items():
            rendered = rendered.replace(f"{{{key}}}", value)
        argv.append(rendered)

    return {
        "argv": argv,
        "stdin": None if uses_prompt_arg else prompt,
    }


def dispatch_batch(
    batch: ChatBatch,
    config: GenericWatcherConfig,
    *,
    history_fetcher: HistoryFetcher | None = None,
) -> JsonDict:
    should_fetch = config.history_limit > 0 and (not config.dry_run or config.dry_run_fetch_history)
    if should_fetch:
        fetcher = history_fetcher or (
            lambda cid, lim, acc: fetch_chat_history(config.larkport_bin, cid, lim, acc)
        )
        history = fetcher(batch.chat_id, config.history_limit, config.account or batch.account_id or None)
    else:
        history = []

    prompt = build_wakeup_prompt(batch, history)
    invocation = build_command_invocation(batch, prompt, config)

    if config.dry_run:
        record: JsonDict = {
            "dry_run": True,
            "agent": config.agent,
            "account_id": batch.account_id,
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


def handle_parsed_event(
    event: JsonDict,
    config: GenericWatcherConfig,
    debouncer: ChatDebouncer,
    clock_now: float,
    *,
    epoch_now: float | None = None,
) -> list[ChatBatch]:
    event_type = event.get("event_type")
    if event_type == "account.status_changed":
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        status = data.get("status")
        account_id = event.get("account_id") or "default"
        reason = data.get("reason") or ""
        if status == "auth_required":
            log_err(
                f"警告：账号 {account_id} 登录态已失效（{reason}），请运行 `larkport login --account {account_id}`。"
            )
        else:
            log_err(f"账号 {account_id} 状态变更：{status}（{reason}）")
        return debouncer.flush_due(clock_now)

    if event_type == "message.recalled":
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        chat_id = str(data.get("chat_id") or "")
        msg_id = str(data.get("msg_id") or "")
        if debouncer.recall(chat_id, msg_id):
            log_err(f"消息 {msg_id} 已撤回，已从会话 {chat_id} 待发缓冲中移除")
        return debouncer.flush_due(clock_now)

    decision = evaluate_message_event(event, config, now_epoch=epoch_now)
    if not decision.accepted:
        return debouncer.flush_due(clock_now)

    if config.archive_jsonl is not None and not config.dry_run:
        append_archive_jsonl(config.archive_jsonl, event)

    return debouncer.add(event, clock_now)


def run_dry_run_lines(
    lines: Iterable[str],
    config: GenericWatcherConfig,
    *,
    epoch_now: float | None = None,
    history_fetcher: HistoryFetcher | None = None,
) -> list[JsonDict]:
    debouncer = ChatDebouncer(config.debounce_sec, config.max_wait_sec)
    results: list[JsonDict] = []
    sim_now = 0.0

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as exc:
            log_err(f"跳过非法 JSON 行：{exc}")
            continue
        if not isinstance(event, dict):
            continue

        ev_ts = extract_event_timestamp(event)
        if ev_ts is not None:
            sim_now = max(sim_now, ev_ts)

        batches = handle_parsed_event(
            event,
            config,
            debouncer,
            clock_now=sim_now,
            epoch_now=epoch_now,
        )
        for batch in batches:
            results.append(dispatch_batch(batch, config, history_fetcher=history_fetcher))

    for batch in debouncer.flush_all():
        results.append(dispatch_batch(batch, config, history_fetcher=history_fetcher))

    return results


def build_watch_command(config: GenericWatcherConfig) -> list[str]:
    config.cursor_file.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        config.larkport_bin,
        "watch",
        "--cursor-file",
        str(config.cursor_file),
        "--json",
    ]
    if config.account:
        cmd.extend(["--account", config.account])
    if config.from_now:
        cmd.append("--from-now")
    return cmd


def run_live(
    config: GenericWatcherConfig,
    *,
    dispatcher: Callable[[ChatBatch, GenericWatcherConfig], JsonDict] = dispatch_batch,
) -> int:
    cmd = build_watch_command(config)
    log_err(f"启动监听进程：{' '.join(cmd)}")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )
    assert proc.stdout is not None

    line_queue: queue.Queue[tuple[str, str | None]] = queue.Queue()
    stop_event = threading.Event()

    def _reader() -> None:
        assert proc.stdout is not None
        try:
            for line in proc.stdout:
                line_queue.put(("line", line))
        finally:
            line_queue.put(("eof", None))

    reader_thread = threading.Thread(target=_reader, daemon=True)
    reader_thread.start()

    def _handle_signal(signum: int, _frame: Any) -> None:
        log_err(f"收到信号 {signum}，正在优雅停止监听...")
        stop_event.set()
        if proc.poll() is None:
            proc.terminate()

    previous_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    debouncer = ChatDebouncer(config.debounce_sec, config.max_wait_sec)
    try:
        while not stop_event.is_set():
            next_due = debouncer.next_due()
            if next_due is None:
                timeout = 0.5
            else:
                timeout = max(0.0, min(next_due - time.monotonic(), 0.5))

            try:
                kind, payload = line_queue.get(timeout=timeout)
            except queue.Empty:
                for batch in debouncer.flush_due(time.monotonic()):
                    _safe_dispatch(batch, config, dispatcher)
                continue

            if kind == "eof":
                break

            line = (payload or "").strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                log_err(f"跳过非法 JSON 行：{exc}")
                continue
            if not isinstance(event, dict):
                continue

            batches = handle_parsed_event(
                event,
                config,
                debouncer,
                clock_now=time.monotonic(),
                epoch_now=time.time(),
            )
            for batch in batches:
                _safe_dispatch(batch, config, dispatcher)
    finally:
        for batch in debouncer.flush_all():
            _safe_dispatch(batch, config, dispatcher)
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        signal.signal(signal.SIGINT, previous_sigint)

    exit_code = proc.wait()
    if stop_event.is_set():
        return 0
    if exit_code == 3:
        log_err("LarkPort 单密钥鉴权失败，请检查 LARKPORT_TOKEN 或本地配置。")
    elif exit_code == 4:
        log_err("飞书账号登录态已失效，请运行 `larkport login` 重新扫码。")
    return exit_code


def _safe_dispatch(
    batch: ChatBatch,
    config: GenericWatcherConfig,
    dispatcher: Callable[[ChatBatch, GenericWatcherConfig], JsonDict],
) -> None:
    try:
        dispatcher(batch, config)
    except Exception as exc:
        log_err(f"唤醒分发失败（chat={batch.chat_id}）：{exc}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LarkPort 通用 Agent 监听与唤醒脚本（支持 Claude Code / Codex / 自定义命令）"
    )
    parser.add_argument("--dry-run", action="store_true", help="从 stdin 读取 NDJSON 干跑验证，不实际执行命令")
    parser.add_argument(
        "--dry-run-fetch-history",
        action="store_true",
        help="干跑模式下也调用 larkport history 拉取上下文",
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
        help="custom 模式命令模板（支持 {prompt} / {chat_id} / {chat_name} / {msg_count}；省略 {prompt} 则走 stdin）",
    )
    parser.add_argument(
        "--chat",
        action="append",
        default=[],
        help="允许触发的 chat_id 白名单（可重复传入；也可用 LARKPORT_WATCH_CHATS 逗号分隔）",
    )
    parser.add_argument("--allow-all-chats", action="store_true", help="显式放开会话白名单限制")
    parser.add_argument("--at-me-only", action="store_true", help="仅处理 @ 当前账号的消息")
    parser.add_argument("--ignore-self", action="store_true", help="忽略本人手动发送的消息（is_self=true）")
    parser.add_argument("--keyword", action="append", default=[], help="关键词过滤（命中任一即通过，可重复）")
    parser.add_argument("--ignore-regex", default="", help="忽略匹配该正则的短句或噪音消息")
    parser.add_argument(
        "--backfill-policy",
        choices=("drop", "recent", "allow"),
        default="recent",
        help="缺口补拉处理策略：drop | recent | allow",
    )
    parser.add_argument("--backfill-max-age-sec", type=float, default=600.0, help="recent 策略允许的最大补拉年龄（秒）")
    parser.add_argument("--debounce-sec", type=float, default=3.0, help="同会话防抖窗口（秒，默认 3.0）")
    parser.add_argument("--max-wait-sec", type=float, default=15.0, help="同会话防抖最长等待上限（秒，默认 15.0）")
    parser.add_argument("--history-limit", type=int, default=10, help="唤醒时附带的最近历史消息条数")
    parser.add_argument("--archive-jsonl", type=Path, default=None, help="可选：将命中事件零 Token 追加归档到本地 JSONL")
    parser.add_argument("--timeout-sec", type=float, default=120.0, help="单次外部命令超时（秒）")
    parser.add_argument("--larkport-bin", default="larkport", help="larkport CLI 可执行文件名或路径")
    parser.add_argument(
        "--cursor-file",
        type=Path,
        default=Path.home() / ".larkport" / "generic.seq",
        help="watch 游标持久化文件路径",
    )
    parser.add_argument("--account", default=os.environ.get("LARKPORT_ACCOUNT") or None, help="指定飞书账号别名")
    parser.add_argument("--from-now", action="store_true", help="首次启动仅监听当前时刻之后的新事件")
    return parser.parse_args(argv)


def config_from_args(args: argparse.Namespace) -> GenericWatcherConfig:
    env_chats = {
        cid.strip()
        for cid in os.environ.get("LARKPORT_WATCH_CHATS", "").split(",")
        if cid.strip()
    }
    allowed_chats = set(DEFAULT_ALLOWED_CHATS) | env_chats | {c.strip() for c in args.chat if c.strip()}
    ignore_pattern = re.compile(args.ignore_regex) if args.ignore_regex else None

    if args.agent == "custom":
        tokens = tuple(shlex.split(args.cmd))
        if not tokens:
            raise ValueError("--agent custom 必须提供非空的 --cmd 模板")
        cmd_template = tokens
    else:
        cmd_template = AGENT_PRESETS[args.agent]

    return GenericWatcherConfig(
        allowed_chats=allowed_chats,
        allow_all_chats=args.allow_all_chats,
        at_me_only=args.at_me_only,
        ignore_self=args.ignore_self,
        keywords=tuple(k for k in args.keyword if k),
        ignore_regex=ignore_pattern,
        backfill_policy=args.backfill_policy,
        backfill_max_age_sec=args.backfill_max_age_sec,
        debounce_sec=args.debounce_sec,
        max_wait_sec=args.max_wait_sec,
        history_limit=max(0, args.history_limit),
        dry_run=args.dry_run,
        dry_run_fetch_history=args.dry_run_fetch_history,
        agent=args.agent,
        cmd_template=cmd_template,
        archive_jsonl=args.archive_jsonl,
        dispatch_timeout_sec=args.timeout_sec,
        larkport_bin=args.larkport_bin,
        cursor_file=args.cursor_file,
        account=args.account,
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

    if not config.allowed_chats and not config.allow_all_chats:
        log_err(
            "安全守卫：请通过 --chat <chat_id>（或环境变量 LARKPORT_WATCH_CHATS）指定监听白名单；"
            "如确需监听全账号会话，请显式传入 --allow-all-chats。"
        )
        return 2

    if config.dry_run:
        run_dry_run_lines(sys.stdin, config)
        return 0

    return run_live(config)


if __name__ == "__main__":
    raise SystemExit(main())
