#!/usr/bin/env python3
"""Antigravity 飞书监听与双模式唤醒脚本参考模板（Python 3.14+ 纯标准库）。

支持两种运行形态：
1. 回放干跑验证（上线前必跑，零实际唤醒）：
   larkport replay --last 100 --json | python antigravity_watcher.py --chat <chat_id> --dry-run
2. 正式常驻监听（消费 larkport watch 的自动重连与游标续传）：
   python antigravity_watcher.py --chat <chat_id> --mode desktop
   python antigravity_watcher.py --chat <chat_id> --mode cli --cli-cmd "agy -p {prompt}"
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
import urllib.error
import urllib.request

type JsonDict = dict[str, Any]
type BackfillPolicy = Literal["drop", "recent", "allow"]
type WakeupMode = Literal["desktop", "cli"]
type HistoryFetcher = Callable[[str, int, str | None], list[JsonDict]]

# 可按需直接把固定监听的会话 ID 写入此处，省去每次传 --chat
DEFAULT_ALLOWED_CHATS: set[str] = set()

CONNECT_CREATE_PATH = "/product.v1.ConversationService/CreateConversation"


@dataclass(slots=True)
class WatcherConfig:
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
    mode: WakeupMode = "desktop"
    ls_address: str = ""
    csrf_token: str = ""
    project_id: str = ""
    environment_id: str = ""
    model: str = ""
    extra_tags: tuple[str, ...] = ()
    cli_cmd: tuple[str, ...] = ("agy", "-p", "{prompt}")
    dispatch_timeout_sec: float = 60.0
    larkport_bin: str = "larkport"
    cursor_file: Path = field(default_factory=lambda: Path.home() / ".larkport" / "antigravity.seq")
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
    """解析 ISO-8601 字符串或 Unix 秒/毫秒时间戳为 UTC epoch 秒。"""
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
    config: WatcherConfig,
    *,
    now_epoch: float | None = None,
) -> FilterDecision:
    """执行确定性零 Token 过滤守卫，返回是否接受该事件。"""
    if event.get("event_type") != "message.received":
        return FilterDecision(False, "non_message_event")

    data = event.get("data")
    if not isinstance(data, dict):
        return FilterDecision(False, "missing_data")

    flags = data.get("flags") if isinstance(data.get("flags"), dict) else {}
    # 硬守卫 1：凡 LarkPort 主动发出的回声事件，无条件丢弃防死循环
    if flags.get("sent_by_larkport") is True:
        return FilterDecision(False, "sent_by_larkport")

    # 硬守卫 2：显式区分缺口补拉（backfill）与实时事件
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
    """按 chat_id 聚合短时间连发消息，并支持撤回事件剔除待发缓冲。"""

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
    """构建结构化唤醒 Prompt，明确由被唤醒的 Agent 自主决定是否回复。"""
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
        "请阅读下方触发消息与会话上下文，自主决定下一步动作：",
        "- 若无需回复，可直接静默结束；",
        "- 若需检索信息、执行本地任务或下载附件，请自行调用工具（附件用 `larkport download --chat <chat_id> --msg <msg_id> --key <media_key> -o <path> --json`）；",
        "- 若决定回应，请自行调用 `larkport reply <msg_id> --text ... --json` 或 `larkport send --chat <chat_id> ... --json`。",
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
    variables = {
        "prompt": prompt,
        "chat_id": batch.chat_id,
        "chat_name": batch.chat_label,
        "account_id": batch.account_id,
        "msg_count": str(len(batch.events)),
    }
    uses_prompt_arg = False
    argv: list[str] = []
    for token in config.cli_cmd:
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
    config: WatcherConfig,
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

    if config.dry_run:
        dispatch_preview = (
            build_desktop_request(batch, prompt, config, redact_token=True)
            if config.mode == "desktop"
            else build_cli_invocation(batch, prompt, config)
        )
        record: JsonDict = {
            "dry_run": True,
            "mode": config.mode,
            "account_id": batch.account_id,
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
        raise RuntimeError(f"CreateConversation HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"连接 Antigravity Language Server 失败：{exc.reason}") from exc

    conv_id = parsed.get("conversation", {}).get("id") if isinstance(parsed, dict) else None
    log_err(
        f"已创建 Antigravity 桌面会话 id={conv_id or 'unknown'} "
        f"chat={batch.chat_label} msgs={len(batch.events)}"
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
    log_err(f"无头 CLI 执行完成 chat={batch.chat_label} msgs={len(batch.events)}")
    return {
        "ok": True,
        "mode": "cli",
        "returncode": completed.returncode,
        "stdout": completed.stdout,
    }


def handle_parsed_event(
    event: JsonDict,
    config: WatcherConfig,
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
                f"警告：账号 {account_id} 飞书登录态已失效（{reason}），请运行 `larkport login --account {account_id}` 重新扫码。"
            )
        else:
            log_err(f"账号 {account_id} 状态变更：{status}（{reason}）")
        return debouncer.flush_due(clock_now)

    if event_type == "message.recalled":
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        chat_id = str(data.get("chat_id") or "")
        msg_id = str(data.get("msg_id") or "")
        if debouncer.recall(chat_id, msg_id):
            log_err(f"消息 {msg_id} 已被撤回，已从会话 {chat_id} 待唤醒缓冲中移除")
        return debouncer.flush_due(clock_now)

    decision = evaluate_message_event(event, config, now_epoch=epoch_now)
    if not decision.accepted:
        return debouncer.flush_due(clock_now)

    return debouncer.add(event, clock_now)


def run_dry_run_lines(
    lines: Iterable[str],
    config: WatcherConfig,
    *,
    epoch_now: float | None = None,
    history_fetcher: HistoryFetcher | None = None,
) -> list[JsonDict]:
    """逐行消费 NDJSON（例如 larkport replay --json），按事件时间戳模拟防抖并输出干跑结果。"""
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


def build_watch_command(config: WatcherConfig) -> list[str]:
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
    config: WatcherConfig,
    *,
    dispatcher: Callable[[ChatBatch, WatcherConfig], JsonDict] = dispatch_batch,
) -> int:
    """拉起 `larkport watch --cursor-file ... --json` 子进程并实时防抖分发。"""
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
    config: WatcherConfig,
    dispatcher: Callable[[ChatBatch, WatcherConfig], JsonDict],
) -> None:
    try:
        dispatcher(batch, config)
    except Exception as exc:
        log_err(f"唤醒分发失败（chat={batch.chat_id}）：{exc}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LarkPort Antigravity 监听与唤醒脚本（支持桌面可见会话与无头 CLI 双模式）"
    )
    parser.add_argument("--dry-run", action="store_true", help="从 stdin 读取 NDJSON 干跑验证，不实际唤醒")
    parser.add_argument(
        "--dry-run-fetch-history",
        action="store_true",
        help="干跑模式下也调用 larkport history 拉取上下文（默认跳过以支持纯离线回放）",
    )
    parser.add_argument(
        "--mode",
        choices=("desktop", "cli"),
        default="desktop",
        help="唤醒模式：desktop（ConversationService/CreateConversation）或 cli（无头命令行）",
    )
    parser.add_argument(
        "--chat",
        action="append",
        default=[],
        help="允许触发的 chat_id 白名单（可重复传入；也可用 LARKPORT_WATCH_CHATS 逗号分隔）",
    )
    parser.add_argument(
        "--allow-all-chats",
        action="store_true",
        help="显式放开会话白名单限制（仅建议配合 --at-me-only 或 --keyword 使用）",
    )
    parser.add_argument("--at-me-only", action="store_true", help="仅处理 @ 当前账号的消息")
    parser.add_argument("--ignore-self", action="store_true", help="忽略本人手动发送的消息（is_self=true）")
    parser.add_argument("--keyword", action="append", default=[], help="关键词过滤（命中任一即通过，可重复）")
    parser.add_argument("--ignore-regex", default="", help="忽略匹配该正则的短句或噪音消息")
    parser.add_argument(
        "--backfill-policy",
        choices=("drop", "recent", "allow"),
        default="recent",
        help="缺口补拉（delivery_mode=backfill）处理策略：drop | recent | allow",
    )
    parser.add_argument(
        "--backfill-max-age-sec",
        type=float,
        default=600.0,
        help="backfill-policy=recent 时允许的最大消息年龄（秒，默认 600）",
    )
    parser.add_argument("--debounce-sec", type=float, default=3.0, help="同会话防抖窗口（秒，默认 3.0）")
    parser.add_argument("--max-wait-sec", type=float, default=15.0, help="同会话防抖最长等待上限（秒，默认 15.0）")
    parser.add_argument("--history-limit", type=int, default=10, help="唤醒时附带的最近历史消息条数（0 表示不拉取）")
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
        help="cli 模式命令模板（支持 {prompt} / {chat_id} / {chat_name}，省略 {prompt} 则走 stdin）",
    )
    parser.add_argument("--timeout-sec", type=float, default=60.0, help="单次唤醒请求/命令超时（秒）")
    parser.add_argument("--larkport-bin", default="larkport", help="larkport CLI 可执行文件名或路径")
    parser.add_argument(
        "--cursor-file",
        type=Path,
        default=Path.home() / ".larkport" / "antigravity.seq",
        help="watch 游标持久化文件路径",
    )
    parser.add_argument("--account", default=os.environ.get("LARKPORT_ACCOUNT") or None, help="指定飞书账号别名")
    parser.add_argument("--from-now", action="store_true", help="首次启动仅监听当前时刻之后的新事件")
    return parser.parse_args(argv)


def config_from_args(args: argparse.Namespace) -> WatcherConfig:
    env_chats = {
        cid.strip()
        for cid in os.environ.get("LARKPORT_WATCH_CHATS", "").split(",")
        if cid.strip()
    }
    allowed_chats = set(DEFAULT_ALLOWED_CHATS) | env_chats | {c.strip() for c in args.chat if c.strip()}
    ignore_pattern = re.compile(args.ignore_regex) if args.ignore_regex else None
    cli_tokens = tuple(shlex.split(args.cli_cmd))
    if not cli_tokens:
        raise ValueError("--cli-cmd 不能为空")

    return WatcherConfig(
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

    if config.mode == "desktop" and (not config.ls_address.strip() or not config.csrf_token.strip()):
        log_err(
            "desktop 模式缺少 ANTIGRAVITY_LS_ADDRESS 或 ANTIGRAVITY_CSRF_TOKEN；"
            "请从 Antigravity 环境运行，或切换 --mode cli。"
        )
        return 2

    return run_live(config)


if __name__ == "__main__":
    raise SystemExit(main())
