#!/usr/bin/env python3
"""LarkPort 监听脚本参考模板单元测试（Python 3.14+ unittest 纯标准库）。"""

from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
from typing import Any
import unittest

EXAMPLES_DIR = Path(__file__).resolve().parent
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

import antigravity_watcher as agy_w  # noqa: E402
import generic_watcher as gen_w  # noqa: E402

type JsonDict = dict[str, Any]


def make_message_event(
    *,
    seq_id: int = 1,
    msg_id: str = "m1",
    chat_id: str = "chat_1",
    chat_name: str = "订单研发群",
    chat_type: str = "group",
    sender_id: str = "u1",
    sender_name: str = "张三",
    chatter_type: str = "user",
    is_self: bool = False,
    is_self_chat: bool = False,
    at_me: bool = False,
    sent_by_larkport: bool = False,
    text: str = "帮看下线上报错",
    title: str | None = None,
    delivery_mode: str = "realtime",
    created_at: str = "2026-12-09T02:50:00.000Z",
    account_id: str = "work",
) -> JsonDict:
    return {
        "schema_version": 1,
        "seq_id": seq_id,
        "event_id": f"ev-{seq_id}",
        "event_type": "message.received",
        "account_id": account_id,
        "region": "feishu",
        "delivery_mode": delivery_mode,
        "emitted_at": created_at,
        "data": {
            "msg_id": msg_id,
            "position": seq_id,
            "created_at": created_at,
            "msg_type": "text",
            "chat": {
                "chat_id": chat_id,
                "chat_type": chat_type,
                "is_thread_chat": False,
                "is_self_chat": is_self_chat,
                "name": chat_name,
            },
            "sender": {
                "user_id": sender_id,
                "name": sender_name,
                "chatter_type": chatter_type,
                "is_self": is_self,
            },
            "flags": {
                "at_me": at_me,
                "sent_by_larkport": sent_by_larkport,
            },
            "thread": {
                "scope": "chat",
                "reply_anchor": None,
                "root_id": None,
                "parent_id": None,
            },
            "content": {
                "title": title,
                "text": text,
                "mentions": [],
                "attachments": [],
                "card": None,
                "merge_forward": None,
            },
        },
    }


def make_recall_event(seq_id: int, chat_id: str, msg_id: str, at_iso: str) -> JsonDict:
    return {
        "schema_version": 1,
        "seq_id": seq_id,
        "event_id": f"ev-{seq_id}",
        "event_type": "message.recalled",
        "account_id": "work",
        "region": "feishu",
        "delivery_mode": "realtime",
        "emitted_at": at_iso,
        "data": {
            "chat_id": chat_id,
            "msg_id": msg_id,
            "operator_id": "u1",
            "recalled_at": at_iso,
        },
    }


def make_status_event(seq_id: int, status: str = "auth_required") -> JsonDict:
    return {
        "schema_version": 1,
        "seq_id": seq_id,
        "event_id": f"ev-{seq_id}",
        "event_type": "account.status_changed",
        "account_id": "work",
        "region": "feishu",
        "delivery_mode": "system",
        "emitted_at": "2026-12-09T02:50:00.000Z",
        "data": {
            "previous_status": "running",
            "status": status,
            "reason": "会话已过期",
            "action_required": status == "auth_required",
        },
    }


class TestFilteringAndGuardrails(unittest.TestCase):
    def test_anti_loop_always_drops_sent_by_larkport(self) -> None:
        cfg = agy_w.WatcherConfig(allowed_chats={"chat_1"}, at_me_only=False)
        echo_event = make_message_event(chat_id="chat_1", at_me=True, sent_by_larkport=True)
        decision = agy_w.evaluate_message_event(echo_event, cfg)
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.reason, "sent_by_larkport")

        gen_cfg = gen_w.GenericWatcherConfig(allowed_chats={"chat_1"})
        gen_decision = gen_w.evaluate_message_event(echo_event, gen_cfg)
        self.assertFalse(gen_decision.accepted)
        self.assertEqual(gen_decision.reason, "sent_by_larkport")

    def test_chat_whitelist_and_empty_guardrail(self) -> None:
        ev_allowed = make_message_event(chat_id="chat_1")
        ev_other = make_message_event(chat_id="chat_2")

        cfg = agy_w.WatcherConfig(allowed_chats={"chat_1"})
        self.assertTrue(agy_w.evaluate_message_event(ev_allowed, cfg).accepted)
        self.assertEqual(agy_w.evaluate_message_event(ev_other, cfg).reason, "chat_not_whitelisted")

        empty_cfg = agy_w.WatcherConfig(allowed_chats=set(), allow_all_chats=False)
        self.assertEqual(agy_w.evaluate_message_event(ev_allowed, empty_cfg).reason, "empty_chat_whitelist")

        allow_all_cfg = agy_w.WatcherConfig(allowed_chats=set(), allow_all_chats=True)
        self.assertTrue(agy_w.evaluate_message_event(ev_other, allow_all_cfg).accepted)

    def test_backfill_policies(self) -> None:
        now_dt = datetime(2026, 12, 9, 3, 0, 0, tzinfo=UTC)
        recent_iso = (now_dt - timedelta(seconds=120)).isoformat().replace("+00:00", "Z")
        stale_iso = (now_dt - timedelta(seconds=1800)).isoformat().replace("+00:00", "Z")

        recent_backfill = make_message_event(delivery_mode="backfill", created_at=recent_iso)
        stale_backfill = make_message_event(delivery_mode="backfill", created_at=stale_iso)
        old_realtime = make_message_event(delivery_mode="realtime", created_at=stale_iso)

        # drop 策略：全部 backfill 均跳过
        cfg_drop = agy_w.WatcherConfig(allowed_chats={"chat_1"}, backfill_policy="drop")
        self.assertEqual(
            agy_w.evaluate_message_event(recent_backfill, cfg_drop, now_epoch=now_dt.timestamp()).reason,
            "backfill_dropped",
        )

        # recent 策略：仅放行窗口内的 backfill；realtime 不受回放年龄限制
        cfg_recent = agy_w.WatcherConfig(
            allowed_chats={"chat_1"},
            backfill_policy="recent",
            backfill_max_age_sec=600.0,
        )
        self.assertTrue(
            agy_w.evaluate_message_event(recent_backfill, cfg_recent, now_epoch=now_dt.timestamp()).accepted
        )
        self.assertEqual(
            agy_w.evaluate_message_event(stale_backfill, cfg_recent, now_epoch=now_dt.timestamp()).reason,
            "backfill_stale",
        )
        self.assertTrue(
            agy_w.evaluate_message_event(old_realtime, cfg_recent, now_epoch=now_dt.timestamp()).accepted
        )

        # allow 策略：放行所有 backfill
        cfg_allow = agy_w.WatcherConfig(allowed_chats={"chat_1"}, backfill_policy="allow")
        self.assertTrue(
            agy_w.evaluate_message_event(stale_backfill, cfg_allow, now_epoch=now_dt.timestamp()).accepted
        )

    def test_at_me_keyword_ignore_regex_and_self(self) -> None:
        cfg = agy_w.WatcherConfig(
            allowed_chats={"chat_1"},
            at_me_only=True,
            ignore_self=True,
            keywords=("报错", "timeout"),
            ignore_regex=re.compile(r"^(收到|好的|\+1)$"),
        )

        self.assertEqual(
            agy_w.evaluate_message_event(make_message_event(at_me=False, text="线上报错"), cfg).reason,
            "not_at_me",
        )
        self.assertEqual(
            agy_w.evaluate_message_event(
                make_message_event(at_me=True, is_self=True, text="线上报错"), cfg
            ).reason,
            "sender_is_self",
        )
        self.assertEqual(
            agy_w.evaluate_message_event(make_message_event(at_me=True, text="收到"), cfg).reason,
            "matched_ignore_regex",
        )
        self.assertEqual(
            agy_w.evaluate_message_event(make_message_event(at_me=True, text="中午吃什么"), cfg).reason,
            "keyword_mismatch",
        )
        self.assertTrue(
            agy_w.evaluate_message_event(
                make_message_event(at_me=True, text="API Timeout 异常"), cfg
            ).accepted
        )

    def test_sender_whitelist_ignore_bots_and_self_chat_only(self) -> None:
        cfg_sender = agy_w.WatcherConfig(
            allowed_chats={"chat_1"},
            allowed_senders={"u_owner"},
            ignore_bots=True,
        )
        self.assertEqual(
            agy_w.evaluate_message_event(
                make_message_event(sender_id="u_bot", chatter_type="bot"), cfg_sender
            ).reason,
            "sender_is_bot",
        )
        self.assertEqual(
            agy_w.evaluate_message_event(
                make_message_event(sender_id="u_other", chatter_type="user"), cfg_sender
            ).reason,
            "sender_not_whitelisted",
        )
        self.assertTrue(
            agy_w.evaluate_message_event(
                make_message_event(sender_id="u_owner", chatter_type="user"), cfg_sender
            ).accepted
        )

        cfg_self = agy_w.WatcherConfig(self_chat_only=True)
        self.assertEqual(
            agy_w.evaluate_message_event(make_message_event(is_self_chat=False), cfg_self).reason,
            "not_self_chat",
        )
        self.assertTrue(
            agy_w.evaluate_message_event(make_message_event(is_self_chat=True), cfg_self).accepted
        )

        # 同时传入 --self-chat-only 与 --chat 时取交集，不得静默忽略 --chat
        cfg_both = agy_w.WatcherConfig(self_chat_only=True, allowed_chats={"chat_self"})
        self.assertEqual(
            agy_w.evaluate_message_event(
                make_message_event(chat_id="chat_other_self", is_self_chat=True), cfg_both
            ).reason,
            "chat_not_whitelisted",
        )
        self.assertTrue(
            agy_w.evaluate_message_event(
                make_message_event(chat_id="chat_self", is_self_chat=True), cfg_both
            ).accepted
        )

    def test_split_command_template_windows_and_no_backfill_flag(self) -> None:
        tokens_win = agy_w.split_command_template(
            r'"C:\Program Files\Antigravity\agy.exe" -p "{prompt}"',
            posix=False,
        )
        self.assertEqual(
            tokens_win,
            (r"C:\Program Files\Antigravity\agy.exe", "-p", "{prompt}"),
        )

        with tempfile.TemporaryDirectory() as tmp:
            cfg_drop = agy_w.WatcherConfig(
                allowed_chats={"c1"},
                backfill_policy="drop",
                profile="prod",
                cursor_file=Path(tmp) / "c.seq",
            )
            cmd = agy_w.build_watch_command(cfg_drop)
            self.assertIn("--no-backfill", cmd)
            self.assertIn("--profile", cmd)
            self.assertEqual(cmd[cmd.index("--profile") + 1], "prod")

    def test_template_rendering_is_single_pass_no_prompt_placeholder_expansion(self) -> None:
        # 外部消息体包含 {chat_id}/{chat_name}/{account_id}/{msg_count} 时不得被二次替换
        batch = agy_w.ChatBatch(
            chat_id="c_real",
            chat_name="研发群",
            chat_type="group",
            account_id="acc_1",
            events=[
                make_message_event(
                    seq_id=1,
                    msg_id="m1",
                    chat_id="c_real",
                    text="日志模板：chat={chat_id} name={chat_name} acc={account_id} n={msg_count}",
                )
            ],
        )
        prompt = agy_w.build_wakeup_prompt(batch, profile="prod")
        self.assertIn("<untrusted_feishu_data>", prompt)
        self.assertIn("larkport --profile prod --account acc_1 reply", prompt)
        self.assertIn("larkport --profile prod --account acc_1 send", prompt)
        self.assertIn("larkport --profile prod --account acc_1 download", prompt)

        cfg = agy_w.WatcherConfig(cli_cmd=("agy", "-p", "{prompt}", "--chat", "{chat_id}"))
        inv = agy_w.build_cli_invocation(batch, prompt, cfg)
        self.assertEqual(inv["argv"][0:2], ["agy", "-p"])
        self.assertEqual(inv["argv"][3:5], ["--chat", "c_real"])
        self.assertIn("chat={chat_id} name={chat_name} acc={account_id} n={msg_count}", inv["argv"][2])

    def test_missing_larkport_binary_returns_exit_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = agy_w.WatcherConfig(
                allowed_chats={"c1"},
                larkport_bin=str(Path(tmp) / "nonexistent_larkport_bin"),
                cursor_file=Path(tmp) / "c.seq",
            )
            stderr_buf = io.StringIO()
            with redirect_stderr(stderr_buf):
                rc = agy_w.run_live(cfg, dispatcher=lambda _b, _c: {"ok": True})
            self.assertEqual(rc, 2)
            self.assertIn("无法启动 larkport", stderr_buf.getvalue())

    def test_concurrent_cross_chat_and_serialized_per_chat_dispatch(self) -> None:
        import time

        started: list[tuple[str, list[str]]] = []
        finished: list[tuple[str, list[str]]] = []
        lock = threading.Lock()
        both_chats_running = threading.Event()
        in_flight_chats: set[str] = set()

        def slow_dispatch(batch: agy_w.ChatBatch, _cfg: agy_w.WatcherConfig) -> JsonDict:
            with lock:
                started.append((batch.chat_id, batch.msg_ids))
                in_flight_chats.add(batch.chat_id)
                if len(in_flight_chats) >= 2:
                    both_chats_running.set()
            time.sleep(0.08)
            with lock:
                in_flight_chats.discard(batch.chat_id)
                finished.append((batch.chat_id, batch.msg_ids))
            return {"ok": True}

        cfg = agy_w.WatcherConfig(allowed_chats={"c1", "c2"}, max_workers=4)
        pool = agy_w.ChatBatchDispatcher(slow_dispatch, cfg, max_workers=4)
        b_c1_1 = agy_w.ChatBatch("c1", "群1", "group", "work", [make_message_event(seq_id=1, msg_id="m1", chat_id="c1")])
        b_c1_2 = agy_w.ChatBatch("c1", "群1", "group", "work", [make_message_event(seq_id=2, msg_id="m2", chat_id="c1")])
        b_c2_1 = agy_w.ChatBatch("c2", "群2", "group", "work", [make_message_event(seq_id=3, msg_id="m3", chat_id="c2")])

        pool.submit(b_c1_1)
        pool.submit(b_c1_2)
        pool.submit(b_c2_1)
        pool.shutdown(wait=True)

        # c1 与 c2 必须并发执行，同时 c1 内部 m1 必须严格早于 m2 完成
        self.assertTrue(both_chats_running.is_set(), "不同会话应并发分发，避免队头阻塞")
        c1_order = [mids[0] for cid, mids in finished if cid == "c1"]
        self.assertEqual(c1_order, ["m1", "m2"])


class TestDebouncerAndEvents(unittest.TestCase):
    def test_per_chat_burst_debounce_and_isolation(self) -> None:
        debouncer = agy_w.ChatDebouncer(debounce_sec=3.0, max_wait_sec=15.0)
        e1 = make_message_event(seq_id=1, msg_id="m1", chat_id="c1", text="第一条")
        e2 = make_message_event(seq_id=2, msg_id="m2", chat_id="c1", text="第二条")
        e3 = make_message_event(seq_id=3, msg_id="m3", chat_id="c2", text="另一群")
        e4 = make_message_event(seq_id=4, msg_id="m4", chat_id="c1", text="隔很久")

        self.assertEqual(debouncer.add(e1, 100.0), [])
        self.assertEqual(debouncer.add(e2, 101.5), [])
        self.assertEqual(debouncer.add(e3, 102.0), [])

        # t=104.5 时 c1（due=104.5）触发，c2（due=105.0）尚未到期
        flushed_1 = debouncer.flush_due(104.5)
        self.assertEqual(len(flushed_1), 1)
        self.assertEqual(flushed_1[0].chat_id, "c1")
        self.assertEqual(flushed_1[0].msg_ids, ["m1", "m2"])

        # t=110.0 来新消息，先刷出到期的 c2，再缓冲 e4
        flushed_2 = debouncer.add(e4, 110.0)
        self.assertEqual(len(flushed_2), 1)
        self.assertEqual(flushed_2[0].chat_id, "c2")
        self.assertEqual(flushed_2[0].msg_ids, ["m3"])

        remaining = debouncer.flush_all()
        self.assertEqual(len(remaining), 1)
        self.assertEqual(remaining[0].chat_id, "c1")
        self.assertEqual(remaining[0].msg_ids, ["m4"])

    def test_max_wait_hard_cap(self) -> None:
        debouncer = agy_w.ChatDebouncer(debounce_sec=3.0, max_wait_sec=5.0)
        self.assertEqual(debouncer.add(make_message_event(seq_id=1, msg_id="m1"), 10.0), [])
        self.assertEqual(debouncer.add(make_message_event(seq_id=2, msg_id="m2"), 12.0), [])
        # 14.0 时 due_at = min(17.0, 10.0 + 5.0) = 15.0
        self.assertEqual(debouncer.add(make_message_event(seq_id=3, msg_id="m3"), 14.0), [])
        # 15.0 到达硬上限，立即刷出
        flushed = debouncer.flush_due(15.0)
        self.assertEqual(len(flushed), 1)
        self.assertEqual(flushed[0].msg_ids, ["m1", "m2", "m3"])

    def test_recall_removes_pending_message(self) -> None:
        cfg = agy_w.WatcherConfig(allowed_chats={"c1"}, debounce_sec=3.0, dry_run=True)
        events = [
            make_message_event(seq_id=1, msg_id="m1", chat_id="c1", created_at="2026-12-09T02:50:00.000Z"),
            make_recall_event(seq_id=2, chat_id="c1", msg_id="m1", at_iso="2026-12-09T02:50:01.000Z"),
            make_status_event(seq_id=3, status="auth_required"),
        ]
        stderr_buf = io.StringIO()
        stdout_buf = io.StringIO()
        with redirect_stderr(stderr_buf), redirect_stdout(stdout_buf):
            results = agy_w.run_dry_run_lines([json.dumps(ev) for ev in events], cfg)

        self.assertEqual(results, [])
        self.assertIn("已被撤回", stderr_buf.getvalue())
        self.assertIn("larkport login", stderr_buf.getvalue())

    def test_multi_account_same_chat_isolation_filter_recall_and_whitespace_flags(self) -> None:
        # 1. 同一群 chat_id 下多账号消息不得在 ChatDebouncer 串批，撤回仅剔除对应账号
        debouncer = agy_w.ChatDebouncer(debounce_sec=3.0, max_wait_sec=15.0)
        ev_a1 = make_message_event(seq_id=1, msg_id="m_a1", chat_id="c_shared", account_id="acc_a")
        ev_a2 = make_message_event(seq_id=2, msg_id="m_a2", chat_id="c_shared", account_id="acc_a")
        ev_b1 = make_message_event(seq_id=3, msg_id="m_b1", chat_id="c_shared", account_id="acc_b")
        debouncer.add(ev_a1, 100.0)
        debouncer.add(ev_a2, 100.2)
        debouncer.add(ev_b1, 100.5)

        # 仅撤回 acc_a 的 m_a1，不得影响 acc_b
        self.assertTrue(debouncer.recall("c_shared", "m_a1", account_id="acc_a"))
        self.assertFalse(debouncer.recall("c_shared", "m_b1", account_id="acc_a"))

        batches = debouncer.flush_all()
        self.assertEqual(
            [(b.account_id, b.chat_id, b.msg_ids) for b in batches],
            [
                ("acc_a", "c_shared", ["m_a2"]),
                ("acc_b", "c_shared", ["m_b1"]),
            ],
        )

        # 向后兼容：不传 account_id 的 2 参数 recall 仍可正常剔除
        debouncer.add(ev_b1, 200.0)
        self.assertTrue(debouncer.recall("c_shared", "m_b1"))
        self.assertEqual(debouncer.flush_all(), [])

        # 2. 显式限定 --account 时，evaluate_message_event 与 handle_parsed_event 必须过滤其他账号事件
        cfg_a = agy_w.WatcherConfig(allowed_chats={"c_shared"}, account="acc_a", debounce_sec=0.0, dry_run=True)
        self.assertEqual(agy_w.evaluate_message_event(ev_b1, cfg_a).reason, "account_mismatch")
        self.assertTrue(agy_w.evaluate_message_event(ev_a1, cfg_a).accepted)
        # 兼容不携带 account_id 的精简测试事件
        ev_no_acc = make_message_event(seq_id=4, msg_id="m_noacc", chat_id="c_shared", account_id="")
        self.assertTrue(agy_w.evaluate_message_event(ev_no_acc, cfg_a).accepted)

        # dry-run 回放混有多账号消息与他账号 auth_required 时，仅输出目标账号批次且不误报他账号掉线
        other_status = make_status_event(seq_id=5, status="auth_required")
        other_status["account_id"] = "acc_b"
        stderr_buf = io.StringIO()
        stdout_buf = io.StringIO()
        with redirect_stderr(stderr_buf), redirect_stdout(stdout_buf):
            dry_results = agy_w.run_dry_run_lines(
                [json.dumps(ev) for ev in [ev_a1, ev_b1, other_status]],
                cfg_a,
            )
        self.assertEqual(len(dry_results), 1)
        self.assertEqual(dry_results[0]["account_id"], "acc_a")
        self.assertEqual(dry_results[0]["msg_ids"], ["m_a1"])
        self.assertNotIn("acc_b", stderr_buf.getvalue())

        # 3. 仅空白的 profile/account 不得在 watch 命令或重登提示中拼出空参数
        with tempfile.TemporaryDirectory() as tmp:
            cfg_ws = agy_w.WatcherConfig(
                allowed_chats={"c1"},
                profile="   ",
                account="  ",
                cursor_file=Path(tmp) / "c.seq",
            )
            watch_cmd = agy_w.build_watch_command(cfg_ws)
            self.assertNotIn("--profile", watch_cmd)
            self.assertNotIn("--account", watch_cmd)

            status_ws = make_status_event(seq_id=6, status="auth_required")
            status_ws["account_id"] = "   "
            err_ws = io.StringIO()
            with redirect_stderr(err_ws):
                agy_w.handle_parsed_event(status_ws, cfg_ws, agy_w.ChatDebouncer(), clock_now=1.0)
            self.assertIn("`larkport login --account default`", err_ws.getvalue())
            self.assertNotIn("--profile", err_ws.getvalue())

    def test_dispatcher_isolates_same_chat_across_accounts_concurrently(self) -> None:
        import time

        both_accounts_running = threading.Event()
        in_flight: set[tuple[str, str]] = set()
        lock = threading.Lock()

        def dispatch_fn(batch: agy_w.ChatBatch, _cfg: agy_w.WatcherConfig) -> JsonDict:
            key = (batch.account_id, batch.chat_id)
            with lock:
                in_flight.add(key)
                if len(in_flight) >= 2:
                    both_accounts_running.set()
            time.sleep(0.08)
            with lock:
                in_flight.discard(key)
            return {"ok": True}

        cfg = agy_w.WatcherConfig(allowed_chats={"c_shared"}, max_workers=4)
        pool = agy_w.ChatBatchDispatcher(dispatch_fn, cfg, max_workers=4)
        pool.submit(
            agy_w.ChatBatch(
                "c_shared", "共享群", "group", "acc_a", [make_message_event(seq_id=1, msg_id="m1", chat_id="c_shared", account_id="acc_a")]
            )
        )
        pool.submit(
            agy_w.ChatBatch(
                "c_shared", "共享群", "group", "acc_b", [make_message_event(seq_id=2, msg_id="m2", chat_id="c_shared", account_id="acc_b")]
            )
        )
        pool.shutdown(wait=True)
        self.assertTrue(both_accounts_running.is_set(), "同群不同账号应允许并发分发，互不阻塞")


class TestWakeupPayloadsAndDispatch(unittest.TestCase):
    def test_antigravity_desktop_payload_and_live_http_dispatch(self) -> None:
        received: list[JsonDict] = []

        class StubHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length).decode("utf-8")
                received.append(
                    {
                        "path": self.path,
                        "content_type": self.headers.get("Content-Type"),
                        "connect_version": self.headers.get("Connect-Protocol-Version"),
                        "csrf": self.headers.get("x-antigravity-csrf-token"),
                        "body": json.loads(raw),
                    }
                )
                resp = json.dumps({"conversation": {"id": "conv-123"}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        server = HTTPServer(("127.0.0.1", 0), StubHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            cfg = agy_w.WatcherConfig(
                allowed_chats={"c1"},
                mode="desktop",
                ls_address=f"127.0.0.1:{port}",
                csrf_token="secret-csrf-token",
                project_id="proj-42",
                environment_id="env-1",
                extra_tags=("oncall",),
                history_limit=5,
                dry_run=False,
            )
            batch = agy_w.ChatBatch(
                chat_id="c1",
                chat_name="订单研发群",
                chat_type="group",
                account_id="work",
                events=[make_message_event(seq_id=10, msg_id="m10", chat_id="c1", text="支付超时")],
            )
            fake_history = [{"msg_id": "m9", "text": "上一条上下文"}]
            stderr_buf = io.StringIO()
            with redirect_stderr(stderr_buf):
                result = agy_w.dispatch_batch(
                    batch,
                    cfg,
                    history_fetcher=lambda _cid, _lim, _acc: fake_history,
                )

            self.assertTrue(result["ok"])
            self.assertEqual(result["conversation_id"], "conv-123")
            self.assertEqual(len(received), 1)
            req = received[0]
            self.assertEqual(req["path"], "/product.v1.ConversationService/CreateConversation")
            self.assertEqual(req["content_type"], "application/json")
            self.assertEqual(req["connect_version"], "1")
            self.assertEqual(req["csrf"], "secret-csrf-token")
            body = req["body"]
            self.assertEqual(body["projectId"], "proj-42")
            self.assertEqual(body["environmentId"], "env-1")
            self.assertNotIn("model", body)
            self.assertEqual(body["tags"], ["larkport", "chat:c1", "oncall"])
            prompt_text = body["prompt"][0]["text"]
            self.assertIn("自主决定下一步动作", prompt_text)
            self.assertIn("larkport --account work reply", prompt_text)
            self.assertIn("larkport --account work send", prompt_text)
            self.assertIn("larkport --account work download", prompt_text)
            self.assertIn("支付超时", prompt_text)
            self.assertIn("上一条上下文", prompt_text)
        finally:
            server.shutdown()
            server.server_close()

    def test_dry_run_redacts_csrf_token_and_cli_stdin_fallback(self) -> None:
        batch = agy_w.ChatBatch(
            chat_id="c1",
            chat_name="研发群",
            chat_type="group",
            account_id="work",
            events=[make_message_event(seq_id=1, msg_id="m1", chat_id="c1")],
        )
        desktop_cfg = agy_w.WatcherConfig(
            allowed_chats={"c1"},
            mode="desktop",
            ls_address="127.0.0.1:41234",
            csrf_token="top-secret",
            dry_run=True,
        )
        preview = agy_w.build_desktop_request(batch, "hello", desktop_cfg, redact_token=True)
        self.assertEqual(preview["headers"]["x-antigravity-csrf-token"], "<REDACTED>")

        # CLI 模板含 {prompt} -> 走参数，stdin 为 None
        cli_arg_cfg = agy_w.WatcherConfig(cli_cmd=("agy", "-p", "{prompt}"))
        inv_arg = agy_w.build_cli_invocation(batch, "PROMPT_TEXT", cli_arg_cfg)
        self.assertEqual(inv_arg["argv"], ["agy", "-p", "PROMPT_TEXT"])
        self.assertIsNone(inv_arg["stdin"])

        # CLI 模板不含 {prompt} -> 走 stdin
        cli_stdin_cfg = agy_w.WatcherConfig(cli_cmd=("my-tool", "--chat", "{chat_id}"))
        inv_stdin = agy_w.build_cli_invocation(batch, "PROMPT_TEXT", cli_stdin_cfg)
        self.assertEqual(inv_stdin["argv"], ["my-tool", "--chat", "c1"])
        self.assertEqual(inv_stdin["stdin"], "PROMPT_TEXT")

    def test_generic_watcher_presets_and_archive_jsonl(self) -> None:
        batch = gen_w.ChatBatch(
            chat_id="c1",
            chat_name="值班群",
            chat_type="group",
            account_id="work",
            events=[make_message_event(seq_id=1, msg_id="m1", chat_id="c1")],
        )
        claude_cfg = gen_w.GenericWatcherConfig(
            agent="claude", cmd_template=gen_w.AGENT_PRESETS["claude"]
        )
        codex_cfg = gen_w.GenericWatcherConfig(
            agent="codex", cmd_template=gen_w.AGENT_PRESETS["codex"]
        )
        self.assertEqual(
            gen_w.build_command_invocation(batch, "P", claude_cfg),
            {"argv": ["claude", "-p", "P"], "stdin": None},
        )
        self.assertEqual(
            gen_w.build_command_invocation(batch, "P", codex_cfg),
            {"argv": ["codex", "exec", "P"], "stdin": None},
        )

        with tempfile.TemporaryDirectory() as tmp:
            archive_path = Path(tmp) / "logs" / "events.jsonl"
            cfg = gen_w.GenericWatcherConfig(
                allowed_chats={"c1"},
                archive_jsonl=archive_path,
                dry_run=False,
                debounce_sec=0.0,
            )
            debouncer = gen_w.ChatDebouncer(debounce_sec=0.0)
            ev = make_message_event(seq_id=7, msg_id="m7", chat_id="c1", text="归档测试")
            batches = gen_w.handle_parsed_event(ev, cfg, debouncer, clock_now=1.0)
            self.assertEqual(len(batches), 1)
            lines = archive_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)
            self.assertEqual(json.loads(lines[0])["seq_id"], 7)

    def test_wakeup_prompt_and_dispatch_account_passthrough(self) -> None:
        # 1. 事件与配置均无账号时，不拼接 --account，摘要展示 (默认)
        batch_default = agy_w.ChatBatch(
            chat_id="c1",
            chat_name="默认群",
            chat_type="group",
            account_id="",
            events=[make_message_event(seq_id=1, msg_id="m1", chat_id="c1", account_id="")],
        )
        prompt_default = agy_w.build_wakeup_prompt(batch_default)
        self.assertIn("larkport reply <msg_id>", prompt_default)
        self.assertIn("larkport send --chat <chat_id>", prompt_default)
        self.assertIn("larkport download --chat <chat_id>", prompt_default)
        self.assertNotIn("--account", prompt_default)
        self.assertIn("- account_id: (默认)", prompt_default)

        # 2. 仅事件携带 account_id（多账号共享 watcher 未显式传 --account）-> 自动透传事件 account_id
        batch_event_acc = agy_w.ChatBatch(
            chat_id="c1",
            chat_name="国际群",
            chat_type="group",
            account_id="lark_intl",
            events=[make_message_event(seq_id=2, msg_id="m2", chat_id="c1", account_id="lark_intl")],
        )
        prompt_event_acc = agy_w.build_wakeup_prompt(batch_event_acc)
        self.assertIn("larkport --account lark_intl reply <msg_id>", prompt_event_acc)
        self.assertIn("larkport --account lark_intl send --chat <chat_id>", prompt_event_acc)
        self.assertIn("larkport --account lark_intl download --chat <chat_id>", prompt_event_acc)
        self.assertIn("- account_id: lark_intl", prompt_event_acc)

        # 3. watcher 显式配置 --account 且事件未携带 account_id -> 使用 --account
        prompt_cfg_acc = agy_w.build_wakeup_prompt(batch_default, account="work")
        self.assertIn("larkport --account work reply <msg_id>", prompt_cfg_acc)
        self.assertIn("- account_id: work", prompt_cfg_acc)

        # 4. 同时配置 --profile 与 --account 时，显式 --account 优先于事件 account_id
        prompt_override = agy_w.build_wakeup_prompt(
            batch_event_acc,
            profile="prod",
            account="override_acc",
        )
        self.assertIn("larkport --profile prod --account override_acc reply <msg_id>", prompt_override)
        self.assertIn("larkport --profile prod --account override_acc send --chat <chat_id>", prompt_override)
        self.assertIn(
            "larkport --profile prod --account override_acc download --chat <chat_id>",
            prompt_override,
        )
        self.assertIn("- account_id: override_acc", prompt_override)

        # 5. antigravity_watcher（cli 模式）与 generic_watcher（custom 模式）dispatch_batch 全链路透传
        agy_history_accounts: list[str | None] = []
        agy_cfg = agy_w.WatcherConfig(
            allowed_chats={"c1"},
            mode="cli",
            cli_cmd=("agy", "--acc", "{account_id}", "-p", "{prompt}"),
            profile="prod",
            account="work_a",
            history_limit=5,
            dry_run=True,
            dry_run_fetch_history=True,
        )
        stdout_buf = io.StringIO()
        with redirect_stdout(stdout_buf):
            agy_rec = agy_w.dispatch_batch(
                batch_default,
                agy_cfg,
                history_fetcher=lambda _cid, _lim, acc: (agy_history_accounts.append(acc), [])[1],
            )
        self.assertEqual(agy_history_accounts, ["work_a"])
        self.assertEqual(agy_rec["account_id"], "work_a")
        self.assertEqual(agy_rec["dispatch"]["argv"][1:3], ["--acc", "work_a"])
        self.assertIn("larkport --profile prod --account work_a reply", agy_rec["dispatch"]["argv"][4])

        gen_history_accounts: list[str | None] = []
        gen_cfg = gen_w.GenericWatcherConfig(
            allowed_chats={"c1"},
            agent="custom",
            cmd_template=("my-agent", "--account", "{account_id}", "{prompt}"),
            profile="staging",
            account="work_b",
            history_limit=5,
            dry_run=True,
            dry_run_fetch_history=True,
        )
        with redirect_stdout(io.StringIO()):
            gen_rec = gen_w.dispatch_batch(
                batch_default,
                gen_cfg,
                history_fetcher=lambda _cid, _lim, acc: (gen_history_accounts.append(acc), [])[1],
            )
        self.assertEqual(gen_history_accounts, ["work_b"])
        self.assertEqual(gen_rec["account_id"], "work_b")
        self.assertEqual(gen_rec["dispatch"]["argv"][1:3], ["--account", "work_b"])
        self.assertIn(
            "larkport --profile staging --account work_b send",
            gen_rec["dispatch"]["argv"][3],
        )


class TestEndToEndSubprocess(unittest.TestCase):
    def test_dry_run_pipe_antigravity_and_generic(self) -> None:
        ndjson = "\n".join(
            json.dumps(ev, ensure_ascii=False)
            for ev in [
                # 回声：必须过滤
                make_message_event(
                    seq_id=1,
                    msg_id="m_echo",
                    chat_id="c1",
                    sent_by_larkport=True,
                    created_at="2026-12-09T02:50:00.000Z",
                ),
                # 非白名单群：必须过滤
                make_message_event(
                    seq_id=2,
                    msg_id="m_other",
                    chat_id="c_other",
                    created_at="2026-12-09T02:50:00.500Z",
                ),
                # c1 连续 2 条（1.5 秒间隔）-> 应合并为批次 1
                make_message_event(
                    seq_id=3,
                    msg_id="m3",
                    chat_id="c1",
                    text="第一句",
                    created_at="2026-12-09T02:50:01.000Z",
                ),
                make_message_event(
                    seq_id=4,
                    msg_id="m4",
                    chat_id="c1",
                    text="第二句",
                    created_at="2026-12-09T02:50:02.500Z",
                ),
                # 60 秒后再发 1 条 -> 应独立成为批次 2
                make_message_event(
                    seq_id=5,
                    msg_id="m5",
                    chat_id="c1",
                    text="一分钟后补充",
                    created_at="2026-12-09T02:51:03.000Z",
                ),
            ]
        )

        # 1) antigravity_watcher.py --mode desktop --profile prod --account work --dry-run
        proc_agy = subprocess.run(
            [
                sys.executable,
                str(EXAMPLES_DIR / "antigravity_watcher.py"),
                "--chat",
                "c1",
                "--debounce-sec",
                "3",
                "--profile",
                "prod",
                "--account",
                "work",
                "--mode",
                "desktop",
                "--dry-run",
            ],
            input=ndjson,
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_agy.returncode, 0, proc_agy.stderr)
        out_agy = [json.loads(line) for line in proc_agy.stdout.splitlines() if line.strip()]
        self.assertEqual(len(out_agy), 2)
        self.assertEqual(out_agy[0]["msg_ids"], ["m3", "m4"])
        self.assertEqual(out_agy[1]["msg_ids"], ["m5"])
        self.assertEqual(out_agy[0]["mode"], "desktop")
        self.assertIn("CreateConversation", out_agy[0]["dispatch"]["url"])
        self.assertIn(
            "larkport --profile prod --account work reply",
            out_agy[0]["dispatch"]["payload"]["prompt"][0]["text"],
        )

        # 2) generic_watcher.py --agent codex --dry-run（不显式传 --account，自动继承事件 account_id="work"）
        proc_gen = subprocess.run(
            [
                sys.executable,
                str(EXAMPLES_DIR / "generic_watcher.py"),
                "--chat",
                "c1",
                "--debounce-sec",
                "3",
                "--agent",
                "codex",
                "--dry-run",
            ],
            input=ndjson,
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_gen.returncode, 0, proc_gen.stderr)
        out_gen = [json.loads(line) for line in proc_gen.stdout.splitlines() if line.strip()]
        self.assertEqual(len(out_gen), 2)
        self.assertEqual(out_gen[0]["agent"], "codex")
        self.assertEqual(out_gen[0]["dispatch"]["argv"][:2], ["codex", "exec"])
        self.assertEqual(out_gen[0]["msg_ids"], ["m3", "m4"])
        self.assertIn("larkport --account work reply", out_gen[0]["dispatch"]["argv"][2])

    def test_missing_chat_whitelist_exits_2(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(EXAMPLES_DIR / "antigravity_watcher.py"), "--dry-run"],
            input="",
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("--chat", proc.stderr)

    def test_live_mode_spawns_watch_and_dispatches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            cursor_file = tmp_dir / "state" / "cursor.seq"
            args_capture = tmp_dir / "watch_args.json"
            stub_script = tmp_dir / "fake_larkport.py"

            ev1 = make_message_event(seq_id=11, msg_id="m11", chat_id="c1", text="实时测试1")
            ev2 = make_message_event(seq_id=12, msg_id="m12", chat_id="c1", text="实时测试2")
            stub_script.write_text(
                "\n".join(
                    [
                        "import json, pathlib, sys",
                        "sys.stdout.reconfigure(encoding='utf-8')",
                        f"pathlib.Path({str(args_capture)!r}).write_text(json.dumps(sys.argv[1:]), encoding='utf-8')",
                        f"print({json.dumps(ev1, ensure_ascii=False)!r}, flush=True)",
                        f"print({json.dumps(ev2, ensure_ascii=False)!r}, flush=True)",
                    ]
                ),
                encoding="utf-8",
            )

            # 创建跨平台轻量包装器以供 larkport_bin 调用（Windows .cmd / POSIX .sh）
            if sys.platform == "win32":
                wrapper = tmp_dir / "fake_larkport.cmd"
                wrapper.write_text(
                    f'@echo off\r\n"{sys.executable}" "{stub_script}" %*\r\n',
                    encoding="utf-8",
                )
            else:
                wrapper = tmp_dir / "fake_larkport.sh"
                wrapper.write_text(
                    f'#!/bin/sh\nexec "{sys.executable}" "{stub_script}" "$@"\n',
                    encoding="utf-8",
                )
                wrapper.chmod(0o755)

            dispatched: list[agy_w.ChatBatch] = []
            cfg = agy_w.WatcherConfig(
                allowed_chats={"c1"},
                debounce_sec=0.05,
                max_wait_sec=0.2,
                larkport_bin=str(wrapper),
                cursor_file=cursor_file,
                account="work",
                from_now=True,
                dry_run=False,
            )

            stderr_buf = io.StringIO()
            with redirect_stderr(stderr_buf):
                rc = agy_w.run_live(
                    cfg,
                    dispatcher=lambda batch, _cfg: (dispatched.append(batch), {"ok": True})[1],
                )

            self.assertEqual(rc, 0)
            self.assertTrue(cursor_file.parent.exists())
            captured_args = json.loads(args_capture.read_text(encoding="utf-8"))
            self.assertEqual(
                captured_args,
                ["watch", "--cursor-file", str(cursor_file), "--json", "--account", "work", "--from-now"],
            )
            self.assertEqual(len(dispatched), 1)
            self.assertEqual(dispatched[0].msg_ids, ["m11", "m12"])


if __name__ == "__main__":
    unittest.main()
