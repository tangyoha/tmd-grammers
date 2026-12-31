"""v2 subprocess coverage uses no Telegram session or network."""

import asyncio
import gc
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from tmd_grammers import DownloadCancelled, SendUnknown, UserClient, UserError
from tmd_grammers.protocol import Connection, PipeLost, _finish, decimal
from tmd_grammers.user import proxy_from_config


class CheckedLoop(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        loop = asyncio.get_running_loop()
        original = loop.get_exception_handler()
        reports = []

        def record(loop, context):
            reports.append(context.get("message"))
            if original is None:
                loop.default_exception_handler(context)
            else:
                original(loop, context)

        async def check():
            try:
                await asyncio.sleep(0)
                gc.collect()
                await asyncio.sleep(0)
                self.assertEqual(reports, [])
            finally:
                loop.set_exception_handler(original)

        loop.set_exception_handler(record)
        # Cleanups are LIFO. Keep observing until client.close() has finished.
        self.addAsyncCleanup(check)


class CancellationTests(CheckedLoop):
    async def test_failed_pipe_grace_extends_only_for_an_outstanding_send(self):
        for op, seconds in (("send_prepare", 3), ("status", 3), ("send", 25)):
            with self.subTest(op=op):
                connection = Connection()
                connection.proc = SimpleNamespace(
                    returncode=None,
                    stdin=SimpleNamespace(write=Mock(), drain=AsyncMock(), close=Mock()),
                    stdout=SimpleNamespace(read=AsyncMock(return_value=b"")),
                    wait=AsyncMock(),
                )
                await connection.submit({"op": op})

                async def timeout(operation, delay):
                    operation.close()
                    self.assertEqual(delay, seconds)
                    raise asyncio.TimeoutError

                with patch("asyncio.wait_for", timeout), patch("tmd_grammers.protocol.reap") as reap:
                    connection._fail(PipeLost("test"))
                    await connection._reaper
                    reap.assert_awaited_once_with(connection.proc)

    async def interrupt(self, run, outcome=None):
        started, release = asyncio.Event(), asyncio.Event()

        async def blocked(*args):
            started.set()
            await release.wait()
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        task = asyncio.create_task(run(blocked))
        try:
            await asyncio.wait_for(started.wait(), 3)
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
        finally:
            release.set()
        return await asyncio.wait_for(task, 3)

    async def test_finish_preserves_result_and_error_priority(self):
        def finish(blocked):
            return _finish(blocked(), propagate=True)

        def keep(blocked):
            return _finish(blocked())

        self.assertEqual(await self.interrupt(keep, "receipt"), ("receipt", True))
        with self.assertRaisesRegex(UserError, "cancelled"):
            await self.interrupt(keep, UserError("cancelled"))
        with self.assertRaises(asyncio.CancelledError):
            await self.interrupt(keep, asyncio.CancelledError())
        for value in ("ok", UserError("cancelled"), asyncio.CancelledError()):
            with self.assertRaises(asyncio.CancelledError):
                await self.interrupt(finish, value)
        for error in (
            PipeLost("cancelled"),
            UserError("worker_not_reaped"),
            TimeoutError(),
        ):
            with self.assertRaises(type(error)) as caught:
                await self.interrupt(finish, error)
            self.assertIs(caught.exception, error)

    async def test_cancelled_open_retains_worker_for_cleanup(self):
        connection = Connection()
        worker = SimpleNamespace(returncode=None, stdin=None)

        async def opening(spawn):
            with patch("tmd_grammers.protocol.spawn", spawn):
                await connection.open([], {})

        with self.assertRaises(asyncio.CancelledError):
            await self.interrupt(opening, worker)
        self.assertIs(connection.proc, worker)
        with patch("tmd_grammers.protocol.reap") as reap:
            await connection.close()
            reap.assert_awaited_once_with(worker)
        with self.assertRaisesRegex(UserError, "worker_start_failed"):
            await self.interrupt(opening, OSError("synthetic"))

    async def test_cancelled_close_joins_existing_reaper_and_surfaces_failure(self):
        async def closing(blocked):
            connection = Connection()
            connection._reaper = asyncio.create_task(blocked())
            await connection.close()

        with self.assertRaisesRegex(UserError, "worker_not_reaped"):
            await self.interrupt(closing, UserError("worker_not_reaped"))

    async def test_control_timeout_and_abandoned_reply_do_not_cancel_the_future(self):
        for timeout in (0, 10):
            connection = Connection()
            reply = asyncio.get_running_loop().create_future()
            connection.pending[1] = (reply, None)
            with patch.object(connection, "submit", return_value=(1, reply, False)):
                if timeout == 0:
                    with self.assertRaisesRegex(PipeLost, "worker_unresponsive"):
                        await connection.control("ping", timeout=timeout)
                else:
                    task = asyncio.create_task(
                        connection.control("ping", timeout=timeout)
                    )
                    await asyncio.sleep(0)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    self.assertFalse(reply.done())
                    connection._fail(PipeLost("closed"))
            with self.assertRaises(PipeLost):
                reply.result()
            self.assertFalse(connection.pending)

    async def test_cancel_timeout_keeps_shutdown_grace_and_fails_pending_replies(self):
        for closing, seconds in ((False, 30), (True, 40)):
            connection = Connection()
            connection.closing = closing
            reply = asyncio.get_running_loop().create_future()
            connection.pending[1] = (reply, None)
            with (
                patch.object(connection, "control") as control,
                patch("asyncio.wait", return_value=(set(), {reply})) as wait,
                self.assertRaisesRegex(PipeLost, "cancel_timeout"),
            ):
                await connection._cancel(1, reply)
            wait.assert_awaited_once_with((reply,), timeout=seconds)
            if closing:
                control.assert_not_awaited()
            else:
                control.assert_awaited_once_with("cancel", target=1)
            with self.assertRaisesRegex(PipeLost, "cancel_timeout"):
                reply.result()
            self.assertFalse(connection.pending)


class UserPipeTests(CheckedLoop):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.worker = Path(__file__).with_name("user_pipe.py")
        self.log = self.root / "synthetic.log"
        self.job = (-1000123456789, 41, "document:74", 4, self.root / "test.bin")

    def client(self, mode, **options):
        client = UserClient(self.root, api_id=8, user_id=41, **options)
        client._command = (sys.executable, str(self.worker), mode, str(self.root))
        self.addAsyncCleanup(client.close)
        return client

    def test_no_direct_proxy_or_unsafe_identifiers(self):
        for proxy in [
            "direct",
            "http://127.0.0.1:1",
            "socks5://other:123",
            "socks5://127.0.0.1:0",
        ]:
            with self.assertRaises(ValueError):
                UserClient(self.root, proxy=proxy)
        for bad in ["0", "01", "+1", 3, str(2**63), "-0", "1\n"]:
            with self.assertRaises(UserError):
                decimal(bad)
        with self.assertRaises(ValueError):
            UserClient(self.root).item(*self.job[:-1], self.root.parent / "bad")

    def test_scheduler_defaults_and_hard_limits(self):
        for schedule, links in [("priority", 8), ("single", 8)]:
            client = UserClient(self.root, schedule=schedule)
            self.assertEqual(
                client._command[-4:],
                ("--schedule", schedule, "--connections", str(links)),
            )
            for bad in (True, 0, links + 1, "2"):
                with self.assertRaisesRegex(ValueError, "invalid_connections"):
                    UserClient(self.root, schedule=schedule, connections=bad)
        for bad in (None, "parallel", "", False, "legacy"):
            with self.assertRaisesRegex(ValueError, "invalid_schedule"):
                UserClient(self.root, schedule=bad)
        client = UserClient(self.root, connections=2)
        self.assertEqual((client.schedule, client.connections), ("priority", 2))

    async def test_priority_slots_order_duplicate_and_queued_cancel(self):
        client = self.client("multi")
        await client.start()
        jobs = []
        events = []
        stop = asyncio.Event()
        try:
            # Same name, different case on Windows, must not block b, c, d.
            for i, name in enumerate(
                ["a", "A" if sys.platform == "win32" else "a", "b", "c", "d", "e", "f"]
            ):
                events.append(asyncio.Event())
                jobs.append(
                    asyncio.create_task(
                        client.download(
                            *self.job[:-1],
                            self.root / name,
                            progress=lambda *_, n=i: events[n].set(),
                            cancelled=stop.is_set if i == 5 else None,
                        )
                    )
                )

            async def started(*indices):
                await asyncio.wait_for(
                    asyncio.gather(*(events[i].wait() for i in indices)), 5
                )

            await started(0, 2, 3, 4)
            self.assertEqual((await client.status())["paths"], list("abcd"))
            stop.set()
            with self.assertRaises(DownloadCancelled):
                await asyncio.wait_for(jobs[5], 2)
            jobs[2].cancel()
            with self.assertRaises(asyncio.CancelledError):
                await jobs[2]
            await started(6)
            self.assertEqual((await client.status())["paths"], list("acdf"))
            jobs[0].cancel()
            await asyncio.gather(jobs[0], return_exceptions=True)
            await started(1)
            self.assertEqual(len((await client.status())["downloads"]), 4)
            self.assertEqual(self.log.read_text().count("start"), 1)
        finally:
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
        self.assertFalse(client._waiting or client._outputs)
        self.assertEqual((await client.status())["paths"], [])

    async def test_single_close_wake_waiting_downloads(self):
        for schedule in ("single",):
            client = self.client("multi", schedule=schedule)
            started = asyncio.Event()
            first = asyncio.create_task(
                client.download(*self.job, progress=lambda *_: started.set())
            )
            await asyncio.wait_for(started.wait(), 5)
            other = asyncio.create_task(
                client.download(*self.job[:-1], self.root / "b")
            )
            await asyncio.sleep(0)
            self.assertEqual((await client.status())["paths"], ["test.bin"])
            await client.close()
            results = await asyncio.wait_for(
                asyncio.gather(first, other, return_exceptions=True), 3
            )
            self.assertTrue(
                all(isinstance(e, DownloadCancelled) for e in results), results
            )
            self.assertFalse(client._waiting or client._outputs)

    async def test_cancel_during_drain_keeps_sibling_and_waits_for_terminal(self):
        client = self.client("multi")
        with self.assertRaisesRegex(UserError, "worker_unavailable"):
            await client.status(restart=False)
        self.assertFalse(self.log.exists())
        await client.start()
        first = asyncio.Event()
        sibling = asyncio.create_task(
            client.download(*self.job, progress=lambda *_: first.set())
        )
        await asyncio.wait_for(first.wait(), 5)
        c = client._connection
        drain = c.proc.stdin.drain
        entered, release, cancelling, terminal = (asyncio.Event() for _ in range(4))
        calls = 0

        async def hold():
            nonlocal calls
            calls += 1
            if calls == 1:
                entered.set()
                await release.wait()
            elif calls == 2:
                cancelling.set()
                await terminal.wait()
            return await drain()

        c.proc.stdin.drain = hold
        second = asyncio.create_task(
            client.download(*self.job[:-1], self.root / "other")
        )
        try:
            await asyncio.wait_for(entered.wait(), 4)
            second.cancel()
            await asyncio.sleep(0)
            second.cancel()
            release.set()
            await asyncio.wait_for(cancelling.wait(), 4)
            second.cancel()
            await asyncio.sleep(0)
            self.assertFalse(second.done())
            self.assertEqual(len(client._outputs), 2)
            terminal.set()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(second, 4)
            self.assertEqual(
                (await client.status(restart=False))["paths"], ["test.bin"]
            )
            self.assertFalse(sibling.done())
            self.assertEqual(self.log.read_text().count("start"), 1)
        finally:
            release.set()
            terminal.set()
            c.proc.stdin.drain = drain
            second.cancel()
            sibling.cancel()
            await asyncio.gather(second, sibling, return_exceptions=True)

    async def test_handshake_and_shutdown(self):
        client = self.client("normal")
        async with client:
            self.assertEqual(client.identity["id"], "41")
            self.assertEqual((await client.start())["id"], "41")
            self.assertTrue(client.pid)
            self.assertTrue(await client.ping())
        self.assertIsNone(client.pid)
        self.assertEqual(
            self.log.read_text().splitlines(), ["start", "ping", "shutdown"]
        )
        with self.assertRaisesRegex(UserError, "closed"):
            await client.start()

    async def test_startup_retries_only_safe_transport_failures(self):
        client = self.client("network")
        self.assertEqual((await client.start())["id"], "41")
        self.assertEqual(self.log.read_text().splitlines(), ["start", "start"])

    async def test_preflight_and_protocol_errors_are_terminal(self):
        cases = [
            ("missing", "missing_session"),
            ("read_cooldown", "read_cooldown"),
            ("write_cooldown", "write_cooldown"),
            ("invalid_cooldown", "invalid_cooldown"),
            ("unsupported_proxy", "unsupported_proxy"),
            ("old", "missing_capability"),
            ("stale", "protocol"),
            ("oversize", "protocol"),
        ]
        for mode, code in cases:
            client = self.client(mode)
            with self.assertRaisesRegex(UserError, code):
                await client.resolve_chat("me")
            with self.assertRaisesRegex(UserError, code):
                await client.resolve_chat("me")
            await client.close()
            self.assertIsNone(client.pid)
        self.assertEqual(self.log.read_text().count("start"), len(cases))

    async def test_interrupted_open_reaps_unresponsive_child(self):
        client = self.client("silent")
        task = asyncio.create_task(client.start())
        for _ in range(150):
            await asyncio.sleep(0.02)
            if self.log.exists():
                break
        self.assertTrue(self.log.exists())
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIsNone(client.pid)

    async def test_reordering_and_bounded_concurrency(self):
        client = self.client("reorder")
        results = await asyncio.wait_for(
            asyncio.gather(*(client.resolve_chat(i) for i in range(1, 51))), 10
        )
        self.assertEqual([r["id"] for r in results], [str(i) for i in range(1, 51)])
        self.assertEqual(self.log.read_text().count("start"), 1)

    async def test_concurrent_queries_share_one_restart(self):
        client = self.client("restart")
        results = await asyncio.gather(*(client.resolve_chat("me") for _ in range(4)))
        self.assertEqual([r["id"] for r in results], ["41"] * 4)
        self.assertEqual(self.log.read_text().count("start"), 2)

    async def test_full_lookups_and_transfers_leave_room_for_a_send_and_controls(self):
        client = self.client("multi")
        await client.start()
        # This worker never answers a lookup. More of them than may run at once.
        work = [asyncio.create_task(client.resolve_chat(-1001234567890 - i)) for i in range(20)]
        started = [asyncio.Event() for _ in range(4)]
        for event in started:
            path = self.root / str(len(work))
            work.append(asyncio.create_task(
                client.download(*self.job[:-1], path, progress=lambda *_, e=event: e.set())
            ))
        try:
            await asyncio.wait_for(asyncio.gather(*(e.wait() for e in started)), 5)
            # Seven lookups and four transfers.
            self.assertEqual(len(client._connection.pending), 11)
            # One send and four controls, all still waiting for their answer.
            for _ in range(5):
                await client._connection.submit({"op": "send"})
        finally:
            for task in work:
                task.cancel()
            await asyncio.gather(*work, return_exceptions=True)

    async def test_restart_with_different_user_is_rejected(self):
        client = self.client("changed")
        results = await asyncio.gather(
            *(client.resolve_chat("me") for _ in range(4)), return_exceptions=True
        )
        self.assertEqual([str(r) for r in results], ["account_mismatch"] * 4)
        self.assertEqual(self.log.read_text().count("start"), 2)

    async def test_batch_split_duplicates_deletion_and_nonadvancing_history(self):
        client = self.client("stuck")
        self.assertEqual(
            await client.messages(11, [3, 1, 2, 3, 9]),
            [{"id": 3}, {"id": 1}, None, {"id": 3}, {"id": 9}],
        )
        with self.assertRaisesRegex(UserError, "history_not_advancing"):
            async for _ in client.history(11, cursor=3):
                self.fail("empty history")

    async def test_history_observer_gets_each_verified_page_before_its_rows(self):
        client = self.client("normal")
        pages = [
            {"items": [{"id": 3}, {"id": 5}], "next_cursor": 6},
            {"items": [{"id": 9}], "next_cursor": None},
        ]
        events = []
        with patch.object(client, "_query", side_effect=pages):
            async for row in client.history(11, cursor=3, observe=lambda rows, following: events.append(([r["id"] for r in rows], following))):
                events.append(row["id"])
        self.assertEqual(events, [([3, 5], 6), 3, 5, ([9], None), 9])
        events.clear()
        for broken in (
            {"items": [{"id": 5}, {"id": 3}], "next_cursor": None},
            {"items": [{"id": 5}], "next_cursor": 5},
        ):
            with patch.object(client, "_query", return_value=broken):
                with self.assertRaisesRegex(UserError, "history_not_advancing"):
                    async for _ in client.history(11, cursor=3, observe=lambda *page: events.append(page)):
                        self.fail("unverified row")
        self.assertEqual(events, [])
        with patch.object(client, "_query", return_value={"items": [], "next_cursor": None}) as rpc:
            async for _ in client.history(11, topic=7):
                pass
        self.assertEqual(rpc.call_args.kwargs["page"]["topic"], 7)
        with patch.object(client, "_query", return_value={"items": [], "next_cursor": None}) as rpc:
            async for _ in client.history(11):
                pass
        self.assertNotIn("topic", rpc.call_args.kwargs["page"])
        with self.assertRaisesRegex(ValueError, "invalid_message_id"):
            async for _ in client.history(11, topic=0):
                pass

    async def test_forum_topic_short_pages_and_deleted_ids_through_ipc(self):
        client = self.client("normal")
        chat = -1000000000042
        first = await client.forum_topics(chat, limit=25, query="资料")
        self.assertEqual(first["topics"], [{"id": 42, "title": "资料"}])
        self.assertIsInstance(first["next"], str)
        last = await client.forum_topics(chat, limit=25, query="资料", cursor=first["next"])
        self.assertEqual(last, {"topics": [{"id": 7, "title": "旧资料"}], "next": None})
        batch = await client.forum_topics(chat, ids=[1, 7, 1])
        self.assertEqual(batch, {"topics": [{"id": 1, "title": "General"}], "next": None})

    async def test_forum_pages_split_overfilled_windows_before_following_server_cursor(self):
        client = self.client("normal")
        chat = -1000000000042
        rows = [{"id": i, "title": f"Topic {i}"} for i in (1,3,5,212641,218864,254467,267717)]
        for size in (1, 3, 5, 100):
            windows = [{"topics": rows[:6], "next": [123,99,254467,6]},
                       {"topics": rows[6:], "next": None}]
            with patch.object(client, "_query", side_effect=windows) as rpc:
                cursor = None
                actual = []
                while True:
                    result = await client.forum_topics(chat, limit=size, cursor=cursor)
                    self.assertTrue(0 < len(result["topics"]) <= size)
                    actual.extend(result["topics"])
                    cursor = result["next"]
                    if cursor is None:
                        break
                self.assertEqual(actual, rows)
                self.assertEqual(rpc.await_count, 2)
                self.assertEqual(rpc.await_args.kwargs["page"]["cursor"], [123,99,254467,6])

    async def test_long_forum_crosses_multiple_rpc_windows_without_repeating_ids(self):
        client = self.client("normal")
        rows = [{"id": i, "title": str(i)} for i in range(1, 208)]
        windows = []
        for start in range(0, len(rows), 64):
            chunk = rows[start:start + 64]
            last = chunk[-1]["id"]
            after = None if last == len(rows) else [100, 3000 + last, last, last]
            windows.append({"topics": chunk, "next": after})
        for size in (1, 3, 25, 64, 100):
            with patch.object(client, "_query", side_effect=windows) as rpc:
                cursor = None
                received = []
                for _ in range(len(rows)):
                    page = await client.forum_topics(11, cursor=cursor, limit=size)
                    self.assertTrue(0 < len(page["topics"]) <= size)
                    received.extend(page["topics"])
                    cursor = page["next"]
                    if cursor is None:
                        break
                self.assertIsNone(cursor)
                self.assertEqual(received, rows)
                self.assertEqual(rpc.await_count, len(windows))

    async def test_forum_window_is_scoped_repeatable_and_bounded(self):
        client = self.client("normal")
        rows = [{"id": i, "title": str(i)} for i in range(1, 6)]
        with patch.object(client, "_query", return_value={"topics": rows, "next": None}) as rpc:
            first = await client.forum_topics(11, limit=1, query="abc")
            cursor = first["next"]
            page = await client.forum_topics(11, limit=1, query="abc", cursor=cursor)
            page["topics"][0]["title"] = "changed"
            again = await client.forum_topics(11, limit=4, query="abc", cursor=cursor)
            self.assertEqual(again, {"topics": rows[1:], "next": None})
            for peer_id, query in ((12, "abc"), (11, "xyz")):
                with self.assertRaisesRegex(ValueError, "invalid_topic_cursor"):
                    await client.forum_topics(peer_id, query=query, cursor=cursor)
            self.assertEqual(rpc.await_count, 1)
            for _ in range(64):
                await client.forum_topics(11, limit=1)
            with self.assertRaisesRegex(ValueError, "invalid_topic_cursor"):
                await client.forum_topics(11, query="abc", cursor=cursor)
            await client.close()
            self.assertFalse(client._topic_windows)

    async def test_forum_window_boundary_is_scoped_to_query_and_peer(self):
        client = self.client("normal")
        rows = [{"id": i, "title": str(i)} for i in range(1, 101)]
        pages = [{"topics": rows, "next": [123, 456, 100, 100]},
                 {"topics": [{"id": 101, "title": "101"}], "next": None}]
        with patch.object(client, "_query", side_effect=pages) as rpc:
            cursor = (await client.forum_topics(11, query="x"))["next"]
            for chat, query in ((11, "y"), (12, "x")):
                with self.assertRaisesRegex(ValueError, "invalid_topic_cursor"):
                    await client.forum_topics(chat, query=query, cursor=cursor)
            last = await client.forum_topics(11, query="x", cursor=cursor)
            self.assertEqual(last, pages[1])
            self.assertEqual(rpc.await_count, 2)
            self.assertEqual(rpc.await_args.kwargs["page"]["cursor"], pages[0]["next"])

    async def test_forum_close_during_query_cannot_recreate_cached_window(self):
        client = self.client("normal")
        pending = asyncio.get_running_loop().create_future()
        started = asyncio.Event()

        async def query(*args, **kwargs):
            started.set()
            return await pending

        with patch.object(client, "_query", side_effect=query):
            task = asyncio.create_task(client.forum_topics(11, limit=1))
            await asyncio.wait_for(started.wait(), 5)
            pending.set_result({"topics": [{"id": i, "title": str(i)} for i in (1, 2)], "next": None})
            await client.close()
            with self.assertRaisesRegex(UserError, "closed"):
                await task
            self.assertFalse(client._topic_windows)
            with self.assertRaisesRegex(UserError, "closed"):
                await client.forum_topics(11, cursor="w:" + "a" * 32 + ":1")

    async def test_reject_invalid_forum_ranges_and_unrequested_metadata(self):
        client = self.client("normal")
        for options in [
            dict(ids=[]), dict(ids=[0]), dict(ids=[True]), dict(ids=list(range(1, 102))),
            dict(ids=[1], query="test"), dict(ids=[1], cursor="1:1:1:1"), dict(cursor=""),
            dict(cursor="1:2:3:0"), dict(cursor="1:2:3:2147483648"), dict(cursor="1:2:3"),
            dict(query="x" * 257), dict(query="\n"), dict(limit=0), dict(limit=101),
        ]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                await client.forum_topics(11, **options)
        self.assertFalse(self.log.exists())
        row = {"id": 1, "title": "General"}
        for data in [
            {"topics": [row], "next": [1, 2, 1, 1]},
            {"topics": [row, row], "next": None},
            {"topics": [dict(row, id=2)], "next": None},
            {"topics": [dict(row, peer=11)], "next": None},
        ]:
            with patch.object(client, "_query", return_value=data), self.assertRaises(UserError):
                await client.forum_topics(11, ids=[1])
        with patch.object(client, "_query", return_value={"topics": [row], "next": [1, 2, 1, 2]}):
            with self.assertRaisesRegex(UserError, "invalid_topic_cursor"):
                await client.forum_topics(11, cursor="1:2:1:1")

    async def test_query_and_stop_while_a_file_is_active(self):
        client = self.client("cancel")
        stop = asyncio.Event()
        started = asyncio.Event()
        job = asyncio.create_task(
            client.download(
                *self.job, progress=lambda *_: started.set(), cancelled=stop.is_set
            )
        )
        await asyncio.wait_for(started.wait(), 5)
        self.assertIsNotNone((await client.status())["download"])
        self.assertEqual((await client.resolve_chat("me"))["id"], "41")
        stop.set()
        with self.assertRaises(DownloadCancelled):
            await asyncio.wait_for(job, 3)
        self.assertIsNone((await client.status())["download"])

    async def test_external_cancel_during_pause_drains_and_stays_cancelled(self):
        client = self.client("multi")
        await client.start()
        started, pause, entered, release = (asyncio.Event() for _ in range(4))
        original = client._connection._cancel

        async def hold(*args):
            entered.set()
            await release.wait()
            return await original(*args)

        client._connection._cancel = hold
        job = asyncio.create_task(
            client.download(
                *self.job, progress=lambda *_: started.set(), paused=pause.is_set
            )
        )
        await asyncio.wait_for(started.wait(), 4)
        pause.set()
        await asyncio.wait_for(entered.wait(), 4)
        job.cancel()
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(job, 3)
        self.assertEqual((await client.status())["paths"], [])
        self.assertFalse(client._waiting or client._outputs)

    async def test_pause_waits_for_terminal_then_reuses_the_process(self):
        client = self.client("pause")
        pause = asyncio.Event()
        started = asyncio.Event()
        job = asyncio.create_task(
            client.download(
                *self.job, progress=lambda *_: started.set(), paused=pause.is_set
            )
        )
        await asyncio.wait_for(started.wait(), 5)
        pause.set()
        for _ in range(100):
            if (await client.status())["download"] is None:
                break
            await asyncio.sleep(0.02)
        self.assertIsNone((await client.status())["download"])
        self.assertFalse(job.done())
        pause.clear()
        result = await asyncio.wait_for(job, 4)
        self.assertEqual(result.reused_bytes, 2)
        self.assertEqual(result.path.read_bytes(), b"safe")
        self.assertEqual(self.log.read_text().count("start"), 1)

    async def test_no_automatic_replay_of_a_write(self):
        client = self.client("uncertain")
        with self.assertRaises(SendUnknown):
            await client._call({"op": "send", "args": {}}, write=True)
        self.assertEqual(self.log.read_text().splitlines(), ["start", "send"])

    async def test_close_interrupts_incomplete_handshake(self):
        client = self.client("silent")
        task = asyncio.create_task(client.start())
        for _ in range(150):
            await asyncio.sleep(0.02)
            if self.log.exists():
                break
        self.assertTrue(self.log.exists())
        await asyncio.wait_for(client.close(), 5)
        self.assertIsNone(client.pid)
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_control_burst_never_starves_cancel(self):
        client = self.client("burst")
        stop = asyncio.Event()
        started = asyncio.Event()
        job = asyncio.create_task(
            client.download(
                *self.job, progress=lambda *_: started.set(), cancelled=stop.is_set
            )
        )
        await asyncio.wait_for(started.wait(), 5)
        requests = [asyncio.create_task(client.status()) for _ in range(75)]
        try:
            async with asyncio.timeout(6):
                while not (self.root / "full").exists():
                    await asyncio.sleep(0.01)
            stop.set()
            with self.assertRaises(DownloadCancelled):
                await asyncio.wait_for(job, 3)
            replies = await asyncio.wait_for(asyncio.gather(*requests), 20)
            self.assertEqual(replies, [{"download": None}] * 75)
            events = self.log.read_text().splitlines()
            self.assertEqual(events.count("start"), 1)
            self.assertEqual(events[:7], ["start", "download", *(["status"] * 4), "cancel"])
        finally:
            for task in [job, *requests]:
                task.cancel()
            await asyncio.gather(job, *requests, return_exceptions=True)


class ProxyConfigTests(unittest.TestCase):
    def test_same_route_for_legacy_and_modern_yaml(self):
        current = dict(scheme="socks5", hostname="127.0.0.1", port=1080)
        legacy = dict(proxy_type=2, addr="LOCALHOST", port="1080", rdns=True)
        for doc in (
            {"proxy": current},
            {"py_proxy": legacy},
            {"proxy": current, "py_proxy": legacy},
        ):
            self.assertEqual(proxy_from_config(doc), current)
        self.assertEqual(legacy["addr"], "LOCALHOST")
        for empty in (None, {}):
            self.assertIsNone(proxy_from_config({"proxy": empty}))
        self.assertEqual(
            proxy_from_config({"py_proxy": dict(proxy_type=3, addr="[::1]", port="80")}),
            dict(scheme="http", hostname="::1", port=80),
        )

    def test_invalid_or_conflicting_routes_are_not_direct(self):
        legacy = dict(proxy_type=2, addr="localhost", port=1080)
        for doc in (
            {"py_proxy": legacy, "proxy": {}},
            {"py_proxy": legacy, "proxy": {**legacy, "port": 8080}},
            {"proxy": {**legacy, "hostname": "different"}},
            {"proxy": {**legacy, "rdns": 1}},
            {"proxy": {**legacy, "password": "do-not-echo"}},
            {"proxy": 0},
        ):
            with self.assertRaises(ValueError) as exc:
                proxy_from_config(doc)
            self.assertNotIn("do-not-echo", str(exc.exception))
