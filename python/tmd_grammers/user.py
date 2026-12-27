"""One asynchronous IPC v2 user account shared by config jobs and Bot commands."""

import asyncio
import copy
import ipaddress
import os
import re
import time
from collections import OrderedDict, deque
from uuid import uuid4
from contextlib import asynccontextmanager
from pathlib import Path

from .client import DownloadCancelled, DownloadResult, _EXECUTABLE
from .protocol import Connection, PipeLost, SendUnknown, UserError, decimal

_FATAL = frozenset(
    (
        "unauthorized",
        "auth_key_duplicated",
        "session_mismatch",
        "account_mismatch",
        "identity_mismatch",
        "invalid_session",
        "dpapi",
        "unsafe_profile",
        "invalid_vault",
        "invalid_key_file",
        "profile_in_use",
        "protocol",
        "unexpected_response",
        "protocol_version",
        "missing_capability",
        "transport_flood",
        "worker_not_reaped",
        "missing_profile",
        "missing_session",
        "missing_proxy",
        "invalid_proxy",
        "unsupported_proxy",
        "invalid_cooldown",
        "read_cooldown",
        "write_cooldown",
    )
)

_SEND_REJECTIONS = frozenset(
    (
        "invalid_delivery",
        "invalid_upload_size",
        "no_message",
        # Direct preflight errors from Account::fresh and send_inner.
        # The final RPC maps its own errors through delivery_error().
        "wrong_message",
        "wrong_peer",
        "unsupported_peer",
        "invalid_peer",
        "invalid_id",
        "invalid_username",
        "no_channel",
        "channel_private",
        "channel_invalid",
        "message_ids_empty",
        "message_id_invalid",
        # Metadata checks and upload staging can return these directly.
        # A generic 400 from the final send would be send_unknown instead.
        "rpc_forbidden",
        "rpc_bad_request",
        "invalid_album",
        "invalid_topic",
        "invalid_entity",
        "source_changed",
        "media_changed",
        "text_forbidden",
        "media_forbidden",
        "content_protected",
        "write_forbidden",
        "caption_too_long",
        "text_too_long",
        "send_rejected",
        "upload_rejected",
        # Local output and digest validation happen before upload/publication.
        "missing_receipt",
        "missing_file",
        "random",  # Upload file ID could not be generated.
        "invalid_queue_hash",
        "read_queue_hash",
        "read_result",
        "unknown_size",
        "invalid_job",
        "invalid_media",
        "unsafe_root",
        "sha256_mismatch",
        "size_mismatch",
        "unsupported_media",
        "unsupported_message",
        "empty_text",
        "request_too_large",
        "missing_output",
        "unsafe_file",
        "unsafe_path",
        "invalid_request",
        "invalid_mention",
        "no_media",
        "upload_unconfirmed",
        "read_upload",
    )
)


def checked_proxy(proxy):
    """Validate the structured route before handing it to a subprocess."""
    if proxy is None:
        return None
    if not isinstance(proxy, dict) or set(proxy) - {
        "scheme",
        "hostname",
        "port",
        "username",
        "password",
    }:
        raise ValueError("invalid_proxy")
    host, port, scheme = proxy.get("hostname"), proxy.get("port"), proxy.get("scheme")
    user, password = proxy.get("username"), proxy.get("password")
    if not isinstance(host, str) or not host or len(host) > 253 or "%" in host:
        raise ValueError("invalid_proxy")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        last = host.rsplit(".", 1)[-1]
        if not re.search("[A-Za-z]", last) or last.lower().startswith("0x"):
            raise ValueError("invalid_proxy") from None
        if not all(
            re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", part)
            for part in host.split(".")
        ):
            raise ValueError("invalid_proxy") from None
    for text in (user, password):
        if text is not None and (
            not isinstance(text, str)
            or len(text.encode()) > 255
            or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in text)
        ):
            raise ValueError("invalid_proxy")
    if (
        scheme not in ("http", "socks4", "socks5")
        or type(port) is not int
        or not 0 < port <= 65535
        or (password and not user)
        or (scheme == "socks4" and password)
        or (scheme == "http" and user and ":" in user)
        or (scheme == "socks5" and bool(user) != bool(password))
    ):
        raise ValueError("invalid_proxy")
    return {k: v for k, v in proxy.items() if v is not None}


def _yaml_proxy(proxy):
    """Normalize master and old Telethon proxy spellings, never a backup route."""
    if proxy is None or (isinstance(proxy, dict) and not proxy):
        return None
    error = ValueError("invalid_proxy")
    if not isinstance(proxy, dict):
        raise error
    data = dict(proxy)
    for alias, key in (("proxy_type", "scheme"), ("addr", "hostname")):
        if alias in data:
            value = data.pop(alias)
            if key in data and str(value).lower() != str(data[key]).lower():
                raise ValueError("conflicting_proxy")
            data[key] = value
    if "rdns" in data and type(data.pop("rdns")) is not bool:
        raise error
    scheme = data.get("scheme")
    if type(scheme) is int:
        scheme = {1: "socks4", 2: "socks5", 3: "http"}.get(scheme)
    if not isinstance(scheme, str):
        raise error
    data["scheme"] = scheme.lower()
    host = data.get("hostname")
    if isinstance(host, str):
        if host.startswith("[") and host.endswith("]") and ":" in host:
            host = host[1:-1]
        if host.lower() == "localhost":
            host = "127.0.0.1"
        data["hostname"] = host.lower()
    port = data.get("port")
    if isinstance(port, str) and port.isascii() and port.isdecimal() and len(port) <= 5:
        data["port"] = int(port)
    for key in ("username", "password"):
        if data.get(key) in (None, ""):
            data.pop(key, None)
    return checked_proxy(data)


def proxy_from_config(config: dict) -> dict | None:
    """Resolve both supported YAML spellings before starting a login or worker."""
    if not isinstance(config, dict):
        raise ValueError("invalid_proxy")
    choices = [
        _yaml_proxy(config[name]) for name in ("proxy", "py_proxy") if name in config
    ]
    if len(choices) == 2 and choices[0] != choices[1]:
        raise ValueError("conflicting_proxy")
    return choices[0] if choices else None


def loopback(proxy):
    if proxy == "saved":
        return proxy
    match = re.fullmatch(r"socks5://127[.]0[.]0[.]1:([0-9]{1,5})", proxy or "")
    if not match or not 0 < int(match[1]) <= 65535:
        raise ValueError("invalid_proxy")
    return proxy


def peer(value):
    if type(value) not in (str, int) or not value or len(str(value)) > 64:
        raise ValueError("invalid_peer")
    return str(value)


def _positive(value):
    if type(value) is not int or not 0 < value < 2**31:
        raise ValueError("invalid_message_id")
    return value


def _topic_cursor(value):
    if value is None:
        return None
    if not isinstance(value, str) or not re.fullmatch(
        r"[1-9][0-9]{0,9}(?::[1-9][0-9]{0,9}){3}", value
    ):
        raise ValueError("invalid_topic_cursor")
    fields = [int(n) for n in value.split(":")]
    if max(fields) >= 2**31:
        raise ValueError("invalid_topic_cursor")
    return fields


def _topic_page(data, ids, cursor):
    if not isinstance(data, dict) or set(data) != {"topics", "next"}:
        raise UserError("invalid_topic_page")
    rows = data["topics"]
    if not isinstance(rows, list) or len(rows) > 100:
        raise UserError("invalid_topic_page")
    seen = set()
    for row in rows:
        if (
            not isinstance(row, dict)
            or set(row) != {"id", "title"}
            or type(row["id"]) is not int
            or not 0 < row["id"] < 2**31
            or row["id"] in seen
            or (ids is not None and row["id"] not in ids)
            or not isinstance(row["title"], str)
        ):
            raise UserError("invalid_forum_topic")
        seen.add(row["id"])
    offset = data["next"]
    if offset is not None:
        if (
            ids is not None
            or not rows
            or not isinstance(offset, list)
            or len(offset) != 4
            or not all(type(n) is int and 0 < n < 2**31 for n in offset)
            or offset[2] != rows[-1]["id"]
            or offset[3] != (cursor[3] if cursor else 0) + len(rows)
            or (cursor and offset[:3] == cursor[:3])
        ):
            raise UserError("invalid_topic_cursor")
        offset = ":".join(map(str, offset))
    return {"topics": rows, "next": offset}


class UserClient:
    """Create in the application loop. Startup never asks for a second login."""

    atomic_delivery_attempts = True

    def __init__(
        self,
        root,
        *,
        proxy=None,
        user_id=None,
        api_id=None,
        binding=None,
        start_timeout=120,
        connections=None,
        schedule="priority",
    ):
        self.root = Path(os.path.abspath(root))
        private = not isinstance(proxy, str)
        self.proxy = checked_proxy(proxy) if private else loopback(proxy)
        if user_id is not None:
            user_id = str(decimal(str(user_id), positive=True))
        if api_id is not None:
            _positive(api_id)
        if schedule not in ("priority", "single"):
            raise ValueError("invalid_schedule")
        limit = 8
        if connections is None:
            connections = limit
        if type(connections) is not int or not 1 <= connections <= limit:
            raise ValueError("invalid_connections")
        self.schedule = schedule
        self.connections = connections
        self._command = (
            str(_EXECUTABLE),
            "--user",
            "--proxy",
            "ipc" if private else self.proxy,
            "--cache-media-auth",
            "--schedule",
            schedule,
            "--connections",
            str(connections),
        )
        if binding is not None and (
            not isinstance(binding, str) or not re.fullmatch("[a-f0-9]{64}", binding)
        ):
            raise ValueError("invalid_binding")
        self._hello = dict(
            root=str(self.root),
            expected_user_id=user_id,
            api_id=api_id,
            expected_binding=binding,
        )
        if private:
            self._hello["proxy"] = self.proxy
        self._start_timeout = start_timeout
        self._life = asyncio.Lock()
        self._queries = asyncio.Semaphore(4)
        self._topic_windows = OrderedDict()
        self._slots = 4 if schedule == "priority" else 1
        self._outputs = set()
        self._waiting = {}
        self._changed = None
        self._writes = asyncio.Lock()
        self._closed = asyncio.Event()
        self._connection = None
        self._starting = None
        self._attempted = False
        self._fatal = None
        self._recoveries = deque()
        self.identity = None

    @property
    def binding(self):
        return self._hello["expected_binding"]

    @property
    def pid(self):
        c = self._connection
        return c.proc.pid if c and c.alive else None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *_):
        await self.close()

    async def start(self):
        try:
            await self._get()
        except UserError as exc:
            if str(exc) not in {
                "network",
                "rpc_timeout",
                "sender_dropped",
                "dc_timeout",
                "login_timeout",
            }:
                raise
            # Authentication is restored, never repeated. _get closes the old
            # process and applies the same backoff budget as runtime recovery.
            await self._get()
        return dict(self.identity)

    async def _get(self):
        async with self._life:
            if self._closed.is_set():
                raise UserError("closed")
            old = self._connection
            if old and old.alive and not self._fatal:
                return old
            if old:
                had_error = old.broken
                await old.close()
                self._connection = None
                if had_error and not isinstance(had_error, PipeLost):
                    self._fatal = str(had_error)
                    raise UserError(self._fatal)
            if self._fatal:
                raise UserError(self._fatal)
            if self._attempted:
                now = time.monotonic()
                while self._recoveries and self._recoveries[0] < now - 60:
                    self._recoveries.popleft()
                if len(self._recoveries) >= 3:
                    raise UserError("restart_budget")
                self._recoveries.append(now)
                try:
                    await asyncio.wait_for(
                        self._closed.wait(), 0.25 * (2 ** (len(self._recoveries) - 1))
                    )
                except asyncio.TimeoutError:
                    pass
            if self._closed.is_set():
                raise UserError("closed")
            self._attempted = True
            c = Connection()
            self._starting = asyncio.create_task(c.open(self._command, self._hello))
            try:
                identity = await asyncio.wait_for(self._starting, self._start_timeout)
                if self._closed.is_set():
                    raise UserError("closed")
            except BaseException as exc:
                await c.close()
                if isinstance(exc, asyncio.TimeoutError):
                    raise UserError("startup_timeout") from None
                if isinstance(exc, UserError) and str(exc) in _FATAL:
                    self._fatal = str(exc)
                raise
            finally:
                self._starting = None
            self._connection = c
            self.identity = identity
            self._hello["expected_user_id"] = identity["id"]
            self._hello["expected_binding"] = c.binding
            return c

    async def close(self):
        self._closed.set()
        self._topic_windows.clear()
        self._wake_transfers()
        if self._starting and not self._starting.done():
            self._starting.cancel()
        async with self._life:
            if self._connection:
                await self._connection.close()
                self._connection = None

    async def _call(
        self,
        request,
        *,
        timeout=120,
        progress=None,
        cancelled=None,
        paused=None,
        write=False,
        prepare=None,
        before_write=None,
    ):
        for attempt in range(2):
            if cancelled and cancelled():
                raise DownloadCancelled("cancelled")
            if paused and paused():
                raise UserError("cancelled")
            c = await self._get()
            if cancelled and cancelled():
                raise DownloadCancelled("cancelled")
            if paused and paused():
                raise UserError("cancelled")
            # submit may lose the pipe while queued behind the writer lock.
            # Only its synchronous pre-write hook crosses the ambiguity boundary.
            dispatched = False
            future = None

            def mark_dispatch():
                nonlocal dispatched
                dispatched = True
                if before_write is not None:
                    before_write()

            try:
                submission = await c.submit(
                    request,
                    progress,
                    mark_dispatch if write else before_write,
                    prepare=prepare,
                )
                if submission is None:
                    return None
                number, future, interrupted = submission
                started = heartbeat = time.monotonic()
                health = None
                try:
                    if interrupted:
                        raise asyncio.CancelledError
                    while not future.done():
                        now = time.monotonic()
                        if (
                            self._closed.is_set()
                            or (cancelled and cancelled())
                            or (paused and paused())
                        ):
                            return await c.cancel(number, future, propagate=not write)
                        if timeout and now - started >= timeout:
                            try:
                                return await c.cancel(number, future)
                            except UserError as exc:
                                if str(exc) == "cancelled":
                                    raise UserError("timeout") from None
                                raise
                        if health and health.done():
                            try:
                                health.result()
                            except UserError as exc:
                                if str(exc) != "busy":
                                    # A ping is not a receipt. Fail the generation,
                                    # never classify its error as a send outcome.
                                    c._fail(
                                        exc
                                        if str(exc) in _FATAL
                                        else PipeLost("heartbeat")
                                    )
                                    raise c.broken
                            health = None
                        if not health and now - heartbeat >= 20:
                            health = asyncio.create_task(c.control("ping"))
                            heartbeat = now
                        delay = 0.2 if cancelled or paused else 2
                        await asyncio.wait(
                            (future, health) if health else (future,),
                            timeout=delay,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    return future.result()
                except asyncio.CancelledError:
                    try:
                        result = await c.cancel(number, future)
                        if write:
                            return result
                    except UserError as error:
                        if write or str(error) in _FATAL:
                            raise
                    raise
                finally:
                    if health:
                        health.cancel()
                        try:
                            await asyncio.gather(health, return_exceptions=True)
                        except asyncio.CancelledError:
                            # Once a write has a terminal result, cancellation
                            # during ping cleanup must not replace its receipt.
                            if not write or not future.done():
                                raise
            except PipeLost as exc:
                if write:
                    if not dispatched:
                        raise UserError("send_not_sent") from None
                    raise SendUnknown("send_unknown") from None
                if self._closed.is_set() or (cancelled and cancelled()):
                    raise DownloadCancelled("cancelled") from None
                if attempt:
                    raise exc
            except UserError as exc:
                if str(exc) in _FATAL:
                    self._fatal = str(exc)
                    c._fail(exc)
                # Only the terminal error of this request can prove rejection.
                # An identically named callback, ping or broadcast error cannot.
                if write and dispatched and (
                    future is None
                    or not future.done()
                    or future.cancelled()
                    or future.exception() is not exc
                    or exc._broadcast
                    or str(exc) in {
                        "timeout",
                        "cancelled",
                        "protocol",
                        "unexpected_response",
                        "send_unknown",
                    }
                ):
                    raise SendUnknown("send_unknown") from None
                raise

    async def status(self, *, restart=True, timeout=10):
        """Read the live generation only when restart=False."""
        c = (await self._get()) if restart else self._connection
        if not c or not c.alive:
            raise PipeLost("worker_unavailable")
        return await c.control("status", timeout=timeout)

    async def ping(self):
        return await (await self._get()).control("ping")

    async def _query(self, method, **args):
        async with self._queries:
            return await self._call({"op": "read", "args": dict(method=method, **args)})

    async def resolve_chat(self, chat, *, linked=False):
        return await self._query("resolve_chat", peer=peer(chat), linked=linked)

    def _topic_slice(self, key, query, limit, rows, after, token=None, start=0):
        """Split one bounded Telegram window without re-fetching its pinned topics."""
        stop = min(start + limit, len(rows))
        # Scope even a window boundary to this client, peer and query. Keep
        # the native offset private until the caller consumes the last row.
        following = None
        if stop < len(rows) or after is not None:
            if token is None:
                token = uuid4().hex
                self._topic_windows[token] = (key, query, rows, after)
                if len(self._topic_windows) > 64:
                    self._topic_windows.popitem(last=False)
            following = f"w:{token}:{stop}"
        return {"topics": [row.copy() for row in rows[start:stop]], "next": following}

    async def forum_topics(self, chat, *, ids=None, cursor=None, limit=100, query=""):
        """Read one page of forum titles or look up 1–100 topic IDs.

        Pass next back to the same client, chat and query until None. Cursors
        are opaque. Restart the query if a window was evicted or the client closed.
        ID lookup omits deleted topics and never returns a cursor.
        """
        if (
            type(limit) is not int
            or not 1 <= limit <= 100
            or not isinstance(query, str)
            or len(query) > 256
            or re.search(r"[\x00-\x1f\x7f-\x9f]", query)
        ):
            raise ValueError("invalid_topic_page")
        if self._closed.is_set():
            raise UserError("closed")
        key = peer(chat)
        if isinstance(cursor, str) and cursor.startswith("w:"):
            if ids is not None:
                raise ValueError("invalid_topic_ids")
            match = re.fullmatch(r"w:([a-f0-9]{32}):([1-9][0-9]?|100)", cursor)
            if not match:
                raise ValueError("invalid_topic_cursor")
            token, index = match.groups()
            window = self._topic_windows.get(token)
            if not window or window[:2] != (key, query):
                raise ValueError("invalid_topic_cursor")
            _, _, rows, after = window
            start = int(index)
            if start > len(rows) or (start == len(rows) and after is None):
                raise ValueError("invalid_topic_cursor")
            self._topic_windows.move_to_end(token)
            if start < len(rows):
                return self._topic_slice(key, query, limit, rows, after, token, start)
            cursor = after
        offset = _topic_cursor(cursor)
        if ids is not None:
            if (
                offset or query
                or not isinstance(ids, (list, tuple, set, frozenset))
                or not 1 <= len(ids) <= 100
            ):
                raise ValueError("invalid_topic_ids")
            ids = list(dict.fromkeys(_positive(i) for i in ids))
        result = await self._query(
            "forum_topics",
            peer=key,
            page=dict(ids=ids, cursor=offset, limit=limit, query=query),
        )
        if self._closed.is_set():
            raise UserError("closed")
        response = _topic_page(result, ids, offset)
        if ids is not None:
            return response
        return self._topic_slice(key, query, limit, response["topics"], response["next"])

    async def messages(self, chat, ids):
        ids = [_positive(i) for i in ids]
        if len(ids) > 4096:
            raise ValueError("too_many_messages")
        unique = list(dict.fromkeys(ids))
        result = {}

        async def fetch(batch):
            try:
                rows = await self._query("messages", peer=peer(chat), ids=batch)
            except UserError as exc:
                if str(exc) != "message_too_large" or len(batch) < 2:
                    raise
                half = len(batch) // 2
                await fetch(batch[:half])
                await fetch(batch[half:])
                return
            if not isinstance(rows, list) or len(rows) != len(batch):
                raise UserError("invalid_messages")
            for number, item in zip(batch, rows):
                if item is not None and (
                    not isinstance(item, dict) or item.get("id") != number
                ):
                    raise UserError("wrong_message")
                result[number] = item

        for start in range(0, len(unique), 32):
            await fetch(unique[start : start + 32])
        return [result[i] for i in ids]

    async def history(self, chat, *, cursor=0, end=0, ascending=True, limit=0, observe=None):
        """The ascending cursor and end are inclusive. Descending cursor is exclusive.

        observe(rows, next_cursor) receives every verified page before its first
        row is yielded, so a caller can save it together with its position.
        """
        if (
            not all(type(v) is int and 0 <= v < 2**31 for v in (cursor, end, limit))
            or type(ascending) is not bool
        ):
            raise ValueError("invalid_range")
        remaining = limit or 2**31 - 1
        key = peer(chat)
        while remaining:
            count = min(32, remaining)
            page = await self._query(
                "history",
                peer=key,
                page=dict(cursor=cursor, end=end, ascending=ascending, limit=count),
            )
            if (
                not isinstance(page, dict)
                or not isinstance(page.get("items"), list)
                or len(page["items"]) > count
                or "next_cursor" not in page
            ):
                raise UserError("invalid_history")
            previous = cursor - 1 if ascending else cursor or (2**31)
            for row in page["items"]:
                mid = row.get("id") if isinstance(row, dict) else None
                if (
                    type(mid) is not int
                    or not 0 < mid < 2**31
                    or (end and mid > end)
                    or (mid <= previous if ascending else mid >= previous)
                ):
                    raise UserError("history_not_advancing")
                previous = mid
            following = page["next_cursor"]
            if following is not None and (
                type(following) is not int
                or not 0 < following < 2**31
                or (ascending and (following <= cursor or following <= previous))
                or (
                    not ascending
                    and (following > previous or (cursor and following >= cursor))
                )
            ):
                raise UserError("history_not_advancing")
            if observe is not None:
                observe(page["items"], following)
            for row in page["items"]:
                remaining -= 1
                yield row
            if following is None:
                return
            cursor = following

    async def album(self, chat, message_id):
        return await self._query(
            "album", peer=peer(chat), message_id=_positive(message_id)
        )

    async def discussion(self, chat, message_id):
        return await self._query(
            "discussion", peer=peer(chat), message_id=_positive(message_id)
        )

    async def permissions(self, chat, member):
        return await self._query("permissions", peer=peer(chat), member=peer(member))

    def item(self, chat, message_id, media_id, size, output):
        target = Path(os.path.abspath(output))
        try:
            relative = target.relative_to(self.root).as_posix()
        except ValueError:
            raise ValueError("unsafe_path") from None
        if (
            type(size) is not int
            or not 0 < size <= 8 * 2**30
            or not isinstance(media_id, str)
            or not re.fullmatch(r"(?:photo|document):-?[1-9][0-9]{0,18}", media_id)
        ):
            raise ValueError("invalid_media")
        decimal(media_id.split(":")[1])
        return dict(
            peer=str(decimal(peer(chat))),
            message_id=_positive(message_id),
            media_id=media_id,
            size=size,
            path=relative,
        )

    def _wake_transfers(self):
        if self._changed is not None:
            self._changed.set_result(None)
            self._changed = None

    @asynccontextmanager
    async def _transfer(self, path, cancelled, paused):
        # Keep arrival order among distinct, writable paths. A duplicate does
        # not occupy one of the worker slots while the original is draining.
        key = os.path.normcase(os.path.normpath(path))
        token = object()
        self._waiting[token] = key
        try:
            while True:
                if self._closed.is_set() or (cancelled and cancelled()):
                    raise DownloadCancelled("cancelled")
                if paused and paused():
                    yield False
                    return
                if len(self._outputs) < self._slots:
                    first = next(
                        (t for t, k in self._waiting.items() if k not in self._outputs),
                        None,
                    )
                    if first is token:
                        break
                if self._changed is None:
                    self._changed = asyncio.get_running_loop().create_future()
                # asyncio.wait leaves the shared wakeup intact on cancellation.
                await asyncio.wait(
                    (self._changed,), timeout=0.2 if cancelled or paused else None
                )
        finally:
            del self._waiting[token]
            self._wake_transfers()
        self._outputs.add(key)
        try:
            yield True
        finally:
            self._outputs.remove(key)
            self._wake_transfers()

    async def download(
        self,
        chat,
        message_id,
        media_id,
        size,
        output,
        *,
        progress=None,
        cancelled=None,
        paused=None,
    ):
        args = self.item(chat, message_id, media_id, size, output)
        while True:
            if self._closed.is_set() or (cancelled and cancelled()):
                raise DownloadCancelled("cancelled")
            if paused and paused():
                await asyncio.sleep(0.20)
                continue
            async with self._transfer(args["path"], cancelled, paused) as acquired:
                if not acquired:
                    continue
                was_paused = False

                def pause():
                    nonlocal was_paused
                    was_paused = bool(paused and paused())
                    return was_paused

                def notify(event):
                    n = event.get("bytes")
                    if (
                        progress
                        and type(n) is int
                        and 0 <= n <= size
                        and event.get("total") == size
                    ):
                        progress(n, size)

                try:
                    result = await self._call(
                        {"op": "download", "args": args},
                        timeout=None,
                        progress=notify,
                        cancelled=cancelled,
                        paused=pause,
                    )
                except UserError as exc:
                    if str(exc) != "cancelled":
                        raise
                    if (
                        was_paused
                        and not self._closed.is_set()
                        and not (cancelled and cancelled())
                    ):
                        continue
                    raise DownloadCancelled("cancelled") from None
                if (
                    not isinstance(result, dict)
                    or type(result.get("bytes")) is not int
                    or result["bytes"] != size
                    or not isinstance(result.get("sha256"), str)
                    or not re.fullmatch("[0-9a-f]{64}", result["sha256"])
                    or type(result.get("skipped")) is not bool
                    or type(result.get("reused_bytes")) is not int
                    or not 0 <= result["reused_bytes"] <= size
                ):
                    raise UserError("invalid_receipt")
                path = self.root / args["path"]
                if not path.is_file() or path.stat().st_size != size:
                    raise UserError("missing_output")
                return DownloadResult(
                    path,
                    size,
                    result["sha256"],
                    result["skipped"],
                    result["reused_bytes"],
                )

    async def deliver(
        self,
        journal,
        source,
        target,
        members,
        *,
        mode="copy",
        reply=None,
        topic=None,
        source_topic=None,
        progress=None,
        cancelled=None,
        cleanup=False,
        retry=False,
        attempt=None,
    ):
        """Persist before dispatch. An ambiguous write is never repeated automatically.

        retry=True lets the caller send members without a receipt again, under
        their first random IDs. The caller limits how often it does so.

        If provided, attempt.reserve(db) and attempt.refund(db) run synchronously
        in the journal transactions for this send. Neither may commit or roll
        back. reserve may return a zero-argument callback to mark the commit
        in memory immediately before writing the frame.
        """
        source = str(decimal(peer(source)))
        target = str(decimal(peer(target)))
        if mode not in ("copy", "forward", "upload") or not isinstance(members, list):
            raise ValueError("invalid_delivery")
        if topic is not None:
            _positive(topic)
            if topic == 1:
                raise ValueError("invalid_topic")
        if source_topic is not None:
            _positive(source_topic)
        if reply is not None:
            _positive(reply)
        payload = dict(
            mode=mode,
            source=source,
            target=target,
            members=copy.deepcopy(members),
            topic=topic,
            reply=reply,
        )
        async with self._writes:
            connection = await self._get()

            def check():
                if self._closed.is_set() or self._connection is not connection:
                    raise UserError("send_not_sent")
                if (
                    journal.account != int(self.identity["id"])
                    or journal.binding not in (None, self.binding)
                    or (connection is not None and connection.binding != self.binding)
                ):
                    raise UserError("account_mismatch")
                if cancelled and cancelled():
                    raise DownloadCancelled("cancelled")

            check()
            key = body = ids = on_commit = None
            submitted = False

            def prepare(encode_request):
                nonlocal key, body, ids, on_commit
                with journal.transaction():
                    check()
                    key, body, ids = journal._begin(payload, retry=retry)
                    if body is None:
                        return None
                    # The source scope guards the RPC, not the stored intent.
                    if source_topic is not None:
                        body["source_scope"] = {"id": source_topic, "forum": True}
                    frame = encode_request({"op": "send", "args": body})
                    if attempt is not None:
                        on_commit = attempt.reserve(journal.db)
                    return frame

            def dispatch():
                nonlocal submitted
                submitted = True
                if on_commit is not None:
                    on_commit()

            try:
                receipt = await self._call(
                    {"op": "send"},
                    write=True,
                    prepare=prepare,
                    before_write=dispatch,
                    timeout=None,
                    cancelled=cancelled,
                    progress=progress,
                )
            except BaseException as exc:
                if not submitted:
                    raise
                code = str(exc) if isinstance(exc, UserError) else None
                retryable = code in ("flood_wait", "send_not_sent", "send_cancelled")
                rejected = code in _SEND_REJECTIONS
                journal.finish(
                    key, rejected=rejected, retryable=retryable, attempt=attempt
                )
                if code == "send_cancelled":
                    raise DownloadCancelled("cancelled") from None
                if not (retryable or rejected) and isinstance(exc, Exception):
                    raise SendUnknown("send_unknown") from None
                raise
            if body is not None:
                ids = receipt.get("ids") if isinstance(receipt, dict) else None
                if (
                    journal.finish(key, ids if isinstance(ids, list) else [])
                    != "confirmed"
                ):
                    raise SendUnknown("send_unknown")
            retained = []
            if cleanup is True and mode == "upload" and not (cancelled and cancelled()):
                relocated = body is None and not journal.matches_original(key, payload)
                for m in payload["members"]:
                    if relocated:
                        retained.append(m["message_id"])
                        continue
                    try:
                        item = dict(
                            peer=source,
                            message_id=m["message_id"],
                            media_id=m["media_id"],
                            size=m["size"],
                            path=m["file"]["path"],
                        )
                        ack = await self._call(
                            {
                                "op": "cleanup",
                                "args": {"item": item, "sha256": m["file"]["sha256"]},
                            },
                            write=True,
                            timeout=None,
                        )
                        if ack is not True:
                            retained.append(m["message_id"])
                    except (UserError, DownloadCancelled, OSError):
                        retained.append(m["message_id"])
            return dict(
                operation_id=key, ids=ids, duplicate=body is None, retained=retained
            )
