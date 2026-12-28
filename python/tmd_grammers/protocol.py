"""Bounded, multiplexed protocol for the sole user worker. No public endpoint."""
import asyncio
import json
import re
import secrets
import subprocess

from .client import DownloadError, _error

VERSION = 2
LIMIT = 1 << 20
CAPS = frozenset(
    (
        "identity",
        "binding",
        "resolve_chat",
        "messages",
        "history",
        "forum_topics",
        "album",
        "discussion",
        "permissions",
        "download",
        "cancel",
        "status",
        "send",
        "publish_ticket",
    )
)


class UserError(DownloadError):
    """Only a fixed worker error code is safe to display."""

    _broadcast = False


class PipeLost(UserError):
    """The peer exited or stopped draining the pipe."""


class SendUnknown(UserError):
    """Delivery may have happened. Never automatically repeat the operation."""


def encode(frame, limit):
    try:
        data = (
            json.dumps(
                frame, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode()
            + b"\n"
        )
    except (TypeError, ValueError, RecursionError):
        raise UserError("invalid_request") from None
    if len(data) > limit:
        raise UserError("request_too_large")
    return data


def decimal(value, positive=False):
    if type(value) is not str or not re.fullmatch(r"-?[1-9][0-9]{0,18}", value):
        raise UserError("invalid_identifier")
    number = int(value)
    if number < -(2**63) or number >= 2**63 or (positive and number <= 0):
        raise UserError("invalid_identifier")
    return number


def checked_code(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9_]{1,64}", value):
        raise UserError("protocol")
    return value


async def spawn(command):
    return await asyncio.create_subprocess_exec(
        *command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        limit=LIMIT,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )


async def reap(process):
    if not process:
        return
    if process.stdin:
        process.stdin.close()
    if process.returncode is None:
        try:
            process.kill()
        except (ProcessLookupError, PermissionError):
            pass
    try:
        # Large pending output can block Process.wait until the pipe drains.
        await asyncio.wait_for(process.communicate(), 10)
    except (asyncio.TimeoutError, OSError, ValueError, RuntimeError):
        try:
            await asyncio.wait_for(process.wait(), 5)
        except asyncio.TimeoutError:
            raise UserError("worker_not_reaped") from None


async def _finish(operation, *, propagate=False):
    """Finish bounded IPC work even if its caller receives repeated cancellation."""
    task = asyncio.create_task(operation)
    interrupted = False
    while not task.done():
        try:
            # Cancelling wait() leaves our task alone. A cancelled shield can
            # log its exception on 3.14.7 even though we read the result below.
            await asyncio.wait((task,))
        except asyncio.CancelledError:
            interrupted = True
    if interrupted and propagate and not task.cancelled():
        error = task.exception()
        if error is None or (type(error) is UserError and str(error) == "cancelled"):
            raise asyncio.CancelledError
    return task.result(), interrupted


class Connection:
    """A process generation owns its reader, pending table and write order."""

    def __init__(self):
        self.epoch = secrets.token_hex(16)
        self.proc = None
        self.reader = None
        self.pending = {}
        self.serial = 0
        self.publish_serial = 0
        self._send_id = None
        self.lock = asyncio.Lock()
        self.broken = None
        self.closing = False
        self._controls = asyncio.Semaphore(4)
        self._reaper = None
        self.binding = None

    @property
    def alive(self):
        return (
            self.proc
            and self.proc.returncode is None
            and not self.broken
            and not self.closing
        )

    async def open(self, command, hello):
        try:
            self.proc, interrupted = await _finish(spawn(command))
        except OSError:
            raise UserError("worker_start_failed") from None
        if interrupted:
            # The caller closes this connection and needs the process handle.
            raise asyncio.CancelledError
        try:
            self.proc.stdin.write(
                encode(
                    dict(
                        hello,
                        v=VERSION,
                        epoch=self.epoch,
                        max_bytes=LIMIT,
                        require=sorted(CAPS),
                    ),
                    65536,
                )
            )
            await self.proc.stdin.drain()
        except (OSError, RuntimeError):
            # Preflight can reject a locked/missing profile before reading hello.
            pass
        event = await self._read(65536)
        if event["id"] != 0 or event["event"] != "ready":
            raise UserError("protocol")
        data = event["data"]
        if (
            not isinstance(data, dict)
            or data.get("max_bytes") != LIMIT
            or not isinstance(data.get("capabilities"), list)
        ):
            raise UserError("protocol")
        if not all(
            isinstance(k, str) for k in data["capabilities"]
        ) or not CAPS.issubset(data["capabilities"]):
            raise UserError("missing_capability")
        identity = data.get("identity")
        if not isinstance(identity, dict) or identity.get("kind") != "private":
            raise UserError("identity_mismatch")
        decimal(identity.get("id"), positive=True)
        if hello.get("expected_user_id") not in (None, identity["id"]):
            raise UserError("account_mismatch")
        actual = data.get("binding")
        if not isinstance(actual, str) or not re.fullmatch("[0-9a-f]{64}", actual):
            raise UserError("protocol")
        if hello.get("expected_binding") not in (None, actual):
            raise UserError("account_mismatch")
        self.binding = actual
        self.reader = asyncio.create_task(self._pump())
        return identity

    async def _read(self, limit=LIMIT):
        try:
            line = await self.proc.stdout.readline()
            if not line:
                raise PipeLost("worker_exited")
            if len(line) > limit or not line.endswith(b"\n"):
                raise UserError("protocol")
            event = json.loads(line)
        except (ValueError, RecursionError, UnicodeError):
            raise UserError("protocol") from None
        except (OSError, asyncio.IncompleteReadError):
            raise PipeLost("pipe_lost") from None
        if isinstance(event, dict) and event.get("ok") is False:
            raise UserError(_error(event))
        if (
            type(event) is not dict
            or event.get("epoch") != self.epoch
            or event.get("v") != VERSION
            or type(event.get("id")) is not int
            or "data" not in event
            or "event" not in event
        ):
            raise UserError("protocol")
        return event

    def _fail(self, exc):
        if not self.broken:
            self.broken = exc
            if self.proc and self.proc.stdin:
                self.proc.stdin.close()
            publishing = self._send_id in self.pending
            if self.proc and self.proc.returncode is None and (publishing or not self.closing):
                # The pump owns stdout until it exits. Close stdin first so
                # Rust has its 20s receipt window plus time to persist and exit.
                self._reaper = asyncio.create_task(self._reap_failed(25 if publishing else 3))
        for future, _ in self.pending.values():
            if not future.done():
                # A generation-wide error cannot prove the outcome of a send.
                error = type(exc)(*exc.args)
                error._broadcast = True
                future.set_exception(error)
        self.pending.clear()

    async def _reap_failed(self, timeout):
        if self.reader and not self.reader.done():
            self.reader.cancel()
            await asyncio.gather(self.reader, return_exceptions=True)

        async def discard():
            # Stop interpreting frames, but empty the pipe until the peer exits.
            try:
                while await self.proc.stdout.read(65536):
                    pass
            except OSError:
                # A failed output pipe does not mean the worker has exited.
                pass
            await self.proc.wait()

        try:
            await asyncio.wait_for(discard(), timeout)
        except (OSError, RuntimeError, asyncio.TimeoutError):
            await reap(self.proc)

    async def _pump(self):
        try:
            while True:
                event = await self._read()
                number = event["id"]
                if number not in self.pending:
                    raise UserError("unexpected_response")
                future, progress = self.pending[number]
                value = event["data"]
                if event["event"] == "progress":
                    if not isinstance(value, dict):
                        raise UserError("protocol")
                    if progress:
                        try:
                            progress(value)
                        except Exception:
                            # A UI callback cannot stop delivery of terminal events.
                            pass
                    continue
                if event["event"] == "error":
                    future.set_exception(UserError(checked_code(value)))
                elif event["event"] == "result":
                    future.set_result(value)
                else:
                    raise UserError("protocol")
                del self.pending[number]
        except UserError as exc:
            self._fail(exc)
        except asyncio.CancelledError:
            self._fail(PipeLost("closed"))
            raise
        except Exception:
            self._fail(UserError("protocol"))

    async def submit(self, request, progress=None, before_write=None, *, prepare=None):
        async with self.lock:
            priority = request["op"] in ("cancel", "shutdown")
            if not self.alive and not (
                self.closing and request["op"] == "shutdown" and not self.broken
            ):
                raise self.broken or PipeLost("closed")
            if len(self.pending) >= 16 and not priority:
                raise UserError("busy")
            number = self.serial + 1

            def encode_request(message):
                return encode(
                    dict(v=VERSION, epoch=self.epoch, id=number, request=message), LIMIT
                )

            # Dispatch preparation may commit a send intent. Do not yield from
            # that point through write(), or keep a transaction open for drain().
            if prepare is None:
                data = encode_request(request)
            else:
                data = prepare(encode_request)
                if data is None:
                    return None
            self.serial = number
            if before_write:
                before_write()
            future = asyncio.get_running_loop().create_future()
            # If cancelled during drain the original request may still have
            # been received. Retain it until the terminal event or pipe failure.
            future.add_done_callback(lambda f: None if f.cancelled() else f.exception())
            self.pending[number] = (future, progress)
            if request["op"] == "send":
                self._send_id = number
            try:
                self.proc.stdin.write(data)
                # Once write() succeeds we own a real request. Keep the lock
                # until drain completes, then cancel by ID outside the lock.
                _, interrupted = await _finish(
                    asyncio.wait_for(self.proc.stdin.drain(), 10)
                )
            except (OSError, RuntimeError, asyncio.TimeoutError):
                self._fail(PipeLost("pipe_write"))
                raise self.broken from None
            return number, future, interrupted

    async def control(self, op, timeout=10, **args):
        if op in ("ping", "status"):
            async with self._controls:
                return await self._control(op, timeout, **args)
        return await self._control(op, timeout, **args)

    async def _control(self, op, timeout, **args):
        message = {"op": op}
        if args:
            message["args"] = args
        _, future, interrupted = await self.submit(message)
        if interrupted:
            raise asyncio.CancelledError
        return await self._reply(future, timeout, "worker_unresponsive")

    async def _reply(self, future, timeout, failure):
        # The pump owns the reply even if its caller stops waiting.
        if not future.done():
            done, _ = await asyncio.wait((future,), timeout=timeout)
            if not done:
                self._fail(PipeLost(failure))
                raise self.broken
        return future.result()

    async def cancel(self, number, future, *, propagate=False):
        result, _ = await _finish(self._cancel(number, future), propagate=propagate)
        return result

    async def _cancel(self, number, future):
        if not future.done() and not self.closing:
            try:
                await self.control("cancel", target=number)
            except UserError:
                if not future.done():
                    self._fail(PipeLost("cancel_failed"))
        return await self._reply(future, 40 if self.closing else 30, "cancel_timeout")

    async def close(self):
        try:
            if self.alive and self.reader:
                self.closing = True
                try:
                    await self.control("shutdown", timeout=35)
                    self.proc.stdin.close()
                    await asyncio.wait_for(self.proc.wait(), 5)
                except (UserError, asyncio.TimeoutError, OSError):
                    pass
        finally:
            self.closing = True
            await _finish(self._cleanup(), propagate=True)

    async def _cleanup(self):
        if self.reader:
            self.reader.cancel()
            await asyncio.gather(self.reader, return_exceptions=True)
        self._fail(PipeLost("closed"))
        if self._reaper is not None:
            await self._reaper
        else:
            await reap(self.proc)
