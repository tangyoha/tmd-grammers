"""Explicit first login for an independent Rust profile. No automatic prompts."""

import argparse
import asyncio
import getpass
import json
import subprocess
import sys
import warnings
from contextlib import suppress
from pathlib import Path

from .client import _EXECUTABLE, DownloadError, _error
from .protocol import spawn, encode, reap, _finish
from .user import checked_proxy


def _credentials(config, expected_user_id=None):
    if config:
        from ruamel.yaml import YAML

        settings = YAML(typ="safe").load(config.read_text(encoding="utf-8-sig"))
        if settings.get("telegram_user_id") is not None:
            if expected_user_id not in (None, settings["telegram_user_id"]):
                raise ValueError("account_mismatch")
            expected_user_id = settings["telegram_user_id"]
        api_id, api_hash = settings.get("api_id"), settings.get("api_hash")
    else:
        api_id = api_hash = None
    if expected_user_id is not None and (
        type(expected_user_id) is not int or not 0 < expected_user_id < 2**63
    ):
        raise ValueError("invalid_user_id")
    if isinstance(api_id, bool):
        raise ValueError("invalid_api_id")
    if not api_id or not api_hash:
        api_id = getpass.getpass("API ID > ")
        api_hash = getpass.getpass("API Hash > ")
    return {
        "api_id": int(api_id),
        "api_hash": str(api_hash).strip(),
        "phone": getpass.getpass("Phone number (+country code) > ").strip(),
        "expected_user_id": expected_user_id,
    }


class LoginPipe:
    """One exclusive first-login worker. Only the owning coordinator may drive it."""

    def __init__(self):
        self.process = None

    async def open(
        self, *, api_id, api_hash, method, phone="", expected_user_id=None, proxy=None
    ):
        if self.process:
            raise DownloadError("login_busy")
        frame = dict(
            api_id=api_id,
            api_hash=api_hash,
            method=method,
            phone=phone,
            expected_user_id=expected_user_id,
            proxy=checked_proxy(proxy),
        )
        try:
            self.process, interrupted = await _finish(
                spawn([str(_EXECUTABLE), "--login"])
            )
            if interrupted:
                raise asyncio.CancelledError
            if await asyncio.wait_for(self.receive(), 15) != {"event": "login"}:
                raise DownloadError("protocol")
            await self.send(frame)
        except BaseException:
            await self.close()
            raise

    async def send(self, frame):
        data = encode(frame, 16384)
        if not self.process or self.process.returncode is not None:
            raise DownloadError("login_worker_exited")
        try:
            self.process.stdin.write(data)
            await asyncio.wait_for(self.process.stdin.drain(), 5)
        except (OSError, RuntimeError, TimeoutError):
            raise DownloadError("login_worker_exited") from None

    async def receive(self):
        raw = await self.process.stdout.readline()
        try:
            if not raw or len(raw) > 16384:
                raise DownloadError("login_worker_exited")
            event = json.loads(raw)
        except (ValueError, RecursionError):
            raise DownloadError("protocol") from None
        if not isinstance(event, dict):
            raise DownloadError("protocol")
        if event.get("ok") is False:
            raise DownloadError(_error(event))
        if event.get("event") == "saved":
            if (
                event.get("ok") is not True
                or await asyncio.wait_for(self.process.wait(), 10) != 0
            ):
                raise DownloadError("login_worker_exited")
        return event

    async def _close(self):
        p = self.process
        with suppress(OSError):
            p.stdin.close()
        try:
            await asyncio.wait_for(p.wait(), 7)
        except TimeoutError:
            with suppress(OSError):
                p.terminate()
            try:
                await asyncio.wait_for(p.wait(), 3)
            except TimeoutError:
                await reap(p)
        self.process = None

    async def close(self):
        if self.process:
            await _finish(self._close(), propagate=True)


def login(port=None, config=None, *, expected_user_id=None, proxy=None):
    if not sys.stdin.isatty():
        raise ValueError("A local terminal is required")
    if port is not None:
        if proxy is not None or type(port) is not int or not 0 < port <= 65535:
            raise ValueError("invalid_proxy")
        proxy = dict(scheme="socks5", hostname="127.0.0.1", port=port)
    proxy = checked_proxy(proxy)
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        with subprocess.Popen(
            [str(_EXECUTABLE), "--login"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as worker:
            try:
                for line in worker.stdout:
                    event = json.loads(line)
                    if event.get("ok") is False:
                        raise DownloadError(_error(event))
                    action = event.get("event")
                    if action == "saved" and event.get("ok"):
                        if worker.wait(10) != 0:
                            raise DownloadError("login_worker_exited")
                        return
                    if action == "login":
                        answer = dict(
                            _credentials(config, expected_user_id),
                            method="phone",
                            proxy=proxy,
                        )
                    elif action == "authorized":
                        answer = {"action": "commit"}
                    elif action in ("password", "code"):
                        prompt = (
                            "Telegram code > "
                            if action == "code"
                            else "Two-step verification password > "
                        )
                        value = getpass.getpass(prompt)
                        if not value:
                            raise DownloadError("cancelled")
                        answer = {"action": action, "value": value}
                    elif action == "flood":
                        raise DownloadError("flood_wait")
                    else:
                        raise DownloadError("protocol")
                    worker.stdin.write(encode(answer, 16384))
                    worker.stdin.flush()
                raise DownloadError("login_worker_exited")
            finally:
                with suppress(OSError):
                    worker.stdin.close()
                if worker.poll() is None:
                    try:
                        worker.wait(7)
                    except subprocess.TimeoutExpired:
                        with suppress(OSError):
                            worker.terminate()
                        try:
                            worker.wait(3)
                        except subprocess.TimeoutExpired:
                            with suppress(OSError):
                                worker.kill()
                            worker.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-port", type=int, help="Optional loopback SOCKS5 port")
    parser.add_argument(
        "--config",
        type=Path,
        help="Read api_id and api_hash from local YAML (requires ruamel.yaml)",
    )
    args = parser.parse_args()
    try:
        proxy = None
        if args.config and args.proxy_port is None:
            from ruamel.yaml import YAML

            cfg = YAML(typ="safe").load(args.config.read_text(encoding="utf-8-sig"))
            if "py_proxy" in cfg or "proxy" in cfg and cfg["proxy"] == {}:
                raise ValueError("Use the application to resolve legacy proxy keys")
            proxy = cfg.get("proxy")
        login(args.proxy_port, args.config, proxy=proxy)
    except DownloadError as exc:
        raise SystemExit(f"Login stopped ({exc})") from None
    except (KeyboardInterrupt, EOFError):
        raise SystemExit("Login cancelled") from None
    except Exception as exc:
        # Redact parser errors, which may contain the input line.
        raise SystemExit(f"Login failed ({type(exc).__name__})") from None
    print("Encrypted Rust user session saved.")


if __name__ == "__main__":
    main()
