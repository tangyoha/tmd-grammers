"""Explicit first login for an independent Rust profile. No automatic prompts."""
import argparse
import getpass
import json
import subprocess
import sys
import warnings
from pathlib import Path

from .client import _EXECUTABLE, DownloadError, _error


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


def login(port, config=None, *, expected_user_id=None):
    if not sys.stdin.isatty() or not 0 < port <= 65535:
        raise ValueError(
            "A local terminal and a valid loopback SOCKS5 port are required"
        )
    prompts = {
        "login": lambda: _credentials(config, expected_user_id),
        "code": lambda: getpass.getpass("Telegram code > ").strip(),
        "password": lambda: getpass.getpass("Two-step verification password > "),
    }
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        with subprocess.Popen(
            [str(_EXECUTABLE), "--login", f"socks5://127.0.0.1:{port}"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as worker:
            try:
                for line in worker.stdout:
                    event = json.loads(line)
                    if event.get("ok") is False:
                        raise DownloadError(_error(event))
                    if event == {"ok": True, "event": "saved"}:
                        if worker.wait(10) != 0:
                            raise DownloadError("login_worker_exited")
                        return
                    answer = prompts.pop(event["event"])()
                    worker.stdin.write(json.dumps(answer).encode() + b"\n")
                    worker.stdin.flush()
                raise DownloadError("login_worker_exited")
            finally:
                if worker.poll() is None:
                    worker.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-port", type=int, required=True)
    parser.add_argument(
        "--config",
        type=Path,
        help="Read api_id and api_hash from local YAML (requires ruamel.yaml)",
    )
    args = parser.parse_args()
    try:
        login(args.proxy_port, args.config)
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
