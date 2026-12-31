<h1 align="center">tmd-grammers</h1>

<p align="center">
  <a href="https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml"><img alt="Engine CI" src="https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml/badge.svg?branch=dev"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/pyproject.toml"><img alt="CPython 3.11 to 3.15" src="https://img.shields.io/badge/Python-3.11%E2%80%933.15-3776AB?logo=python&logoColor=white"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-002-user-ipc.md"><img alt="IPC v2" src="https://img.shields.io/badge/IPC-v2-00796B"></a>
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/License-MIT-blue"></a>
</p>

<h3 align="center">
  <a href="https://github.com/tangyoha/tmd-grammers/blob/dev/README_CN.md">中文</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader">Downloader</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader/discussions/categories/ideas">Feature request</a><span> · </span>
  <a href="https://github.com/tangyoha/tmd-grammers/issues">Report a bug</a><span> · </span>
  <a href="https://github.com/tangyoha/telegram_media_downloader/discussions">Discussions</a><span> · </span>
  <a href="https://t.me/TeegramMediaDownload">Telegram Community</a>
</h3>

<br />

## Overview

**tmd-grammers** gives Python applications an asynchronous interface to a Telegram user account. One wheel contains the Python SDK and a Rust worker. The worker stays running across requests and communicates with Python over private stdin and stdout pipes. It opens no local listening port.

**Want to download files from a chat or a Bot command?** Start with [Telegram Media Downloader](https://github.com/tangyoha/telegram_media_downloader). Its 3.0.0 release candidate uses `tmd-grammers 0.7.0`. The instructions below are for installing or embedding the engine.

| Component | Responsibilities |
| --- | --- |
| [Telegram Media Downloader](https://github.com/tangyoha/telegram_media_downloader) | Configuration, Bot commands, filters, queue, progress, Web UI and local application state |
| [tmd-grammers](https://github.com/tangyoha/tmd-grammers) | User login, chat history, albums, discussions, permissions, downloads and sending as the user |
| [grammers-tmd](https://github.com/tangyoha/grammers-tmd) | Pinned MTProto implementation based on [Grammers](https://codeberg.org/Lonami/grammers) 0.12.0, Telegram layer 233 |

## Installation

Use CPython **3.11–3.15** in a virtual environment. Choose the wheel for your operating system and CPU. The wheel includes the native executable, so installing it requires no Rust toolchain.

| Operating system | CPU | Requirements |
| --- | --- | --- |
| Windows | x86-64 | 64-bit Python |
| Linux | x86-64, ARM64 | glibc 2.28 or later |
| macOS | Intel, Apple silicon | macOS 11 or later, subject to your Python version |

### Install a candidate build

1. Get the matching wheel and `SHA256SUMS` from the same reviewed build. The [Engine CI](https://github.com/tangyoha/tmd-grammers/actions/workflows/ci.yml) artifacts are named `tmd-wheels` and `tmd-native`, respectively.
2. Compare the wheel's SHA-256 with its entry in `SHA256SUMS`. Put the verified wheel in `wheelhouse/`.
3. Activate your virtual environment and run the following commands.

```console
python -m pip install --only-binary=:all: --no-index --find-links=wheelhouse tmd-grammers==0.7.5
python -c "from importlib.metadata import version; print(version('tmd-grammers'))"
```

Once `0.7.5` is available on PyPI, you can omit `--no-index --find-links=wheelhouse`. We ship platform wheels only. The standalone `tdl-rust-*.zip` archives are for applications that implement IPC v2 themselves.

## Configuration

### Sign in once

When using the downloader, enable its Web UI to sign in with a QR code or phone number. Both methods use your Telegram application ID and hash and support a two-step password. The Web UI, channel rules and Bot commands share one authorized Rust user session.

For phone sign-in in an interactive terminal, the following example uses a local SOCKS5 port. Omit `--proxy-port 7897` for a direct connection.

```console
python -m tmd_grammers.login --proxy-port 7897
```

With `ruamel.yaml` installed, `python -m tmd_grammers.login --config config.yaml` reads `api_id`, `api_hash` and optional `telegram_user_id` and `proxy`. The SDK uses `LoginPipe` with a separate `--login` worker. API credentials, proxy passwords, codes and two-step passwords travel over stdin. Keep protocol frames out of logs and credentials out of source control.

If the profile already has credentials, start the downloader directly. The login helper refuses to overwrite them. One main user connection can own a profile at a time. The Bot has its own identity. Keep the user session separate from Pyrogram.

### Keep the session across restarts

| System | Default profile | Files to keep |
| --- | --- | --- |
| Windows | `%USERPROFILE%\.telegram_media_downloader\default` | `grammers.dpapi`, protected by the current Windows account, and `receipts.db` |
| Linux and macOS | `$HOME/.telegram_media_downloader/default` | `grammers.vault`, its matching `profile.key`, and `receipts.db` |

- On Linux and macOS, use absolute paths in `TMD_PROFILE_DIR` and `TMD_KEY_FILE` to store the key separately. Keep directories private (`0700`) and files owner-only (`0600`). Back up the vault and key separately. If the key is missing, restore the original before starting.
- Sign in separately when changing operating systems or Windows users. Never run two clients on copies of the same authorization.
- Keep the downloader's `sessions/user-v2.db` after first use. It tracks account and application bindings, send receipts and update progress.
- A `proxy` mapping accepts `scheme`, `hostname`, `port` and optional `username` and `password`. SOCKS5 and HTTP CONNECT support password authentication. SOCKS4 accepts only a user ID. Use `None` for direct access.

## Usage

This read-only example prints up to five recent message IDs from a public channel. Stop any downloader using the same profile first. Reuse one `UserClient` for the lifetime of your application.

```python
import asyncio
from pathlib import Path

from tmd_grammers import UserClient


async def main():
    root = Path("downloads")
    root.mkdir(exist_ok=True)
    async with UserClient(root, proxy="socks5://127.0.0.1:7897") as user:
        channel = await user.resolve_chat("telegram")
        async for message in user.history(channel["id"], ascending=False, limit=5):
            print(message["id"])


if __name__ == "__main__":
    asyncio.run(main())
```

### Download scheduling

The default `schedule="priority"` allows up to four active files. Each data center gives the first eligible file priority. When it has no more parts ready to request, another file can use spare capacity. All data centers share one account-level rate limit.

| Setting | Behavior |
| --- | --- |
| `schedule="single"` | One file at a time, with the same adaptive scheduler. Select one mode per worker. |
| `connections` | Up to 8 connections per media data center, or 1 on a regular route. Use `connections=2` to lower the ceiling. |
| Request window | 128 KiB per part. Each connection starts at 4 parts and grows to 16. The account allows up to 128 outstanding parts. |
| Resume and idle time | Resume records support 128, 256 and 512 KiB blocks. At startup the worker connects to the data centers the account has already used, unless `connections` is 1. After 15 seconds idle, it keeps one connection per media data center open and closes the rest, keeps valid authorization and the session count, and resets the windows. An open connection is checked every 10 seconds and replaced in the background, for example after a VPN change. |

### Progress and recovery

Call `await user.status(restart=False)` to inspect the existing worker without starting a new one. It reports active downloads, connections and windows.

| Metric | Meaning |
| --- | --- |
| `rps` | File requests in the last second |
| `part_retries` / `session_replays` | Part retries and protocol-level replays, counted separately |
| `flood_waits` / `cooldown_ms` | Account wait events and remaining cooldown in milliseconds |

Counters reset when the worker restarts. A persisted cooldown survives the restart. The SDK verifies identity on startup and recovery. It retries reads and verified downloads within a bounded budget. If the pipe breaks during a send, check the destination before retrying. The SDK does not replay that send automatically.

Stop the downloader before inspecting pending operations. Keep the original database and files until you have checked the target messages.

```console
python -m tmd_grammers.reconcile sessions/user-v2.db
```

Since 0.7.2 the SDK and worker require the IPC v2 capability `publish_ticket`. Upgrade both with the matching application. Keep the current journal, download receipts and encrypted worker profile together. Restoring one older snapshot can invalidate send history.

After binding a journal, call `await user.recover_tickets(journal)` once before scanning. It settles every send that a crash or a lost connection left open. The caller keeps no send records of its own: `journal.member_states()` tells which messages are `confirmed`, `review`, `ready` or `rejected`.

The worker saves an armed record immediately before calling Telegram and persists the result before replying. If it stops between those writes, or its record is lost, delivery is uncertain. The **first uncertain outcome pauses the affected send for review**. Neither restarting nor passing `retry=True` bypasses review. Partial album receipts also require review. Sends that never started, rate limits and requests that Telegram refused with 400, 403 or 406 did not arrive and may be retried. A duplicate random ID is the exception and requires review.

Only rows with `"review": true` need a decision. `--confirmed` records verified destination message IDs in member order. `--verified-absent` lets the next `retry=True` send the message again under its first random ID. Rows with `"active": true` still have a ticket: start the application once so that the worker can report the outcome. If the row stays active, the worker cannot read its record. Keep both files and skip that message. Never edit the tables by hand.

The worker commits completed files without overwriting existing targets. It uses open handles on [Windows](https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_rename_info), `renameat2(RENAME_NOREPLACE)` on Linux and `renameatx_np(RENAME_EXCL)` on macOS. A path outside the download root, a file conflict or an unsupported filesystem stops the operation and preserves recovery state.

On Linux, if exclusive rename is unsupported, download destinations may use exclusive hard-link creation in the same directory. A conflict or an unexpected link count stops publication. This fallback does not apply to credentials.

New downloads write receipt rows to `receipts.db` in the engine profile folder next to `client.lock`. The engine asks the database first, then reads either kind of old receipt file when the row is absent. Old files stay in place and must be kept. A damaged database entry is never bypassed by an older copy. If the database cannot be opened, the engine stops with `open_receipts`. Restore it from a backup. Without one you can delete it, but downloading the files it recorded again then ends in `output_exists`. An older engine does not know the new receipts, so it stops with `output_exists` for those files instead of skipping them. Partial downloads and their checkpoints stay next to the media.

Uploads keep local files, including after a complete confirmation. From a protected source, uploads and plain-text copies work, while media copies and forwards remain refused. The legacy `cleanup=True` argument reports retained member IDs in `retained`. The worker rejects the old `cleanup` command. It checks the file before uploading and verifies the length and SHA-256 of the actual uploaded bytes before publishing. A mismatch stops publication. Only a confirmed upload can reuse a receipt after a path change, and all other payload fields must match. Preserve the journal. If a legacy entry cannot be matched after a rename, first restore the original path.

### Forum topics

In 0.7.1, `UserClient.forum_topics` returns one page of forum topic IDs and titles. The SDK splits batches containing extra pinned topics to respect the requested limit of 1–100. Pass `next` unchanged to the same client with the same chat and query. Stop when it is `None`, even after a short page. Restart from the first page if a cursor expires.

```python
page = await user.forum_topics(chat_id, query="Python", limit=25)
if page["next"] is not None:
    page = await user.forum_topics(chat_id, query="Python", limit=25, cursor=page["next"])

selected = await user.forum_topics(chat_id, ids=[1, 42])
titles = {item["id"]: item["title"] for item in selected["topics"]}
```

`history(chat_id, topic=42)` reads the messages of one topic only.

The ID lookup accepts up to 100 positive IDs without a query or cursor. It omits deleted topics. A missing title is an empty string. For stable archive paths, use the chat ID and topic ID together. Titles may change or repeat.

Messages include `topic_created`. A topic creation event uses its own message ID as `topic_id`. Other forum messages carry their actual topic ID, including `1` for General. Non-forum messages get no default topic. Cross-chat replies need a trusted topic root. Service messages only help locate the topic.

With `UserClient.deliver`, `source_topic` filters the source and is checked again before sending without changing the operation key. Pass the destination separately as `topic`. Use `None` for General. Passing `topic=1` raises `invalid_topic`. Older General receipts still prevent duplicate delivery.

## Upgrading to 0.6.0

Use the downloader's `chat` ranges or `UserClient` for single and batch downloads. Version 0.6.0 removes IPC v1, `legacy`, `Downloader`, `--bridge`, `--resident`, `--queue` and the direct URL command. The raw `--user` entry point expects an IPC v2 handshake. Windows retains the offline `--repair-alias` command.

## Contributing

Clone the engine with its pinned fork to build from source.

```console
git clone --recurse-submodules https://github.com/tangyoha/tmd-grammers.git
cd tmd-grammers
```

The following engineering guides are in Chinese.

- [Build, sync upstream and roll back](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/maintenance.zh-CN.md) · [Repository boundaries](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-001-grammers-split.md)
- [IPC v2](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-002-user-ipc.md) · [Download scheduling](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-006-resident-ipc.md) · [Forum topics](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-007-topic-scope.md)
- [0.6.0 release checks](https://github.com/tangyoha/tmd-grammers/blob/dev/docs/SPEC-008-release.md) · [MIT license](https://github.com/tangyoha/tmd-grammers/blob/dev/LICENSE)
