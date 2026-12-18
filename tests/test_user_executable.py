"""Use only a synthetic profile and the installed worker. These tests stay offline."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from tmd_grammers import UserClient, UserError
from tmd_grammers.client import _EXECUTABLE, DownloadError
from tmd_grammers.login import _credentials, login


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.profile = self.root / ".telegram_media_downloader" / "default"
        self.env = patch.dict(
            os.environ,
            {
                "USERPROFILE": str(self.root),
                "HOME": str(self.root),
                "TMD_PROFILE_DIR": str(self.profile),
                "TMD_KEY_FILE": str(self.root / "keys" / "profile.key"),
            },
        )
        self.env.start()
        self.addCleanup(self.env.stop)

    async def test_ipc_routes_never_put_credentials_on_the_command_line(self):
        for scheme in ("http", "socks4", "socks5"):
            proxy = dict(
                scheme=scheme,
                hostname="gateway.local",
                port=8080,
                username="proxy-user",
            )
            if scheme != "socks4":
                proxy["password"] = "local-only%#"
            client = UserClient(self.root, proxy=proxy)
            self.assertEqual(client._hello["proxy"], proxy)
            self.assertIn("ipc", client._command)
            self.assertNotIn("proxy-user", str(client._command))
            self.assertNotIn("local-only", str(client._command))
        self.assertIsNone(UserClient(self.root)._hello["proxy"])
        self.assertNotIn("proxy", UserClient(self.root, proxy="saved")._hello)
        for bad in [
            dict(scheme="socks4"),
            dict(port=False),
            dict(hostname="host@x"),
            dict(password="\r\n"),
        ]:
            with self.assertRaisesRegex(ValueError, "invalid_proxy"):
                UserClient(self.root, proxy={**proxy, **bad})

    async def test_login_terminate_race_still_reaps_child(self):
        from unittest.mock import AsyncMock, Mock
        from tmd_grammers.login import LoginPipe

        pipe = LoginPipe()
        proc = pipe.process = Mock()
        proc.wait = AsyncMock(side_effect=[TimeoutError, 0])
        proc.terminate.side_effect = PermissionError
        await pipe.close()
        self.assertEqual(proc.wait.await_count, 2)
        self.assertIsNone(pipe.process)

    async def test_first_login_exclusivity_and_worker_reaping(self):
        from tmd_grammers.login import LoginPipe
        from tmd_grammers.protocol import spawn

        holder = await spawn([str(_EXECUTABLE), "--login"])
        try:
            self.assertEqual(
                json.loads(await holder.stdout.readline()), {"event": "login"}
            )
            with self.assertRaisesRegex(DownloadError, "profile_in_use"):
                await LoginPipe().open(api_id=12, api_hash="a" * 32, method="qr")
        finally:
            holder.stdin.close()
            await holder.wait()
        for _ in range(2):
            pipe = LoginPipe()
            try:
                await pipe.open(
                    api_id=12, api_hash="a" * 32, method="phone", phone="bad"
                )
                with self.assertRaisesRegex(DownloadError, "invalid_login"):
                    await pipe.receive()
            finally:
                await pipe.close()
            self.assertIsNone(pipe.process)
        self.assertFalse((self.profile / "grammers.dpapi").exists())

    async def rejected(self, error):
        client = UserClient(self.root / "out", proxy="socks5://127.0.0.1:1")
        try:
            with self.assertRaisesRegex(UserError, "^" + error + "$"):
                await client.start()
            self.assertIsNone(client.pid)
        finally:
            await client.close()

    def test_runtime_probe_accepts_fresh_separate_mounts_then_reopens(self):
        from tmd_grammers.protocol import CAPS, LIMIT, VERSION

        state = self.root / "state" / "tmd-runtime-check"
        key = self.root / "keys" / "tmd-runtime-check" / "probe.key"
        output = self.root / "downloads" / "probe"
        env = dict(os.environ, TMD_PROFILE_DIR=str(state), TMD_KEY_FILE=str(key))

        def probe(folder):
            hello = {
                "v": VERSION,
                "epoch": "a" * 32,
                "root": str(folder),
                "require": sorted(CAPS),
                "api_id": 1,
                "expected_user_id": "1",
                "max_bytes": LIMIT,
            }
            proc = subprocess.run(
                [str(_EXECUTABLE), "--check-runtime"],
                env=env,
                capture_output=True,
                check=False,
                input=json.dumps(hello).encode("ascii") + b"\n",
                timeout=30,
            )
            reply = json.loads(proc.stdout)
            self.assertEqual(proc.returncode == 0, reply["ok"])
            return reply

        self.assertFalse(key.parent.exists())
        self.assertFalse(state.exists())
        first = probe(output)
        self.assertEqual(first.get("storage"), "created", first.get("error"))
        self.assertEqual(probe(output)["storage"], "reused")
        self.assertEqual(probe(state)["error"], "unsafe_root")
        if os.name != "nt":
            self.assertTrue(key.is_file())
            self.assertEqual(probe(key.parent / "nested")["error"], "unsafe_root")
            self.assertFalse((key.parent / "nested").exists())
            key.unlink()
            self.assertEqual(probe(output)["error"], "invalid_key_file")
            self.assertFalse(key.exists())

    async def test_no_session_wrong_profile_lock_and_corruption(self):
        await self.rejected("missing_profile")
        self.profile.mkdir(mode=0o700, parents=True)
        await self.rejected("missing_session")
        with (self.profile / "client.lock").open("a+b") as lock:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            await self.rejected("profile_in_use")
        path = self.profile / (
            "grammers.dpapi" if os.name == "nt" else "grammers.vault"
        )
        path.write_bytes(b"invalid-local-fixture")
        if os.name != "nt":
            path.chmod(0o600)
            await self.rejected("invalid_key_file")
            key = Path(os.environ["TMD_KEY_FILE"])
            self.assertFalse(key.exists())
            key.parent.mkdir(mode=0o700)
            key.write_bytes(os.urandom(32))
            key.chmod(0o600)
            await self.rejected("invalid_vault")
        else:
            await self.rejected("dpapi")
        self.assertEqual(path.read_bytes(), b"invalid-local-fixture")
        self.assertFalse((self.root / "out").exists())

    def test_no_user_mode_direct_override(self):
        proc = subprocess.run(
            [str(_EXECUTABLE), "--user", "--direct"],
            capture_output=True,
            check=False,
            input=b"",
            timeout=10,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(
            json.loads(proc.stdout), {"ok": False, "error": "invalid_proxy"}
        )
        self.assertFalse(self.profile.exists())

    def test_owner_is_part_of_private_login_input(self):
        with patch(
            "tmd_grammers.login.getpass.getpass",
            side_effect=["19", "x" * 32, "+12020000000"],
        ):
            result = _credentials(None, 41)
        self.assertEqual(result["expected_user_id"], 41)
        with self.assertRaises(ValueError):
            _credentials(None, True)

    def test_saved_needs_a_successful_login_worker_exit(self):
        worker = MagicMock()
        worker.stdout = [b'{"ok":true,"event":"saved"}\n']
        worker.wait.return_value = 1
        with (
            patch("tmd_grammers.login.sys.stdin.isatty", return_value=True),
            patch("tmd_grammers.login.subprocess.Popen") as popen,
        ):
            popen.return_value.__enter__.return_value = worker
            with self.assertRaisesRegex(DownloadError, "login_worker_exited"):
                login(7897)
        worker.stdin.write.assert_not_called()

    def test_obsolete_and_undocumented_modes_fail_closed(self):
        for args in [
            [],
            ["--bridge"],
            ["--queue"],
            ["--resident"],
            ["--user", "--schedule", "legacy"],
        ]:
            with self.subTest(args=args):
                result = subprocess.run(
                    [str(_EXECUTABLE), *args],
                    input=b"{}",
                    capture_output=True,
                    check=False,
                    timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(json.loads(result.stdout)["ok"])
                self.assertFalse(self.profile.exists())
