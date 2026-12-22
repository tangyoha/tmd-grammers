"""Only in-memory index and package responses. No uploads or live PyPI access."""

import hashlib
import io
import json
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from tools import check_pypi as public
from tools.check_grammers import TARGETS


class Response(io.BytesIO):
    status = 200


class PublishedTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(public, "print", create=True))
        self.names = {f"tmd_grammers-1.0.0-py3-none-{tag}.whl" for tag in TARGETS.values()}
        self.files = [
            dict(
                filename=name,
                hashes={"sha256": hashlib.sha256(name.encode()).hexdigest()},
                url=f"https://files.pythonhosted.org/packages/{name}",
                yanked=False,
            )
            for name in sorted(self.names)
        ]
        self.manifest = "".join(
            f"{f['hashes']['sha256']}  {f['filename']}\n" for f in self.files
        )
        self.sleep = self.enterContext(patch.object(public.time, "sleep"))
        self.open = self.enterContext(patch.object(public, "build_opener")).return_value.open
        self.open.side_effect = self.respond

    def index(self):
        return Response(json.dumps(dict(name="tmd-grammers", files=self.files)).encode())

    def respond(self, req, *, timeout):
        self.assertGreater(timeout, 0)
        if isinstance(req, str):
            return Response(req.rsplit("/", 1)[1].encode())
        self.assertEqual(req.full_url, public.INDEX)
        self.assertIn("simple.v1+json", req.get_header("Accept"))
        return self.index()

    def verify(self):
        public.verify_published(self.names, self.manifest)

    def test_reads_back_every_wheel_and_retries_only_unfinished_files(self):
        seen = []
        expired = self.files[2]["url"]

        def fetch(req, *, timeout):
            if isinstance(req, str):
                seen.append(req)
                if req == expired and seen.count(req) == 1:
                    raise HTTPError(req, 404, "not propagated", {}, None)
            return self.respond(req, timeout=timeout)

        self.open.side_effect = fetch
        self.verify()
        self.assertCountEqual(seen, [f["url"] for f in self.files] + [expired])
        self.sleep.assert_called_once()

    def test_rejects_incomplete_or_duplicate_manifest_before_network(self):
        missing = self.manifest.splitlines()[1:]
        for lines in ([], missing, missing + missing[:1], [self.manifest.replace("  ", " ")]):
            with self.assertRaises(RuntimeError):
                public.verify_published(self.names, "\n".join(lines))
        self.open.assert_not_called()

    def test_missing_target_and_transient_failures_are_bounded(self):
        last = self.files.pop()
        with self.assertRaisesRegex(RuntimeError, last["filename"]):
            self.verify()
        self.assertGreater(self.open.call_count, 1)
        self.assertLess(self.open.call_count, 10)
        self.files.append(last)
        for code in (404, 429, 503):
            self.open.side_effect = HTTPError(public.INDEX, code, "unavailable", {}, None)
            with self.assertRaisesRegex(RuntimeError, str(code)):
                self.verify()

    def test_index_propagation_and_short_http_body_can_recover(self):
        last = self.files.pop()
        partial = self.index()
        self.files.append(last)
        short = Response(b"short")
        short.length = 3
        self.open.side_effect = [
            partial, self.index(), short, self.index(),
            *(Response(f["filename"].encode()) for f in self.files),
        ]
        self.verify()
        self.assertEqual(self.sleep.call_count, 2)

    def test_permanent_errors_do_not_fall_back_or_follow_redirects(self):
        first = self.files[0]
        for change in (
            {"hashes": {"sha256": "0" * 64}},
            {"yanked": True},
            {"yanked": "withdrawn by maintainer"},
            {"url": first["url"] + "?private=value"},
            {"url": "http://files.pythonhosted.org/" + first["filename"]},
            {"url": "https://elsewhere.invalid/" + first["filename"]},
        ):
            self.files[0] = dict(first, **change)
            with self.assertRaises(RuntimeError):
                self.verify()
        self.files[0] = first
        self.files.append(first)
        with self.assertRaisesRegex(RuntimeError, "Duplicate"):
            self.verify()
        self.open.side_effect = HTTPError(public.INDEX, 302, "moved", {}, None)
        self.assertIsNone(public._NoRedirects().redirect_request())
        with self.assertRaisesRegex(RuntimeError, "302"):
            self.verify()
        self.sleep.assert_not_called()

    def test_index_digest_alone_is_insufficient(self):
        self.open.side_effect = [self.index(), Response(b"truncated or replaced")]
        with self.assertRaisesRegex(RuntimeError, "Downloaded bytes"):
            self.verify()
        self.sleep.assert_not_called()

    def test_invalid_metadata_and_exhausted_budget_stop_the_check(self):
        self.open.side_effect = [Response(b'{"files":[]}')]
        with self.assertRaisesRegex(RuntimeError, "Malformed"):
            self.verify()
        with patch.object(public.time, "monotonic", side_effect=[0, 205, 205]):
            with self.assertRaisesRegex(RuntimeError, "Time limit"):
                self.verify()
        self.sleep.assert_not_called()
