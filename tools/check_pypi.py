"""Read back the exact wheels uploaded by the tag workflow. No write credentials."""

import hashlib
import json
import re
import time
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

INDEX = "https://pypi.org/simple/tmd-grammers/"


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class _Pending(Exception):
    """The public index or a distribution server may still be catching up."""


def _read(request, label, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise _Pending(f"Time limit reached before checking {label}")
    try:
        response = build_opener(_NoRedirects).open(request, timeout=min(20, remaining))
    except HTTPError as exc:
        exc.close()
        reason = f"{label} returned HTTP {exc.code}"
        if exc.code in (404, 408, 429) or 500 <= exc.code < 600:
            raise _Pending(reason) from None
        raise RuntimeError(reason) from None
    if response.status != 200:
        response.close()
        raise RuntimeError(f"Unexpected response for {label}")
    return response


def _wheel_urls(expected, deadline):
    req = Request(INDEX, headers={"Accept": "application/vnd.pypi.simple.v1+json"})
    with _read(req, "PyPI index", deadline) as response:
        index = json.load(response)
    if index["name"] != "tmd-grammers" or not isinstance(index["files"], list):
        raise RuntimeError("Invalid PyPI index")
    urls = {}
    for entry in index["files"]:
        name = entry["filename"]
        if name not in expected:
            continue
        if name in urls or entry["yanked"] is not False:
            raise RuntimeError(f"Duplicate or withdrawn wheel: {name}")
        if entry["hashes"]["sha256"] != expected[name]:
            raise RuntimeError(f"PyPI metadata differs from the tested wheel: {name}")
        url = urlsplit(entry["url"])
        if (
            url.scheme != "https"
            or url.netloc != "files.pythonhosted.org"
            or url.path.rsplit("/", 1)[-1] != name
            or url.query
            or url.fragment
        ):
            raise RuntimeError(f"Unexpected distribution URL for {name}")
        urls[name] = url.geturl()
    missing = expected.keys() - urls.keys()
    if missing:
        raise _Pending("Missing from PyPI: " + ", ".join(sorted(missing)))
    return urls


def _verify_file(name, url, digest, deadline):
    received = hashlib.sha256()
    with _read(url, name, deadline) as response:
        while chunk := response.read(256 * 1024):
            if time.monotonic() >= deadline:
                raise _Pending(f"Time limit reached while downloading {name}")
            received.update(chunk)
        # HTTPResponse.read(size) can return EOF with declared bytes still missing.
        if getattr(response, "length", None):
            raise _Pending(f"Incomplete download of {name}")
    if received.hexdigest() != digest:
        raise RuntimeError(f"Downloaded bytes differ from the tested wheel: {name}")
    print("Verified on PyPI:", name, digest, flush=True)


def verify_published(names, manifest):
    """Compare PyPI with the five SHA-256 lines supplied by the pre-upload check."""
    expected = {}
    for line in manifest.splitlines():
        digest, _, name = line.partition("  ")
        if name not in names or name in expected or not re.fullmatch("[0-9a-f]{64}", digest):
            raise RuntimeError("Invalid wheel checksum from the upload job")
        expected[name] = digest
    if len(expected) != 5 or expected.keys() != set(names):
        raise RuntimeError("Expected all five tested wheel checksums")

    deadline = time.monotonic() + 200
    verified = set()
    for delay in (2, 4, 8, 16, 32, 60, 0):
        label = "PyPI index"
        try:
            urls = _wheel_urls(expected, deadline)
            for label, url in urls.items():
                if label not in verified:
                    _verify_file(label, url, expected[label], deadline)
                    verified.add(label)
            return
        except _Pending as exc:
            reason = str(exc)
        except (URLError, OSError, HTTPException) as exc:
            reason = f"{label} unavailable ({type(exc).__name__})"
        except (ValueError, KeyError, TypeError):
            raise RuntimeError("Malformed PyPI index") from None
        if not delay or time.monotonic() + delay >= deadline:
            raise RuntimeError(f"PyPI verification failed: {reason}")
        print(f"{reason}. Retrying in {delay}s", flush=True)
        time.sleep(delay)
