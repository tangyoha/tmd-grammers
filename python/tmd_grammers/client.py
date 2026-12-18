"""Shared result types and the packaged IPC v2 worker."""
import os
import re
from dataclasses import dataclass
from pathlib import Path

_EXECUTABLE = Path(__file__).resolve().parent / "_bin" / (
    "tdl-rust.exe" if os.name == "nt" else "tdl-rust"
)


class DownloadError(Exception):
    """A bounded machine-readable error, without credentials or request contents."""


class DownloadCancelled(DownloadError):
    """A requested stop has been acknowledged after draining disk writes."""


@dataclass(frozen=True)
class DownloadResult:
    path: Path
    size: int
    sha256: str
    skipped: bool
    reused_bytes: int


def _error(event):
    code = event.get("error")
    return code if isinstance(code, str) and re.fullmatch("[a-z_0-9]{1,64}", code) else "protocol"
