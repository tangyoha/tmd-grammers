"""Telegram account and downloads via a private IPC v2 worker."""
from .client import (
    DownloadCancelled,
    DownloadError,
    DownloadResult,
)

from .user import UserClient
from .journal import Journal
from .protocol import UserError, SendUnknown

__all__ = [
    "Journal",
    "DownloadCancelled",
    "DownloadError",
    "DownloadResult",
    "UserClient",
    "UserError",
    "SendUnknown",
]
