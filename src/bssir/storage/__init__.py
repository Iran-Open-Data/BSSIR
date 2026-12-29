"""Move files between this computer and places that hold files.

This package is independent: it imports nothing from the rest of BSSIR and
reads no settings, so it can be moved to its own project. See README.md in
this folder for a guide.
"""
from .base import OnConflict, Storage
from .errors import (
    AccessDeniedError,
    ConflictError,
    IntegrityError,
    NotFoundError,
    StorageError,
    UnavailableError,
    UnsupportedError,
)
from .fallback import Fallback
from .files import FileInfo, check_key, describe_file, list_files, replace_when_done
from .http import HttpStorage
from .local import Comparison, LocalStorage, TransferReport
from .progress import OnProgress, Progress
from .s3 import S3Storage

__all__ = [
    "AccessDeniedError",
    "Comparison",
    "ConflictError",
    "Fallback",
    "FileInfo",
    "HttpStorage",
    "IntegrityError",
    "LocalStorage",
    "NotFoundError",
    "OnConflict",
    "OnProgress",
    "Progress",
    "S3Storage",
    "Storage",
    "StorageError",
    "TransferReport",
    "UnavailableError",
    "UnsupportedError",
    "check_key",
    "describe_file",
    "list_files",
    "replace_when_done",
]
