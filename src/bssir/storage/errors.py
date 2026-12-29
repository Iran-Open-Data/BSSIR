"""Errors raised by the storage package."""


class StorageError(Exception):
    """Base class of every error raised by this package."""


class NotFoundError(StorageError, FileNotFoundError):
    """The storage works, but it does not hold the requested file."""


class UnavailableError(StorageError):
    """The storage cannot be reached, so nothing is known about its files."""


class IntegrityError(StorageError):
    """A transferred file is not the file that was expected."""


class ConflictError(StorageError, FileExistsError):
    """The destination already holds a different file under the same key."""


class UnsupportedError(StorageError):
    """This kind of storage cannot perform the requested action."""


class AccessDeniedError(StorageError, PermissionError):
    """The storage refused access. The file may or may not exist."""
