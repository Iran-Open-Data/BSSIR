"""Read-only storage behind a web address, such as a public S3 bucket."""
from __future__ import annotations

import time
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, NoReturn, TypeVar
from urllib.parse import quote, urlsplit

import requests
import urllib3

from .base import Storage
from .errors import (
    AccessDeniedError,
    NotFoundError,
    StorageError,
    UnavailableError,
    UnsupportedError,
)
from .files import FileInfo, info_from_s3, write_chunks
from .progress import Report

_CHUNK_SIZE = 128 * 1024  # small, so that slow downloads still show progress
_TIMEOUT = (10, 30)  # seconds to connect, and to wait for more data
_CONNECTION_ERRORS = (requests.RequestException, urllib3.exceptions.HTTPError)
_T = TypeVar("_T")
_Sessions = list[requests.Session]  # inside HttpStorage, "list" is a method


class _TemporaryError(Exception):
    """A failure that may disappear when the request is repeated."""


class _Session(requests.Session):
    """Sends no user name or password, also not from a netrc file."""

    def __init__(self) -> None:
        super().__init__()
        self.auth = lambda request: request
        # Compressed answers would not have the size and hash of the file
        self.headers["Accept-Encoding"] = "identity"

    def rebuild_auth(self, prepared_request: Any, response: Any) -> None:
        """Do not look for a password after a redirect either."""


class HttpStorage(Storage):
    """Files that anyone can download from ``{url}/{key}``.

    Web addresses cannot list their files, so give keys when you pull from
    one or compare with it.

    Parameters
    ----------
    url : str
        Address of the folder that holds the files.
    name : str, optional
        Name used in messages. The address is used by default.
    forbidden_is_missing : bool, default False
        How to understand the answer "403 Forbidden". S3 buckets that do not
        allow listing give it for files that do not exist, but it can also mean
        that access is blocked. By default it raises `AccessDeniedError`. Pass
        True for such a bucket to have these files reported as missing.
    attempts : int, default 3
        How many times to try when the connection or the server fails.
    retry_delay : float, default 1.0
        Seconds before the second attempt. It doubles after each attempt.
    """

    writable = False

    def __init__(
        self,
        url: str,
        name: str | None = None,
        *,
        forbidden_is_missing: bool = False,
        attempts: int = 3,
        retry_delay: float = 1.0,
    ) -> None:
        if not url.lower().startswith(("http://", "https://")):
            raise ValueError(f"Not a web address: {url!r}")
        if "@" in urlsplit(url).netloc:
            raise ValueError("The address must not contain a user name or password")
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        super().__init__(name or url)
        self.url = url.rstrip("/")
        self.forbidden_is_missing = forbidden_is_missing
        self.attempts = attempts
        self.retry_delay = retry_delay
        # Sessions that are not in use, with their open connections
        self._idle: _Sessions = []

    def _stat(self, key: str) -> FileInfo | None:
        try:
            headers = self._head(key)
        except NotFoundError:
            return None
        if "Content-Length" not in headers:
            raise StorageError(f"{self.name!r} does not report the size of {key!r}")
        size = int(headers["Content-Length"])
        sha256 = headers.get("x-amz-meta-sha256")
        # On other servers, an ETag may be anything
        if "x-amz-request-id" not in headers:
            return FileInfo(size, sha256)

        def get_part_size() -> int:
            return int(self._head(key, partNumber=1).get("Content-Length", 0))

        return info_from_s3(
            size,
            headers.get("ETag", ""),
            get_part_size,
            sha256=sha256,
            encryption=headers.get("x-amz-server-side-encryption"),
            customer_key="x-amz-server-side-encryption-customer-algorithm" in headers,
        )

    def _head(self, key: str, **params: int) -> Mapping[str, str]:
        def request() -> Mapping[str, str]:
            with self._request("HEAD", key, params) as response:
                return response.headers

        return self._retry(request)

    def _list(self, prefix: str) -> Iterable[str]:
        raise UnsupportedError(
            f"{self.name!r} is a web address and cannot list its files. Pass keys."
        )

    def _download(self, key: str, path: Path, report: Report) -> None:
        def request() -> None:
            with self._request("GET", key) as response:
                # Not iter_content, which would unpack files stored as gzip
                chunks = response.raw.stream(_CHUNK_SIZE, decode_content=False)
                size = write_chunks(chunks, path, report)
                if size != int(response.headers.get("Content-Length", size)):
                    raise _TemporaryError("the connection closed too early")

        self._retry(request)

    def _upload(
        self, path: Path, key: str, info: FileInfo, report: Report
    ) -> NoReturn:
        raise UnsupportedError(f"{self.name!r} is read-only")

    @contextmanager
    def _request(
        self, method: str, key: str, params: Mapping[str, int] | None = None
    ) -> Generator[requests.Response]:
        # Not safe to share between threads, so each request takes one for itself.
        # They are kept, because opening a connection is slow.
        try:
            session = self._idle.pop()
        except IndexError:
            session = _Session()
        try:
            with session.request(
                method,
                f"{self.url}/{quote(key)}",
                params=params,
                stream=True,
                timeout=_TIMEOUT,
                allow_redirects=True,
            ) as response:
                self._check(response, key, partial=params is not None)
                yield response
        finally:
            self._idle.append(session)

    def _check(self, response: requests.Response, key: str, *, partial: bool) -> None:
        status = response.status_code
        if status == 200 or (status == 206 and partial):
            return
        if status in (404, 410) or (status == 403 and self.forbidden_is_missing):
            raise NotFoundError(f"{key!r} does not exist on {self.name!r}")
        if status in (401, 403):
            raise AccessDeniedError(
                f"{self.name!r} refused access to {key!r} (HTTP {status}). "
                "The file may not exist, or access may be blocked."
            )
        if status in (408, 429) or status >= 500:
            raise _TemporaryError(f"HTTP {status}")
        raise StorageError(f"Unexpected answer from {self.name!r}: HTTP {status}")

    def _retry(self, request: Callable[[], _T]) -> _T:
        for attempt in range(1, self.attempts + 1):
            try:
                return request()
            except requests.exceptions.SSLError as error:
                # Repeating does not help, and skipping the check is not safe
                raise UnavailableError(
                    f"No secure connection to {self.name!r}: {error}"
                ) from error
            except (_TemporaryError, *_CONNECTION_ERRORS) as error:
                if attempt == self.attempts:
                    raise UnavailableError(
                        f"{self.name!r} failed after {attempt} attempts: {error}"
                    ) from error
            time.sleep(self.retry_delay * 2 ** (attempt - 1))
        raise AssertionError("unreachable")
