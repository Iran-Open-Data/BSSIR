"""Storage in an S3 bucket, on Amazon or any service that works like it."""
from __future__ import annotations

import os
import threading
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .base import Storage
from .errors import AccessDeniedError, NotFoundError, StorageError, UnavailableError
from .files import FileInfo, info_from_s3
from .progress import Report

_MISSING_CODES = {"404", "NoSuchKey", "NotFound"}


class S3Storage(Storage):
    """Files in an S3 bucket, read and written with an access key.

    To read public files without a key, use `HttpStorage`.

    Parameters
    ----------
    bucket : str
        Name of an existing bucket.
    access_key, secret_key : str
        Credentials. They are never looked up elsewhere on the computer.
    endpoint : str, optional
        Address of the service. Not needed for Amazon.
    region : str, optional
        Region of the bucket.
    public : bool, default False
        Whether anyone may read the files uploaded through this storage.
    name : str, optional
        Name used in messages. The bucket name is used by default.
    attempts : int, default 3
        How many times to try when the connection or the server fails.
    """

    def __init__(
        self,
        bucket: str,
        *,
        access_key: str,
        secret_key: str,
        endpoint: str | None = None,
        region: str | None = None,
        public: bool = False,
        name: str | None = None,
        attempts: int = 3,
    ) -> None:
        try:
            from boto3.s3.transfer import TransferConfig
            from boto3.session import Session
            from botocore.config import Config
            from botocore.session import Session as CoreSession
        except ImportError as error:
            raise ImportError("S3Storage needs boto3: pip install boto3") from error
        if not access_key or not secret_key:
            raise ValueError("access_key and secret_key are required")

        super().__init__(name or bucket)
        self.bucket = bucket
        self.public = public
        # Large files are sent in 4 parts at a time, for each worker
        self._transfer_config = TransferConfig(
            max_concurrency=4, num_download_attempts=attempts
        )
        # Look at neither the variables nor the AWS files of this computer
        unset = (None, None, None, None)
        core = CoreSession(
            session_vars={
                "profile": unset,
                "region": unset,
                "config_file": (None, None, os.devnull, None),
                "credentials_file": (None, None, os.devnull, None),
            }
        )
        self._client: Any = Session(botocore_session=core).client(
            "s3",
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            endpoint_url=endpoint,
            region_name=region,
            config=Config(
                ignore_configured_endpoint_urls=True,  # type: ignore[call-arg]
                connect_timeout=10,
                read_timeout=60,
                retries={"mode": "standard", "total_max_attempts": attempts},
                max_pool_connections=self.workers * 5,
                # Other services may refuse the newer checksums Amazon added
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    def _stat(self, key: str) -> FileInfo | None:
        try:
            with self._errors(key):
                answer = self._client.head_object(Bucket=self.bucket, Key=key)
        except NotFoundError:
            # A missing bucket gives the same answer as a missing file
            with self._errors(key, missing=UnavailableError):
                self._client.head_bucket(Bucket=self.bucket)
            return None

        def get_part_size() -> int:
            with self._errors(key):
                part = self._client.head_object(
                    Bucket=self.bucket, Key=key, PartNumber=1
                )
            return part["ContentLength"]

        return info_from_s3(
            answer["ContentLength"],
            answer["ETag"],
            get_part_size,
            sha256=answer["Metadata"].get("sha256"),
            encryption=answer.get("ServerSideEncryption"),
            customer_key="SSECustomerAlgorithm" in answer,
        )

    def _list(self, prefix: str) -> Iterable[str]:
        pages = self._client.get_paginator("list_objects_v2")
        with self._errors(prefix, missing=UnavailableError):
            for page in pages.paginate(Bucket=self.bucket, Prefix=prefix):
                for item in page.get("Contents", ()):
                    # Some programs mark a folder with an empty file named "folder/"
                    if not item["Key"].endswith("/"):
                        yield item["Key"]

    def _download(self, key: str, path: Path, report: Report) -> None:
        with self._errors(key), path.open("wb") as file:
            self._client.download_fileobj(
                self.bucket,
                key,
                file,
                Callback=_add_up(report),
                Config=self._transfer_config,
            )

    def _upload(
        self, path: Path, key: str, info: FileInfo, report: Report
    ) -> None:
        options: dict[str, Any] = {"Metadata": {"sha256": info.sha256}}
        if self.public:
            options["ACL"] = "public-read"
        with self._errors(key, missing=UnavailableError), path.open("rb") as file:
            self._client.upload_fileobj(
                file,
                self.bucket,
                key,
                ExtraArgs=options,
                Callback=_add_up(report),
                Config=self._transfer_config,
            )

    @contextmanager
    def _errors(
        self, key: str, missing: type[StorageError] = NotFoundError
    ) -> Generator[None]:
        """Turn boto3 errors into the errors of this package."""
        from boto3.exceptions import RetriesExceededError
        from botocore import exceptions
        from s3transfer import exceptions as transfer_exceptions

        try:
            yield
        except exceptions.ClientError as error:
            code = error.response.get("Error", {}).get("Code", "")
            status = error.response["ResponseMetadata"].get("HTTPStatusCode", 0)
            if code == "NoSuchBucket" or (
                code in _MISSING_CODES and missing is UnavailableError
            ):
                raise UnavailableError(
                    f"{self.name!r} has no bucket named {self.bucket!r}"
                ) from error
            if code in _MISSING_CODES:
                raise NotFoundError(
                    f"{key!r} does not exist on {self.name!r}"
                ) from error
            if status in (401, 403):
                raise AccessDeniedError(
                    f"{self.name!r} refused access to {key!r} ({code}). "
                    "Check the keys and their permissions."
                ) from error
            if status in (408, 429) or status >= 500:
                raise UnavailableError(f"{self.name!r} failed: {error}") from error
            raise StorageError(f"{self.name!r}: {error}") from error
        except (
            exceptions.ConnectionError,
            exceptions.HTTPClientError,
            exceptions.IncompleteReadError,
            exceptions.ResponseStreamingError,
            RetriesExceededError,
            transfer_exceptions.RetriesExceededError,
            transfer_exceptions.S3DownloadFailedError,
        ) as error:
            raise UnavailableError(f"{self.name!r} failed: {error}") from error


def _add_up(report: Report) -> Callable[[int], None]:
    """Turn the steps reported by boto3, from several threads, into a total."""
    lock = threading.Lock()
    total = 0

    def add(size: int) -> None:
        nonlocal total
        with lock:
            total += size
            report(total)

    return add
