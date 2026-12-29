"""Upload the files of a library to its mirrors."""
from __future__ import annotations

import logging
from collections.abc import Iterable

from . import library_files
from .library_files import FolderName
from .metadata_reader import Defaults, Metadata
from .storage import TransferReport

_logger = logging.getLogger(__name__)


class Maintainer:
    """Uploads local files to one mirror, with the key in 'tokens.toml'.

    Files that are already the same on the mirror are not uploaded again, and
    those that are different are replaced. Every file is checked after its upload.
    An error stops the upload, which can then simply be repeated.

    All methods take ``dry_run=True`` to only report what would be uploaded, and
    return a `TransferReport`.

    Parameters
    ----------
    lib_defaults : Defaults
        The default configuration object.
    lib_metadata : Metadata
        The metadata object.
    mirror_name : str, optional
        The name of the mirror to use. If None, the default mirror is used.

    Raises
    ------
    FileNotFoundError
        If 'tokens.toml' is not in the current directory.
    KeyError
        If 'tokens.toml' has no key for the mirror.
    """

    def __init__(
        self,
        lib_defaults: Defaults,
        lib_metadata: Metadata,
        mirror_name: str | None = None,
    ) -> None:
        self.lib_defaults = lib_defaults
        self.lib_metadata = lib_metadata
        self.remote = library_files.connect(lib_defaults, mirror_name)

    def upload_raw_files(
        self, years: list[int] | None = None, *, dry_run: bool = False
    ) -> TransferReport:
        """Upload the original files of some years, or of all years.

        Files that are listed in the metadata but not on this computer are left
        out, with a warning.
        """
        raw_files = self.lib_metadata.raw_files
        keys = [
            f"{year}/{file_info['name']}"
            for year in years or raw_files
            for file_info in raw_files.get(year, {}).get("files", [])
        ]
        local = library_files.get_local(self.lib_defaults, "original")
        missing = [key for key in keys if not local.exists(key)]
        if missing:
            _logger.warning("Not on this computer: %s", ", ".join(missing))
        return self._upload("original", set(keys) - set(missing), dry_run)

    def upload_cleaned_files(
        self,
        years: list[int] | None = None,
        table_names: list[str] | None = None,
        *,
        dry_run: bool = False,
    ) -> TransferReport:
        """Upload the cleaned tables on this computer.

        Without `years` or `table_names`, those of all years or tables.
        """
        keys = []
        for key in library_files.get_local(self.lib_defaults, "cleaned").list():
            year, _, table_name = key.removesuffix(".parquet").partition("_")
            if (
                key.endswith(".parquet")
                and year.isdecimal()
                and (not years or int(year) in years)
                and (not table_names or table_name in table_names)
            ):
                keys.append(key)
        return self._upload("cleaned", keys, dry_run)

    def upload_external_files(self, *, dry_run: bool = False) -> TransferReport:
        """Upload all external tables, without the files they were made from."""
        local = library_files.get_local(self.lib_defaults, "external")
        keys = [key for key in local.list() if "/" not in key]
        return self._upload("external", keys, dry_run)

    def _upload(
        self, folder: FolderName, keys: Iterable[str], dry_run: bool
    ) -> TransferReport:
        report = library_files.upload(
            self.lib_defaults, folder, keys, self.remote, dry_run=dry_run
        )
        _logger.info(
            "%s %s files to %s: %d, already there: %d",
            "Would upload" if dry_run else "Uploaded",
            folder,
            self.remote.name,
            len(report.transferred),
            len(report.unchanged),
        )
        return report
