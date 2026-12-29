"""The files of a library: its local folders, and the mirrors that have copies.

This connects the settings of a library to `bssir.storage`.
"""
from __future__ import annotations

from collections.abc import Iterable
from functools import lru_cache
from io import BytesIO
from pathlib import PurePath
from typing import Literal

import pandas as pd

from .metadata_reader import Defaults
from .storage import (
    Fallback,
    HttpStorage,
    LocalStorage,
    S3Storage,
    Storage,
    TransferReport,
    check_key,
)

FolderName = Literal["original", "cleaned", "external", "maps", "cached"]


def get_local(defaults: Defaults, folder: FolderName) -> LocalStorage:
    """Return one of the local folders named in the settings."""
    key = _folder_key(defaults, folder)
    root = defaults.local_dir if key else getattr(defaults.dir, folder)
    root.mkdir(parents=True, exist_ok=True)
    storage = LocalStorage(root)
    return storage / key if key else storage


def get_remote(defaults: Defaults, source: str | None = None) -> Storage:
    """Return a mirror to download from.

    Without a name, or with "mirror", the default mirror is used, and the others
    if a file cannot be downloaded from it. Private data needs an access key, and
    is only downloaded from one mirror.
    """
    if defaults.private_data:
        return connect(defaults, source)
    default = defaults.get_mirror(source)
    mirrors = [default]
    if source in (None, "mirror"):
        mirrors += [mirror for mirror in defaults.mirrors if mirror != default]
    return _public(tuple((mirror.name, mirror.bucket_address) for mirror in mirrors))


def connect(defaults: Defaults, mirror_name: str | None = None) -> S3Storage:
    """Return a mirror to read and write, with the key in 'tokens.toml'."""
    from .utils.s3 import read_token

    mirror = defaults.get_mirror(mirror_name)
    token = read_token(mirror.name)
    return S3Storage(
        mirror.bucket_name,
        access_key=token["access_key"],
        secret_key=token["secret_key"],
        endpoint=mirror.endpoint,
        region=mirror.region_name,
        public=not defaults.private_data,
        name=mirror.name,
    )


def download(
    defaults: Defaults,
    folder: FolderName,
    keys: Iterable[str],
    source: str | None = None,
) -> None:
    """Get files of one folder from a mirror, replacing those that are different."""
    _require_mirrored(defaults, folder)
    get_local(defaults, folder).pull(
        get_remote(defaults, source), keys, on_conflict="replace"
    )


def upload(
    defaults: Defaults,
    folder: FolderName,
    keys: Iterable[str],
    remote: Storage,
    *,
    dry_run: bool = False,
) -> TransferReport:
    """Send files of one folder to a mirror, replacing those that are different."""
    _require_mirrored(defaults, folder)
    return get_local(defaults, folder).push(
        remote, keys, on_conflict="replace", dry_run=dry_run
    )


def download_table(
    defaults: Defaults,
    folder: FolderName,
    key: str,
    source: str | None = None,
    *,
    save: bool,
) -> pd.DataFrame:
    """Return a table from a mirror, and save its file only if asked to."""
    if save:
        download(defaults, folder, [key], source)
        return pd.read_parquet(get_local(defaults, folder).path(key))
    remote_folder = _require_mirrored(defaults, folder)
    content = (get_remote(defaults, source) / remote_folder).read(key)
    return pd.read_parquet(BytesIO(content))


def _folder_key(defaults: Defaults, folder: FolderName) -> str | None:
    """Return the key of a folder, or None if it is outside the local directory."""
    key = PurePath(getattr(defaults.folder_names, folder)).as_posix()
    try:
        return check_key(key)
    except ValueError:
        return None


def _require_mirrored(defaults: Defaults, folder: FolderName) -> str:
    key = _folder_key(defaults, folder)
    if key is None:
        raise ValueError(
            f"{getattr(defaults.dir, folder)} has no place on the mirrors: a "
            f"folder has the same name there as in the settings, so "
            f"folder_names.{folder} must be a folder inside local_dir."
        )
    return key


@lru_cache
def _public(mirrors: tuple[tuple[str, str], ...]) -> Storage:
    # Kept, because Fallback remembers which mirrors cannot be reached
    storages = [HttpStorage(address, name) for name, address in mirrors]
    return storages[0] if len(storages) == 1 else Fallback(storages)
