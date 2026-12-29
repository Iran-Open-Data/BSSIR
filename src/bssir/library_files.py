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

from .metadata_reader import Defaults, Mirror
from .storage import Fallback, HttpStorage, LocalStorage, S3Storage, Storage, check_key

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
    default = defaults.get_mirror(source)
    if defaults.private_data:
        return _connect(default)
    mirrors = [default]
    if source in (None, "mirror"):
        mirrors += [mirror for mirror in defaults.mirrors if mirror != default]
    return _public(tuple((mirror.name, mirror.bucket_address) for mirror in mirrors))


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
            f"Cannot download to {getattr(defaults.dir, folder)}: the name of a "
            f"folder on the mirrors is the same as in the settings, so "
            f"folder_names.{folder} must be a folder inside local_dir."
        )
    return key


@lru_cache
def _public(mirrors: tuple[tuple[str, str], ...]) -> Storage:
    # Kept, because Fallback remembers which mirrors cannot be reached
    storages = [HttpStorage(address, name) for name, address in mirrors]
    return storages[0] if len(storages) == 1 else Fallback(storages)


def _connect(mirror: Mirror) -> S3Storage:
    from .utils.s3 import read_token

    token = read_token(mirror.name)
    return S3Storage(
        mirror.bucket_name,
        access_key=token["access_key"],
        secret_key=token["secret_key"],
        endpoint=mirror.endpoint,
        region=mirror.region_name,
        name=mirror.name,
    )
