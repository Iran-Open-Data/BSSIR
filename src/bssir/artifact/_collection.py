"""File observations grouped by logical path."""

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from os import PathLike
from pathlib import Path
from types import MappingProxyType
from typing import Self

from ._file import File
from ._fingerprint import Fingerprint, _validate_path, fingerprint_manifest
from ._patterns import matcher
from ._scan import observe_directory


def _directories(files: Mapping[str, object]) -> set[str]:
    """Validate the tree and collect distinct parent paths, excluding the root."""
    directories = set()
    for path in files:
        _validate_path(path)
        parent = path.rpartition("/")[0]
        while parent and parent not in directories:
            if parent in files:
                raise ValueError(f"{parent!r} cannot be both a file and a directory")
            directories.add(parent)
            parent = parent.rpartition("/")[0]
    return directories


@dataclass(frozen=True, slots=True, eq=False, init=False)
class FileCollection(Mapping[str, File]):
    """Immutable mapping from relative POSIX paths to observed files.

    Iteration follows sorted path order. Mapping equality includes timestamps.
    """

    _files: Mapping[str, File]
    _size: int
    _directory_count: int
    _fingerprint: Fingerprint | None

    def __init__(self, files: Mapping[str, File]) -> None:
        directory_count = len(_directories(files))
        size = 0
        for path, file in files.items():
            if not isinstance(file, File):
                raise TypeError(f"Expected a File for {path!r}")
            size += file.size
        frozen = MappingProxyType(dict(sorted(files.items())))
        object.__setattr__(self, "_files", frozen)
        object.__setattr__(self, "_size", size)
        object.__setattr__(self, "_directory_count", directory_count)
        object.__setattr__(self, "_fingerprint", None)

    def to_dict(self) -> dict[str, object]:
        """Return the manifest fingerprint and embedded file observations."""
        return {
            "fingerprint": str(self.fingerprint),
            "files": {key: file.to_dict() for key, file in self.items()},
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> Self:
        """Load observations and check their manifest without reading local files."""
        if not isinstance(data, Mapping) or data.keys() != {"fingerprint", "files"}:
            raise ValueError("Expected exactly fingerprint and files")
        files, fingerprint = data["files"], data["fingerprint"]
        if not isinstance(files, Mapping) or not isinstance(fingerprint, str):
            raise ValueError(  # noqa: TRY004 - invalid observation data
                "Expected a file mapping and a string fingerprint"
            )
        expected = Fingerprint.parse(fingerprint)
        collection = cls({key: File.from_dict(item) for key, item in files.items()})
        if collection.fingerprint != expected:
            raise ValueError("Collection fingerprint does not match the file manifest")
        return collection

    @classmethod
    def from_paths(cls, paths: Mapping[str, str | PathLike[str]]) -> Self:
        """Observe local files under logical names independent of their locations."""
        _directories(paths)
        return cls({key: File.from_path(path) for key, path in paths.items()})

    @classmethod
    def from_directory(
        cls,
        path: str | PathLike[str],
        *,
        include: str | Iterable[str] | None = None,
        exclude: str | Iterable[str] | None = None,
    ) -> Self:
        """Observe files matching scan_directory rules. Empty directories are omitted.

        Keep the tree stable during collection. A second scan checks selected
        paths and metadata, but cannot guarantee an atomic snapshot.
        """
        return cls(observe_directory(Path(path), matcher(include, exclude)))

    def select(self, *patterns: str) -> Self:
        """Keep paths matching any glob. No patterns select no files."""
        keep = matcher(include=patterns)
        return type(self)({key: file for key, file in self.items() if keep(key)})

    def exclude(self, *patterns: str) -> Self:
        """Drop paths matching any glob, preserving all remaining keys."""
        keep = matcher(exclude=patterns)
        return type(self)({key: file for key, file in self.items() if keep(key)})

    def subtree(self, path: str) -> Self:
        """Remove a literal directory prefix from its files. Missing trees raise KeyError."""
        _validate_path(path)
        prefix = path + "/"
        files = {
            key.removeprefix(prefix): file
            for key, file in self.items()
            if key.startswith(prefix)
        }
        if not files:
            raise KeyError(path)
        return type(self)(files)

    def __getitem__(self, key: str) -> File:
        return self._files[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._files)

    def __len__(self) -> int:
        return len(self._files)

    def __repr__(self) -> str:
        return f"FileCollection(files={len(self)}, size={self.size})"

    @property
    def size(self) -> int:
        """Total bytes across all entries."""
        return self._size

    @property
    def directory_count(self) -> int:
        return self._directory_count

    @property
    def fingerprint(self) -> Fingerprint:
        """Identify logical paths and content without reading files again."""
        result = self._fingerprint
        if result is None:
            result = fingerprint_manifest(
                {path: file.fingerprint for path, file in self._files.items()}
            )
            object.__setattr__(self, "_fingerprint", result)
        return result

    def same_content_as(self, other: Self) -> bool:
        """Compare paths and file contents, ignoring modification times."""
        return self.keys() == other.keys() and all(
            file.same_content_as(other[path]) for path, file in self._files.items()
        )

    def compare(self, other: Self) -> "CollectionDiff":
        """Describe changes from this observation to the other without reading files."""
        return CollectionDiff(self, other)


@dataclass(frozen=True, slots=True)
class CollectionDiff:
    """Partition all paths into five disjoint sets. Content changes take priority."""

    before: FileCollection
    after: FileCollection
    added: frozenset[str] = field(init=False)
    removed: frozenset[str] = field(init=False)
    modified: frozenset[str] = field(init=False)
    metadata_changed: frozenset[str] = field(init=False)
    unchanged: frozenset[str] = field(init=False)

    def __post_init__(self) -> None:
        modified = set()
        metadata_changed = set()
        unchanged = set()
        for key in self.before.keys() & self.after.keys():
            old, new = self.before[key], self.after[key]
            if not old.same_content_as(new):
                modified.add(key)
            elif old.modified_ns != new.modified_ns:
                metadata_changed.add(key)
            else:
                unchanged.add(key)

        object.__setattr__(
            self, "added", frozenset(self.after.keys() - self.before.keys())
        )
        object.__setattr__(
            self, "removed", frozenset(self.before.keys() - self.after.keys())
        )
        object.__setattr__(self, "modified", frozenset(modified))
        object.__setattr__(self, "metadata_changed", frozenset(metadata_changed))
        object.__setattr__(self, "unchanged", frozenset(unchanged))

    def __repr__(self) -> str:
        return (
            f"CollectionDiff(added={len(self.added)}, removed={len(self.removed)}, "
            f"modified={len(self.modified)}, metadata_changed={len(self.metadata_changed)}, "
            f"unchanged={len(self.unchanged)})"
        )

    @property
    def content_changed(self) -> bool:
        """Whether any path was added, removed or changed in content."""
        return bool(self.added or self.removed or self.modified)

    @property
    def has_changes(self) -> bool:
        """Include changes to modification times alone."""
        return self.content_changed or bool(self.metadata_changed)
