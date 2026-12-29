"""Case-sensitive globs over complete relative POSIX paths, including dotfiles."""

from collections.abc import Callable, Iterable
from fnmatch import fnmatchcase

from ._fingerprint import _validate_path


def _parts(pattern: str) -> list[str]:
    _validate_path(pattern)
    parts = pattern.split("/")
    if parts[-1] == "**":
        # A trailing ** selects files below the prefix at any depth.
        parts.append("*")
    return parts


def _matches(path: list[str], pattern: list[str]) -> bool:
    # Match the filename separately. Only a complete ** directory component
    # can absorb multiple levels. Retry the last ** one level deeper on mismatch.
    if not fnmatchcase(path[-1], pattern[-1]):
        return False
    i = j = 0
    wildcard = -1
    retry = 0
    while i < len(path) - 1:
        if j < len(pattern) - 1 and pattern[j] == "**":
            wildcard, retry = j, i
            j += 1
        elif j < len(pattern) - 1 and fnmatchcase(path[i], pattern[j]):
            i += 1
            j += 1
        elif wildcard >= 0:
            retry += 1
            i, j = retry, wildcard + 1
        else:
            return False
    return all(part == "**" for part in pattern[j:-1])


def matcher(
    include: str | Iterable[str] | None = None,
    exclude: str | Iterable[str] | None = None,
) -> Callable[[str], bool]:
    """Consume pattern iterables once, including when the collection is empty."""
    if include is None:
        include = "**"
    if exclude is None:
        exclude = ()
    allowed = (
        [_parts(include)] if isinstance(include, str) else list(map(_parts, include))
    )
    blocked = (
        [_parts(exclude)] if isinstance(exclude, str) else list(map(_parts, exclude))
    )

    def selected(key: str) -> bool:
        path = key.split("/")
        return any(_matches(path, pat) for pat in allowed) and not any(
            _matches(path, pat) for pat in blocked
        )

    return selected
