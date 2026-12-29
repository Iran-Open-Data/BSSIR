"""Version 1 JSON documents for standalone artifact observations."""

import json

from ._api import Artifact
from ._collection import FileCollection
from ._file import File


def dumps(item: Artifact) -> str:
    """Encode an observation as a self-describing JSON document."""
    if isinstance(item, File):
        kind = "file"
    elif isinstance(item, FileCollection):
        kind = "collection"
    else:
        raise TypeError("Expected a File or FileCollection")
    document = {"version": 1, "type": kind, **item.to_dict()}
    return json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False)


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key!r}")
        result[key] = value
    return result


def loads(text: str) -> Artifact:
    """Validate a standalone JSON document without accessing the original data."""
    document = json.loads(text, object_pairs_hook=_unique_keys)
    if not isinstance(document, dict):
        raise ValueError("Expected a JSON object")  # noqa: TRY004 - invalid document
    version = document.pop("version", None)
    if type(version) is not int or version != 1:
        raise ValueError(f"Unsupported artifact version: {version!r}")
    kind = document.pop("type", None)
    if kind == "file":
        return File.from_dict(document)
    if kind == "collection":
        return FileCollection.from_dict(document)
    raise ValueError(f"Unsupported artifact type: {kind!r}")
