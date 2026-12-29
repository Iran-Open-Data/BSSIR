"""UTF-8 JSON storage for local artifact observations."""

import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ._api import Artifact
from ._serialization import dumps, loads


def save(item: Artifact, path: str | os.PathLike[str]) -> None:
    """Atomically replace a document. Save outside the tree being observed."""
    content = dumps(item).encode()
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(content)
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def load(path: str | os.PathLike[str]) -> Artifact:
    """Read and validate a versioned UTF-8 JSON document."""
    return loads(Path(path).read_text(encoding="utf-8"))
