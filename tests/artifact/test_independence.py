"""Exercise the copied package with only the Python standard library available."""

import shutil
import subprocess
import sys
from pathlib import Path

import bssir.artifact

SMOKE_TEST = """
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
import independent_artifact as artifact

data = Path("data")
data.mkdir()
path = data / "غذا.csv"
path.write_bytes(b"hello")
file = artifact.inspect(path)
assert file.verify(path)
tree = artifact.inspect(data)
assert tree.select("**/*.csv")[path.name] == file
artifact.save(tree, "snapshot.json")
path.write_bytes(b"goodbye")
assert not file.verify(path)
diff = artifact.load("snapshot.json").compare(artifact.inspect(data))
assert diff.modified == {path.name}
path.unlink()
assert artifact.loads(artifact.dumps(tree)) == tree
assert "bssir" not in sys.modules
"""


def test_standalone_package(tmp_path):
    shutil.copytree(
        Path(bssir.artifact.__file__).parent,
        tmp_path / "independent_artifact",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    script = tmp_path / "smoke.py"
    script.write_text(SMOKE_TEST, encoding="utf-8")
    subprocess.run(
        [sys.executable, "-I", "-S", "-B", str(script)], cwd=tmp_path, check=True
    )
