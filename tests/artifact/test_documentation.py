import re
import runpy
from io import BytesIO
from pathlib import Path

from bssir import artifact

PACKAGE = Path(artifact.__file__).parent


def test_readme_examples(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    readme = (PACKAGE / "README.md").read_text(encoding="utf-8")
    examples = re.findall(r"```python\n(.*?)```", readme, re.DOTALL)
    assert examples
    script = tmp_path / "examples.py"
    script.write_text("\n".join(examples), encoding="utf-8")
    runpy.run_path(str(script))


def test_published_vectors():
    spec = (PACKAGE / "FORMAT.md").read_text(encoding="utf-8")
    file, tree = map(artifact.loads, re.findall(r"```json\n(.*?)```", spec, re.DOTALL))
    assert file.modified_ns == -1
    assert file.fingerprint == artifact.fingerprint_stream(BytesIO(b"hello"))
    assert tree["a.txt"] == file
    assert tree["sub/b.txt"].fingerprint == artifact.fingerprint_stream(BytesIO(b"abc"))
    assert str(artifact.fingerprint_manifest({})) in spec
