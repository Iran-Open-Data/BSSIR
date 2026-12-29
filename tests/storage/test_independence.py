"""The package must stay easy to move out of BSSIR."""
import shutil
import subprocess
import sys
from pathlib import Path

import bssir.storage


def test_package_works_without_bssir(tmp_path):
    shutil.copytree(Path(bssir.storage.__file__).parent, tmp_path / "extracted")
    code = (
        f"import sys; sys.path.insert(0, {str(tmp_path)!r}); import extracted; "
        "heavy = {'bssir', 'pandas', 'yaml', 'pydantic', 'boto3'} & set(sys.modules); "
        "assert not heavy, heavy"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True, cwd=tmp_path)
