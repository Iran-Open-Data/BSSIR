"""Uploads, tested against a simulated S3 server on this computer."""
import pytest

pytest.importorskip("boto3")
pytest.importorskip("moto.server")

from bssir import library_files
from bssir.library_files import get_local
from bssir.maintainer import Maintainer
from bssir.storage import HttpStorage, IntegrityError, S3Storage

from .storage.test_s3 import KEYS, admin, connect, endpoint  # noqa: F401
from .test_library_files import defaults  # noqa: F401


class Files:
    def __init__(self):
        years = (1400, 1401, 1402)
        self.raw_files = {year: {"files": [{"name": "data.rar"}]} for year in years}


@pytest.fixture
def remote(connect, monkeypatch):  # noqa: F811
    storage = connect(public=True)
    monkeypatch.setattr(library_files, "connect", lambda *args: storage)
    return storage


@pytest.fixture
def maintainer(defaults, remote):  # noqa: F811
    return Maintainer(defaults, Files())


def fill(defaults, folder, *keys):  # noqa: F811
    for key in keys:
        get_local(defaults, folder).write(key, key.encode())


def test_raw_files(maintainer, defaults, remote, caplog):  # noqa: F811
    fill(defaults, "original", "1400/data.rar", "1401/data.rar", "1401/other")
    maintainer.upload_raw_files([1401, 1402, 1390])
    assert remote.list() == ["1_original/1401/data.rar"]
    assert "1402/data.rar" in caplog.text
    maintainer.upload_raw_files()
    assert len(remote.list()) == 2


def test_cleaned_files(maintainer, defaults, remote):  # noqa: F811
    tables = ["1400_food.parquet", "1400_house_items.parquet", "1401_food.parquet"]
    fill(defaults, "cleaned", *tables, "notes.txt", "1400_food.csv", "old/1.parquet")
    folder = remote / "LIB/4_cleaned"
    maintainer.upload_cleaned_files(years=[1400], table_names=["house_items"])
    assert folder.list() == tables[1:2]
    maintainer.upload_cleaned_files(years=[1400])
    assert folder.list() == tables[:2]
    assert maintainer.upload_cleaned_files().transferred == tables[2:]
    assert folder.list() == tables


def test_external_files_without_their_sources(
    maintainer, defaults, remote  # noqa: F811
):
    fill(defaults, "external", "a.b.parquet", "_raw/a.b.xlsx")
    maintainer.upload_external_files()
    assert remote.list() == ["External_Data/a.b.parquet"]


def test_uploaded_files_are_public(maintainer, defaults, remote, endpoint):  # noqa: F811
    fill(defaults, "external", "a.parquet")
    maintainer.upload_external_files()
    web = HttpStorage(f"{endpoint}/{remote.bucket}")
    assert web.read("External_Data/a.parquet") == b"a.parquet"


def test_changed_file_of_the_same_size_is_replaced(
    maintainer, defaults, remote  # noqa: F811
):
    remote.write("External_Data/a", b"b")
    fill(defaults, "external", "a", "c")
    planned = maintainer.upload_external_files(dry_run=True)
    assert planned.transferred == ["a", "c"]
    assert remote.read("External_Data/a") == b"b"
    assert maintainer.upload_external_files() == planned
    assert remote.read("External_Data/a") == b"a"
    assert maintainer.upload_external_files().unchanged == ["a", "c"]


def test_failed_upload_is_an_error(
    maintainer, defaults, monkeypatch  # noqa: F811
):
    fill(defaults, "external", "a")
    monkeypatch.setattr(S3Storage, "_upload", lambda *args: None)
    with pytest.raises(IntegrityError):
        maintainer.upload_external_files()


@pytest.mark.parametrize("private", [True, False])
def test_connection(defaults, tmp_path, monkeypatch, private):  # noqa: F811
    pytest.importorskip("tomllib")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(FileNotFoundError):
        Maintainer(defaults, Files())
    keys = "\n".join(f'{name} = "{value}"' for name, value in KEYS.items())
    (tmp_path / "tokens.toml").write_text(f"[amazon]\n{keys}\n")
    with pytest.raises(KeyError):
        Maintainer(defaults, Files())
    settings = defaults.model_copy(update={"private_data": private})
    remote = Maintainer(settings, Files(), "amazon").remote
    assert remote.name == "amazon"
    assert remote.public != private
