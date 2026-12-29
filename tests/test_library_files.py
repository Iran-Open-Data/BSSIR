import sys
from io import BytesIO
from zipfile import ZipFile

import pandas as pd
import pytest
import requests

from bssir import archive_handler, library_files, utils
from bssir.api import API
from bssir.data_engine import TableHandler
from bssir.external_data.external_data_cleaner import ExternalDataCleaner
from bssir.library_files import download, download_table, get_local, get_remote
from bssir.metadata_reader import defaults as base_defaults
from bssir.metadata_reader import metadata
from bssir.storage import (
    Fallback,
    HttpStorage,
    LocalStorage,
    NotFoundError,
    S3Storage,
)

from .storage.test_http import server  # noqa: F401

KEY = "1400_food.parquet"


def make_defaults(tmp_path, **folders):
    """The default settings, but with all folders inside tmp_path."""
    names = base_defaults.folder_names.model_copy(
        update={"cleaned": "LIB/4_cleaned", **folders}
    )
    local_dir = tmp_path / "Data"
    dirs = {name: local_dir / folder for name, folder in names.model_dump().items()}
    return base_defaults.model_copy(
        update={
            "local_dir": local_dir,
            "folder_names": names,
            "dir": base_defaults.dir.model_copy(update=dirs),
        }
    )


@pytest.fixture
def defaults(tmp_path):
    return make_defaults(tmp_path)


@pytest.fixture
def mirror(tmp_path, monkeypatch):
    """A folder in place of the mirrors, which also records what was asked for."""
    (tmp_path / "mirror").mkdir()
    storage = LocalStorage(tmp_path / "mirror")
    storage.sources = []

    def get(defaults, source=None):
        storage.sources.append(source)
        return storage

    monkeypatch.setattr(library_files, "get_remote", get)
    return storage


def save(storage, key, value):
    with storage.create(key) as path:
        pd.DataFrame({"a": [value]}).to_parquet(path)


def value(storage, key):
    return pd.read_parquet(storage.path(key))["a"].tolist()


def handler(defaults, **settings):
    settings = defaults.functions.load_table.model_copy(update=settings)
    return TableHandler(["food"], 1400, defaults, metadata, settings)


class TestFolders:
    def test_folder_in_the_local_directory(self, defaults, tmp_path):
        local = get_local(defaults, "cleaned")
        assert local.root == tmp_path / "Data"
        assert local.path("x") == tmp_path / "Data/LIB/4_cleaned/x"

    def test_folder_written_with_backslashes(self, tmp_path):
        if sys.platform != "win32":
            pytest.skip("not a separator here")
        local = get_local(make_defaults(tmp_path, cleaned="LIB\\new"), "cleaned")
        assert local.prefix == "LIB/new/"

    @pytest.mark.parametrize("outside", ["absolute", "../elsewhere"])
    def test_folder_outside_works_only_locally(self, tmp_path, mirror, outside):
        folder = str(tmp_path / "other disk") if outside == "absolute" else outside
        defaults = make_defaults(tmp_path, cleaned=folder)
        save(get_local(defaults, "cleaned"), KEY, 1)
        assert (tmp_path / "Data" / folder / KEY).is_file()
        assert handler(defaults)["food"]["a"].tolist() == [1]
        with pytest.raises(ValueError, match=r"folder_names\.cleaned"):
            download(defaults, "cleaned", [KEY])
        with pytest.raises(ValueError, match=r"folder_names\.cleaned"):
            download_table(defaults, "cleaned", KEY, save=False)


class TestMirrors:
    @pytest.mark.parametrize("source", [None, "mirror"])
    def test_default_mirror_first_then_the_others(self, defaults, source):
        remote = get_remote(defaults, source)
        assert isinstance(remote, Fallback)
        assert [storage.name for storage in remote.storages] == ["arvan", "amazon"]
        assert remote is get_remote(defaults)  # it remembers failures

    def test_named_mirror_is_the_only_one(self, defaults):
        remote = get_remote(defaults, "amazon")
        assert isinstance(remote, HttpStorage)
        assert remote.url == defaults.get_mirror("amazon").bucket_address

    def test_unknown_mirror(self, defaults):
        with pytest.raises(ValueError, match="not found"):
            get_remote(defaults, "nowhere")

    @pytest.mark.skipif(sys.version_info < (3, 11), reason="needs tomllib")
    def test_private_data_uses_the_key(self, defaults, tmp_path, monkeypatch):
        pytest.importorskip("boto3")
        monkeypatch.chdir(tmp_path)
        (tmp_path / "tokens.toml").write_text(
            '[arvan]\naccess_key = "a"\nsecret_key = "b"\n'
        )
        remote = get_remote(defaults.model_copy(update={"private_data": True}))
        assert isinstance(remote, S3Storage)
        assert remote.bucket == defaults.get_mirror("arvan").bucket_name
        assert not remote.public


class TestCleanedTables:
    def test_missing_table_is_downloaded_and_saved(self, defaults, mirror):
        save(mirror, f"LIB/4_cleaned/{KEY}", 1)
        table = handler(defaults)["food"]
        assert table["a"].tolist() == [1]
        assert table.attrs == {"table_name": "food", "year": 1400}
        assert get_local(defaults, "cleaned").list() == [KEY]

    def test_local_table_needs_no_mirror(self, defaults, mirror):
        save(get_local(defaults, "cleaned"), KEY, 2)
        assert handler(defaults)["food"]["a"].tolist() == [2]
        assert mirror.sources == []

    def test_table_can_be_loaded_without_saving(self, defaults, mirror):
        save(mirror, f"LIB/4_cleaned/{KEY}", 1)
        table = handler(defaults, save_downloaded=False)["food"]
        assert table["a"].tolist() == [1]
        assert get_local(defaults, "cleaned").list() == []

    def test_redownload_replaces_the_local_table(self, defaults, mirror):
        save(mirror, f"LIB/4_cleaned/{KEY}", 1)
        save(get_local(defaults, "cleaned"), KEY, 2)
        assert handler(defaults, redownload=True)["food"]["a"].tolist() == [1]
        assert value(get_local(defaults, "cleaned"), KEY) == [1]

    def test_table_that_is_nowhere(self, defaults, mirror):
        with pytest.raises(NotFoundError):
            handler(defaults)
        with pytest.raises(FileNotFoundError):
            handler(defaults, on_missing="error")

    @pytest.mark.parametrize("saved", [True, False])
    def test_created_table(self, defaults, monkeypatch, saved):
        cleaner = "bssir.data_engine.data_cleaner"
        monkeypatch.setattr(f"{cleaner}.load_raw_table", lambda *a, **k: None)
        monkeypatch.setattr(
            f"{cleaner}.clean_table", lambda *a, **k: pd.DataFrame({"a": [3]})
        )
        table = handler(defaults, recreate=True, save_created=saved)["food"]
        assert table["a"].tolist() == [3]
        assert get_local(defaults, "cleaned").list() == ([KEY] if saved else [])

    def test_several_years_keep_their_order(self, defaults, mirror):
        for year in (1400, 1401, 1402):
            save(mirror, f"LIB/4_cleaned/{year}_food.parquet", year)
        save(get_local(defaults, "cleaned"), "1401_food.parquet", 0)
        settings = defaults.functions.load_table
        table = API(defaults, metadata)._load_cleaned_table(
            "food", [1402, 1401, 1400], settings
        )
        assert table["a"].tolist() == [1402, 0, 1400]
        assert len(mirror.sources) == 1  # both missing years at once

    def test_setup_replaces_only_different_tables(
        self, defaults, mirror, monkeypatch
    ):
        api = API(defaults, metadata)
        pairs = [("food", 1400), ("cloth", 1400)]
        monkeypatch.setattr(api.utils, "create_table_year_pairs", lambda *a: pairs)
        for table, _ in pairs:
            save(mirror, f"LIB/4_cleaned/1400_{table}.parquet", 1)
        local = get_local(defaults, "cleaned")
        save(local, KEY, 2)
        api.utils.download_cleaned_tables([1400], source="amazon")
        assert mirror.sources == ["amazon"]
        assert value(local, KEY) == value(local, "1400_cloth.parquet") == [1]


class TestExternalTables:
    NAME = "sci.gini.annual"

    def load(self, defaults, name=NAME, **settings):
        return ExternalDataCleaner(name, defaults, **settings).read_table()

    @pytest.fixture
    def website(self, monkeypatch):
        """Gives the answers of the official websites, and records the addresses."""
        addresses = []

        def fake_download(url, path):
            addresses.append(url)
            pd.DataFrame({"a": [5]}).to_excel(path, header=False, index=False)

        monkeypatch.setattr("bssir.utils.download", fake_download)
        monkeypatch.setattr(
            "bssir.external_data.cleaning_scripts.sci_gini_annual",
            lambda table: table.set_axis(["a"], axis="columns"),
            raising=False,
        )
        return addresses

    @pytest.mark.parametrize("saved", [True, False])
    def test_missing_table_is_downloaded(self, defaults, mirror, saved):
        save(mirror, f"External_Data/{self.NAME}.parquet", 1)
        table = self.load(defaults, save_downloaded=saved, source="amazon")
        assert table["a"].tolist() == [1]
        assert mirror.sources == ["amazon"]
        saved_files = get_local(defaults, "external").list()
        assert saved_files == ([f"{self.NAME}.parquet"] if saved else [])

    def test_alias_uses_the_same_mirror(self, defaults, mirror):
        save(mirror, f"External_Data/{self.NAME}.parquet", 1)
        assert self.load(defaults, "gini", source="amazon")["a"].tolist() == [1]
        assert mirror.sources == ["amazon"]

    def test_local_table_needs_no_mirror(self, defaults, mirror):
        save(get_local(defaults, "external"), f"{self.NAME}.parquet", 2)
        assert self.load(defaults)["a"].tolist() == [2]
        assert mirror.sources == []

    def test_table_made_from_the_original_file(self, defaults, mirror, website):
        assert self.load(defaults, recreate=True)["a"].tolist() == [5]
        assert get_local(defaults, "external").list() == [
            f"_raw/{self.NAME}.xlsx",
            f"{self.NAME}.parquet",
        ]
        self.load(defaults, recreate=True)
        assert len(website) == 1  # the original file is kept
        self.load(defaults, recreate=True, redownload=True)
        assert len(website) == 2
        assert mirror.sources == []

    def test_failed_download_keeps_the_original_file(
        self, defaults, website, monkeypatch
    ):
        self.load(defaults, form="original")

        def broken(url, path):
            path.write_text("half")
            raise ConnectionError

        monkeypatch.setattr("bssir.utils.download", broken)
        with pytest.raises(ConnectionError):
            self.load(defaults, form="original", redownload=True)
        assert self.load(defaults, form="original").iloc[0, 0] == 5
        assert get_local(defaults, "external").list() == [f"_raw/{self.NAME}.xlsx"]


class TestOriginalFiles:
    @pytest.fixture
    def lib_metadata(self, server):  # noqa: F811
        """Two years with a link, and one without."""
        server.files = {"a": b"site a", "b": b"site b"}
        links = {1400: {"original": f"{server.url}/a"}, 1401: {}}
        links[1402] = {"original": f"{server.url}/b"}

        class Files:
            raw_files = {
                year: {"files": [{"name": "data.rar", **link}]}
                for year, link in links.items()
            }

        return Files

    def download(self, defaults, lib_metadata, source, *, replace=False):
        archive_handler.download(
            [1400, 1401, 1402],
            lib_metadata=lib_metadata,
            lib_defaults=defaults,
            replace=replace,
            source=source,
        )
        local = get_local(defaults, "original")
        return {key: local.read(key).decode() for key in local.list()}

    def test_from_the_official_website(self, defaults, lib_metadata, mirror):
        assert self.download(defaults, lib_metadata, "original") == {
            "1400/data.rar": "site a",
            "1402/data.rar": "site b",
        }
        assert mirror.sources == []

    @pytest.mark.parametrize("replace", [True, False])
    @pytest.mark.parametrize("source", ["original", "amazon"])
    def test_existing_files(self, defaults, lib_metadata, mirror, source, replace):
        for year in (1400, 1401, 1402):
            mirror.write(f"1_original/{year}/data.rar", b"mirror")
        get_local(defaults, "original").write("1400/data.rar", b"mine")
        files = self.download(defaults, lib_metadata, source, replace=replace)
        new = "site a" if source == "original" else "mirror"
        assert files["1400/data.rar"] == (new if replace else "mine")
        assert ("1401/data.rar" in files) == (source == "amazon")

    def test_private_data_always_comes_from_a_mirror(
        self, defaults, lib_metadata, mirror
    ):
        for year in (1400, 1401, 1402):
            mirror.write(f"1_original/{year}/data.rar", b"private")
        private = defaults.model_copy(update={"private_data": True})
        files = self.download(private, lib_metadata, "original")
        assert files == dict.fromkeys(
            ["1400/data.rar", "1401/data.rar", "1402/data.rar"], "private"
        )

    def test_failed_download_keeps_the_old_file(
        self, defaults, lib_metadata, server  # noqa: F811
    ):
        get_local(defaults, "original").write("1400/data.rar", b"mine")
        server.failures = ["cut"]
        with pytest.raises(requests.exceptions.RequestException):
            self.download(defaults, lib_metadata, "original", replace=True)
        local = get_local(defaults, "original")
        assert local.read("1400/data.rar") == b"mine"
        assert local.list() == ["1400/data.rar"]


def test_download_reports_a_missing_page(server, tmp_path):  # noqa: F811
    with pytest.raises(requests.exceptions.HTTPError):
        utils.download(f"{server.url}/nothing", tmp_path / "a")


def test_download_7zip(mirror, tmp_path, monkeypatch):
    from bssir.utils import download_utils

    monkeypatch.setattr(download_utils.platform, "system", lambda: "Windows")
    content = BytesIO()
    with ZipFile(content, "w") as zip_file:
        zip_file.writestr("7-Zip/7z.exe", "program")
    size = download_utils.platform.architecture()[0]
    mirror.write(f"7-Zip/Windows-{size}.zip", content.getvalue())
    root = tmp_path / "root"
    monkeypatch.setattr(
        download_utils,
        "defaults",
        base_defaults.model_copy(update={"root_dir": root}),
    )
    download_utils.download_7zip()
    assert (root / "7-Zip/7z.exe").read_text() == "program"
    assert (root / "7-Zip/.gitignore").is_file()
