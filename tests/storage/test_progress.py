"""Progress reports, and stopping transfers that are running."""
import threading
import time

import pytest

from bssir.storage import (
    Fallback,
    HttpStorage,
    LocalStorage,
    Progress,
    UnavailableError,
)

from .helpers import pull, push
from .test_http import server  # noqa: F401

MB = 1024 * 1024


class SlowStorage(LocalStorage):
    """Sends each file in ten parts, with a pause after each one."""

    pause = 0.05
    fail_at = None

    def _download(self, key, path, report):
        size = (self.root / key).stat().st_size
        with path.open("wb") as file:
            for part in range(10):
                if part == self.fail_at:
                    raise UnavailableError("stopped halfway")
                file.write(b"x" * (size // 10))
                report(size // 10 * (part + 1))
                time.sleep(self.pause)


@pytest.fixture
def source(tmp_path):
    folder = tmp_path / "source"
    folder.mkdir()
    for number, size in enumerate([1000, 2000, 3000]):
        (folder / f"{number}.bin").write_bytes(b"x" * size)
    return folder


@pytest.fixture
def target(tmp_path):
    (tmp_path / "target").mkdir()
    return tmp_path / "target"


def check(reports, sizes):
    """The rules that every complete transfer must follow."""
    assert {report.files_total for report in reports} == {len(sizes)}
    assert {report.bytes_total for report in reports} == {sum(sizes.values())}
    finished = [report for report in reports if report.finished]
    assert sorted(report.finished for report in finished) == sorted(sizes)
    assert [report.files_done for report in finished] == [*range(1, len(sizes) + 1)]
    assert reports[-1].bytes_done == sum(sizes.values())
    assert all(0 <= report.bytes_done <= report.bytes_total for report in reports)


@pytest.mark.parametrize("action", ["push", "pull"])
def test_folders(source, target, action):
    reports = []
    if action == "push":
        push(LocalStorage(target), source, on_progress=reports.append)
    else:
        pull(LocalStorage(source), target, on_progress=reports.append)
    check(reports, {"0.bin": 1000, "1.bin": 2000, "2.bin": 3000})


def test_only_files_that_are_transferred_are_counted(source, target):
    storage = LocalStorage(source)
    pull(storage, target, ["0.bin"])
    reports = []
    pull(storage, target, on_progress=reports.append, dry_run=True)
    assert reports == []
    pull(storage, target, on_progress=reports.append)
    check(reports, {"1.bin": 2000, "2.bin": 3000})
    reports.clear()
    pull(storage, target, on_progress=reports.append)
    assert reports == []


def test_single_file(source, target):
    storage, reports = LocalStorage(target), []
    push(storage, source, ["0.bin"], on_progress=reports.append)
    assert reports[-1] == Progress(1, 1, 1000, 1000, finished="0.bin")


def test_reports_during_a_file_come_from_the_calling_thread(source, target):
    reports, threads = [], set()

    def on_progress(progress):
        reports.append(progress)
        threads.add(threading.current_thread())

    pull(SlowStorage(source), target, on_progress=on_progress)
    check(reports, {"0.bin": 1000, "1.bin": 2000, "2.bin": 3000})
    between = [report.bytes_done for report in reports if not report.finished]
    assert between and 0 < between[0] < 6000
    assert threads == {threading.current_thread()}


def test_bytes_start_again_when_another_storage_starts_again(source, target):
    first, second = SlowStorage(source), SlowStorage(source)
    first.fail_at = 9
    reports = []
    pull(Fallback([first, second]), target, ["2.bin"], on_progress=reports.append)
    check(reports, {"2.bin": 3000})
    done = [report.bytes_done for report in reports]
    assert done != sorted(done)


def test_error_in_on_progress_stops_everything_quickly(source, target):
    (source / "2.bin").write_bytes(b"x" * 10_000)
    storage = SlowStorage(source)
    storage.pause = 1

    def cancel(progress):
        raise KeyboardInterrupt

    start = time.monotonic()
    with pytest.raises(KeyboardInterrupt):
        pull(storage, target, on_progress=cancel)
    assert time.monotonic() - start < 4  # each file needs 10 seconds
    assert list(target.iterdir()) == []


def test_failed_file_stops_the_others_quickly(source, target):
    class OneFails(SlowStorage):
        def _download(self, key, path, report):
            if key == "0.bin":
                raise UnavailableError("no connection")
            super()._download(key, path, report)

    storage = OneFails(source)
    storage.pause = 1
    start = time.monotonic()
    with pytest.raises(UnavailableError, match="no connection"):
        pull(storage, target)
    assert time.monotonic() - start < 4
    assert list(target.iterdir()) == []


def test_http_starts_again_after_a_failed_attempt(server, tmp_path):  # noqa: F811
    size = 300 * 1024  # more than one part
    server.files = {"a": b"x" * size}
    server.failures = ["cut", "cut"]
    reports = []
    storage = HttpStorage(server.url, retry_delay=0)
    storage._download("a", tmp_path / "a", reports.append)
    part = 128 * 1024
    # A cut-off rest may be reported or not, depending on the version of urllib3
    assert reports.count(part) == 3
    assert reports[-1] == size


class TestS3:
    @pytest.fixture
    def storage(self, tmp_path):
        pytest.importorskip("boto3")
        moto_server = pytest.importorskip("moto.server")
        from bssir.storage import S3Storage

        s3_server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0)
        s3_server.start()
        host, port = s3_server.get_host_and_port()
        storage = S3Storage(
            "progress",
            access_key="key",
            secret_key="secret",
            endpoint=f"http://{host}:{port}",
            region="us-east-1",
        )
        storage._client.create_bucket(Bucket="progress")
        yield storage
        s3_server.stop()

    @pytest.fixture
    def files(self, tmp_path):
        folder = tmp_path / "files"
        folder.mkdir()
        (folder / "small").write_bytes(b"x" * 1000)
        (folder / "large").write_bytes(b"x" * 20 * MB)
        return folder

    def test_s3(self, storage, files, target, monkeypatch):
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        sizes = {"small": 1000, "large": 20 * MB}
        for action, folder in ((push, files), (pull, target)):
            reports = []
            action(storage, folder, on_progress=reports.append)
            check(reports, sizes)

        for key, size in sizes.items():  # exact, before any correction
            counts = []
            storage._download(key, target / key, counts.append)
            assert max(counts) == counts[-1] == size
            counts = []
            storage._upload(
                files / key, key, storage.stat(key), counts.append
            )
            assert max(counts) == counts[-1] == size

        def stop(size):
            raise RuntimeError("stop")

        with pytest.raises(RuntimeError, match="stop"):
            storage._download("large", target / "x", stop)
        with pytest.raises(Exception, match="stop"):
            storage._upload(files / "large", "new", storage.stat("large"), stop)
        assert storage.stat("new") is None
