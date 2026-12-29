"""Fallback, tested with folders that fail in different ways."""
import logging

import pytest

from bssir.storage import (
    AccessDeniedError,
    ConflictError,
    Fallback,
    IntegrityError,
    LocalStorage,
    NotFoundError,
    UnavailableError,
    UnsupportedError,
)
from bssir.storage.files import describe_file

from .helpers import pull, push


class Mirror(LocalStorage):
    """A folder that can fail on demand and counts how often it is asked."""

    def __init__(self, root, name):
        root.mkdir()
        super().__init__(root, name)
        self.error = None
        self.download_error = None
        self.can_list = True
        self.asked = 0

    def write(self, **files):
        for name, content in files.items():
            (self.root / name).write_bytes(content)

    def _path(self, key):
        self.asked += 1
        if self.error:
            raise self.error(f"{self.name} failed")
        return super()._path(key)

    def _list(self, prefix):
        if not self.can_list:
            raise UnsupportedError(f"{self.name} cannot list")
        return super()._list(prefix)

    def _download(self, key, path, report):
        super()._download(key, path, report)
        if self.download_error:
            path.write_bytes(b"part")
            raise self.download_error(f"{self.name} stopped")


@pytest.fixture
def first(tmp_path):
    return Mirror(tmp_path / "first", "first")


@pytest.fixture
def second(tmp_path):
    return Mirror(tmp_path / "second", "second")


@pytest.fixture
def both(first, second):
    return Fallback([first, second])


@pytest.fixture
def target(tmp_path):
    (tmp_path / "target").mkdir()
    return tmp_path / "target"


def test_order(first, second, both, target):
    first.write(a=b"one")
    second.write(a=b"two")
    pull(both, target)
    assert (target / "a").read_bytes() == b"one"
    assert second.asked == 0


@pytest.mark.parametrize("error", [UnavailableError, AccessDeniedError, NotFoundError])
def test_next_storage_when_first_fails(first, second, both, target, error):
    second.write(a=b"one", b=b"two")
    first.error = error
    assert pull(both, target).transferred == ["a", "b"]
    assert (target / "a").read_bytes() == b"one"


def test_files_spread_over_both(first, second, both, target):
    first.write(a=b"one")
    second.write(b=b"two")
    assert pull(both, target, ["a", "b"]).transferred == ["a", "b"]


def test_download_that_stops_halfway(first, second, both, target):
    first.write(a=b"one")
    second.write(a=b"one")
    first.download_error = UnavailableError
    pull(both, target)
    assert [path.name for path in target.iterdir()] == ["a"]
    assert (target / "a").read_bytes() == b"one"


def test_damaged_file(first, second, both, target, caplog):
    first.write(a=b"bad")
    second.write(a=b"one")
    expected = describe_file(second.root / "a")
    with caplog.at_level(logging.WARNING):
        pull(both, target, ["a"], expected={"a": expected})
    assert (target / "a").read_bytes() == b"one"
    assert "'first' is not the expected file" in caplog.text

    second.write(a=b"BAD")
    with pytest.raises(IntegrityError):
        both.read("a", expected=expected)


def test_different_file_from_another_storage_is_refused(first, second, both, target):
    first.write(a=b"new")
    second.write(a=b"old")
    first.download_error = UnavailableError
    with pytest.raises(UnavailableError):
        pull(both, target)
    assert list(target.iterdir()) == []


def test_missing_only_if_every_storage_says_so(first, second, both, target):
    assert both.stat("a") is None
    with pytest.raises(NotFoundError):
        pull(both, target, ["a"])

    for error in (UnavailableError, AccessDeniedError):
        first.error = error
        with pytest.raises(error, match="first failed"):
            both.stat("a")


def test_error_gives_all_reasons(first, second, both):
    first.error = UnavailableError
    second.error = AccessDeniedError
    with pytest.raises(UnavailableError) as caught:
        both.stat("a")
    assert "first: first failed" in str(caught.value)
    assert "second: second failed" in str(caught.value)


def test_unreachable_storage_is_not_asked_for_every_file(first, second, target):
    second.write(**{f"f{number}": b"x" for number in range(20)})
    first.error = UnavailableError
    both = Fallback([first, second])
    both.workers = 1
    pull(both, target)
    (second.root / "x").mkdir()
    (second.root / "x" / "a").write_bytes(b"x")
    assert (both / "x").stat("a").size == 1
    assert first.asked == 1

    first.error = None
    first.write(f1=b"y")
    assert both.stat("f1").sha256 == describe_file(second.root / "f1").sha256

    both.retry_after = 0
    assert both.stat("f1").sha256 == describe_file(first.root / "f1").sha256


def test_unreachable_storage_is_still_the_last_resort(first, second, both):
    first.error = UnavailableError
    with pytest.raises(UnavailableError):
        both.stat("a")
    first.error = None
    first.write(a=b"one")
    assert both.stat("a").size == 3


def test_list(first, second, both):
    second.write(a=b"one")
    assert both.list() == ["a"]
    first.can_list = False
    assert both.list() == ["a"]
    second.can_list = False
    with pytest.raises(UnsupportedError):
        both.list()
    first.can_list = True
    first.error = second.error = UnavailableError
    with pytest.raises(UnavailableError):
        both.list()


def test_folders_inside_and_outside(first, second, target):
    (second.root / "x" / "y").mkdir(parents=True)
    (second.root / "x" / "y" / "a").write_bytes(b"one")
    both = Fallback([first / "x", second / "x"]) / "y"
    assert both.list() == ["a"]
    pull(both, target)
    assert (target / "a").read_bytes() == b"one"


def test_local_conflict_is_not_a_reason_to_go_on(first, second, both, target):
    first.write(a=b"one")
    (target / "a").write_bytes(b"two")
    with pytest.raises(ConflictError):
        pull(both, target)
    assert second.asked == 0


def test_local_disk_problem_is_not_blamed_on_a_storage(first, second, both, target):
    first.write(a=b"one")
    second.write(a=b"one")
    first.download_error = OSError
    with pytest.raises(OSError, match="first stopped"):
        pull(both, target)
    assert second.asked == 0


def test_read_only(both, target):
    with pytest.raises(UnsupportedError):
        push(both, target, [])


def test_needs_a_storage():
    with pytest.raises(ValueError, match="At least one"):
        Fallback([])
