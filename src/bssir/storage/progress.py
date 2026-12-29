"""Run actions in parallel, and report how far transfers are."""
from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import TypeVar

_INTERVAL = 0.2  # seconds between reports while files are being transferred
_T = TypeVar("_T")


@dataclass(frozen=True)
class Progress:
    """How far a push or pull is.

    Files that do not need to be transferred are not counted.
    """

    files_done: int
    files_total: int
    #: Can go down, when a file fails halfway and starts again.
    bytes_done: int
    bytes_total: int
    #: The file that just finished, or None for a report in between.
    finished: str | None = None


OnProgress = Callable[[Progress], None]
#: Given to backends, to be called with the bytes of the file transferred so far.
Report = Callable[[int], None]


def run_in_parallel(
    action: Callable[[str], _T],
    keys: Iterable[str],
    workers: int,
    *,
    watch: Callable[[list[str]], None] = lambda finished: None,
    stop: Callable[[], None] | None = None,
) -> dict[str, _T]:
    """Run ``action(key)`` for each key, and raise the first error at once.

    `watch` is called a few times per second, in the thread of the caller, with
    the keys that finished since the last call. Its errors count too.

    After an error, `stop` is called and must make the running actions end soon,
    because they are waited for. Without it they are left to end by themselves,
    which is only right for actions that change nothing.
    """
    executor = ThreadPoolExecutor(workers)
    results: dict[str, _T] = {}
    try:
        pending = {executor.submit(action, key): key for key in keys}
        while pending:
            # The time limit also lets Ctrl+C through on Windows
            done, _ = wait(pending, _INTERVAL, return_when=FIRST_COMPLETED)
            finished = [pending.pop(future) for future in done]
            results.update(
                (key, future.result()) for key, future in zip(finished, done)
            )
            watch(finished)
        return results
    except BaseException:
        if stop is not None:
            stop()
        raise
    finally:
        executor.shutdown(wait=stop is not None, cancel_futures=True)


class _Stopped(Exception):
    """Ends the transfers that are still running after an error."""


def run_transfers(
    action: Callable[[str, Report], None],
    sizes: Mapping[str, int],
    workers: int,
    on_progress: OnProgress | None,
) -> None:
    """Run ``action(key, report)`` for each key, and stop at the first error."""
    bytes_done = dict.fromkeys(sizes, 0)
    stopped = threading.Event()
    files_done = 0
    reported = 0

    def run(key: str) -> None:
        def report(size: int) -> None:
            if stopped.is_set():
                raise _Stopped
            bytes_done[key] = min(size, sizes[key])

        action(key, report)
        bytes_done[key] = sizes[key]

    def watch(finished: list[str]) -> None:
        nonlocal files_done, reported
        if on_progress is None:
            return
        total = sum(bytes_done.values())
        between = [None] if total != reported and not finished else []
        reported = total
        for key in [*finished, *between]:
            files_done += key is not None
            on_progress(
                Progress(files_done, len(sizes), total, sum(sizes.values()), key)
            )

    run_in_parallel(run, sizes, workers, watch=watch, stop=stopped.set)
