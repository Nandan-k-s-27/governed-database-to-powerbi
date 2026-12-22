"""Stdlib-only reentrant cross-process file locking and backup recovery helpers."""

from __future__ import annotations

import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class FileLockBusyError(TimeoutError):
    """Raised when a file lock cannot be acquired without blocking or within timeout."""


_REGISTRY_GUARD = threading.Lock()
_PATH_LOCKS: dict[str, threading.RLock] = {}
_THREAD_STATE = threading.local()


def _get_path_rlock(key: str) -> threading.RLock:
    with _REGISTRY_GUARD:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PATH_LOCKS[key] = lock
        return lock


def _try_acquire_os_lock(fh) -> bool:
    fh.seek(0)
    try:
        if os.name == "nt":
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _release_os_lock(fh) -> None:
    try:
        fh.seek(0)
        if os.name == "nt":
            msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass


@contextmanager
def file_lock(
    lock_path: Path,
    *,
    timeout_sec: float = 30.0,
    blocking: bool = True,
    poll_interval_sec: float = 0.02,
) -> Iterator[None]:
    """Acquire a reentrant (per-thread) cross-process exclusive file lock.

    Uses ``msvcrt.locking`` on Windows and ``fcntl.flock`` on POSIX so locks are
    automatically released by the OS if a process crashes.
    """
    resolved = Path(lock_path).resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    key = str(resolved)
    rlock = _get_path_rlock(key)

    depths: dict[str, int] = getattr(_THREAD_STATE, "depths", None)  # type: ignore[assignment]
    if depths is None:
        depths = {}
        _THREAD_STATE.depths = depths

    if depths.get(key, 0) > 0:
        # Already held by this thread; stay cleanly reentrant without double OS locking.
        depths[key] += 1
        try:
            yield
        finally:
            depths[key] -= 1
        return

    deadline = time.monotonic() + timeout_sec
    if blocking:
        acquired_rlock = rlock.acquire(timeout=timeout_sec)
    else:
        acquired_rlock = rlock.acquire(blocking=False)
    if not acquired_rlock:
        raise FileLockBusyError(f"Lock '{resolved}' is held by another thread.")

    fh = None
    os_locked = False
    try:
        fh = open(resolved, "a+b")
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            fh.write(b"0")
            fh.flush()
        while True:
            if _try_acquire_os_lock(fh):
                os_locked = True
                break
            if not blocking or time.monotonic() >= deadline:
                raise FileLockBusyError(f"Lock '{resolved}' is held by another process.")
            time.sleep(poll_interval_sec)

        depths[key] = 1
        try:
            yield
        finally:
            depths[key] = 0
    finally:
        if os_locked and fh is not None:
            _release_os_lock(fh)
        if fh is not None:
            fh.close()
        rlock.release()


def restore_orphaned_backup(target_dir: Path, backup_glob: str) -> bool:
    """If target_dir is missing after a mid-swap crash, restore the newest matching backup dir."""
    target_dir = Path(target_dir)
    if target_dir.exists() or not target_dir.parent.exists():
        return False
    backups = sorted(
        (p for p in target_dir.parent.glob(backup_glob) if p.is_dir()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not backups:
        return False
    os.replace(backups[0], target_dir)
    return True
