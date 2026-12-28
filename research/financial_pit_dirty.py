"""Private, local recovery queue for disclosure-driven PIT refreshes.

The lock inode is stable: never unlink the lock file or move the sidecar while
writers are running. Both files live next to the resolved financial database.
"""
from __future__ import annotations

import asyncio
import fcntl
import os
import sqlite3
import time
from contextlib import ExitStack, asynccontextmanager, closing, contextmanager
from pathlib import Path
from typing import AsyncIterator, Callable, Iterator, TypeVar

Pair = tuple[str, str]
_T = TypeVar("_T")


class _PublisherLockBusy(TimeoutError):
    """Only the advisory lock is contended; no intent write was attempted."""


class DisclosurePitDirty:
    def __init__(self, financials_db_path: str | Path) -> None:
        self.db_path = Path(financials_db_path).resolve()
        self.path = self.db_path.with_name(self.db_path.name + ".pit-dirty.sqlite3")
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")

    @contextmanager
    def _locked(self, *, wait: float = 0.25) -> Iterator[None]:
        # No lock is held while awaiting, reading batch inputs, or deriving rows.
        # Bound contention so a stuck peer cannot hang cancellation indefinitely.
        deadline = time.monotonic() + wait
        with self.lock_path.open("ab") as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise _PublisherLockBusy(f"PIT recovery lock busy: {self.lock_path}")
                    time.sleep(0.01)
            yield

    @contextmanager
    def _connect(self, *, create: bool = False) -> Iterator[sqlite3.Connection]:
        mode = "rwc" if create else "rw"
        with closing(sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True, timeout=0.25)) as conn:
            conn.execute("PRAGMA synchronous=EXTRA")
            yield conn

    @contextmanager
    def disclosure_write(self, pair: Pair) -> Iterator[int]:
        """Persist intent or fail closed; hold the fence through the state commit."""
        with self._locked(), self._write_intent(pair) as generation:
            yield generation

    @asynccontextmanager
    async def async_disclosure_write(self, pair: Pair) -> AsyncIterator[int]:
        """Wait cancellably for the fence, then persist and commit without awaiting."""
        with ExitStack() as stack:
            await self._wait_for_publisher(lambda: stack.enter_context(self._locked(wait=0)))
            yield stack.enter_context(self._write_intent(pair))

    @staticmethod
    async def _wait_for_publisher(attempt: Callable[[], _T]) -> _T:
        while True:
            try:
                return attempt()
            except _PublisherLockBusy:
                await asyncio.sleep(0.02)

    @contextmanager
    def _write_intent(self, pair: Pair) -> Iterator[int]:
        # Check after locking. If the previous process died during creation,
        # initializing the sidecar again is safe and leaves its queue intact.
        with self._connect(create=True) as conn, conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS dirty (
                    generation INTEGER PRIMARY KEY AUTOINCREMENT,
                    instrument TEXT NOT NULL, period TEXT NOT NULL,
                    UNIQUE (instrument, period)
                )
            """)
            generation = self._enqueue(conn, pair)
        # Also sync the directory entry before permitting a state commit.
        # Do this even when the sidecar exists: a previous process might
        # have died after SQLite committed but before directory sync.
        fd = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        yield generation

    @staticmethod
    def _enqueue(conn: sqlite3.Connection, pair: Pair) -> int:
        return conn.execute(
            "INSERT OR REPLACE INTO dirty (instrument, period) VALUES (?, ?)", pair
        ).lastrowid

    @contextmanager
    def _read_queue(self, *, wait: float) -> Iterator[sqlite3.Connection | None]:
        try:
            self.path.stat()
        except FileNotFoundError:
            yield None
            return
        with self._locked(wait=wait), self._connect() as conn:
            # A writer may have died before creating the table. In that case
            # no intent or disclosure state could have committed.
            exists = conn.execute("SELECT 1 FROM sqlite_master WHERE name='dirty'").fetchone()
            yield conn if exists else None

    def _high_water(self) -> int:
        with self._read_queue(wait=0) as conn:
            if conn is None:
                return 0
            return conn.execute("SELECT COALESCE(MAX(generation), 0) FROM dirty").fetchone()[0]

    async def high_water(self) -> int:
        return await self._wait_for_publisher(self._high_water)

    async def startup_page(self, limit: int, *, after: int, through: int) -> dict[Pair, int]:
        return await self._wait_for_publisher(lambda: self.pending(limit, after=after, through=through, wait=0))

    def pending(
        self, limit: int, *, after: int = 0, through: int = 2**63 - 1, wait: float = 0.25,
    ) -> dict[Pair, int]:
        with self._read_queue(wait=wait) as conn:
            if conn is None:
                return {}
            return {
                (instrument, period): generation
                for generation, instrument, period in conn.execute(
                    "SELECT generation, instrument, period FROM dirty "
                    "WHERE generation > ? AND generation <= ? ORDER BY generation LIMIT ?",
                    (after, through, limit),
                )
            }

    @contextmanager
    def publish(self, pair: Pair, generation: int, *, wait: float = 0.25) -> Iterator[bool]:
        """Yield permission to publish, and ack only after successful PIT commit."""
        with self._locked(wait=wait), self._connect() as conn:
            if not self._is_current(conn, pair, generation):
                yield False
                return
            yield True
            with conn:
                conn.execute("DELETE FROM dirty WHERE generation = ?", (generation,))

    def defer(self, pair: Pair, generation: int) -> None:
        """Move a failed attempt to the tail so it cannot starve later pairs."""
        with self._locked(wait=0), self._connect() as conn, conn:
            if self._is_current(conn, pair, generation):
                self._enqueue(conn, pair)

    @staticmethod
    def _is_current(conn: sqlite3.Connection, pair: Pair, generation: int) -> bool:
        return conn.execute(
            "SELECT 1 FROM dirty WHERE generation = ? AND instrument = ? AND period = ?",
            (generation, *pair),
        ).fetchone() is not None
