"""Thread-safe bounded LRU+TTL in-process cache (pure stdlib, ARCH-21)."""

from __future__ import annotations

import sys
import threading
import time
from collections import OrderedDict
from collections.abc import Iterator
from typing import Any, Callable, Dict, List, Optional, Tuple

_MISSING: Any = object()


class BoundedTTLCache:
    """Thread-safe LRU + TTL cache enforcing bounded entry and byte limits."""

    def __init__(
        self,
        max_entries: int = 1024,
        ttl_seconds: Optional[float] = 300.0,
        max_bytes: Optional[int] = None,
        size_estimator: Optional[Callable[[Any], int]] = None,
        clock: Callable[[], float] = time.monotonic,
        *,
        sweep_every_writes: int = 64,
    ) -> None:
        max_entries_int = int(max_entries)
        if max_entries_int < 0:
            raise ValueError("max_entries must be >= 0")
        ttl_val = None if ttl_seconds is None else float(ttl_seconds)
        if ttl_val is not None and ttl_val < 0:
            raise ValueError("ttl_seconds must be non-negative or None")
        max_bytes_int = None if max_bytes is None else int(max_bytes)
        if max_bytes_int is not None and max_bytes_int < 0:
            raise ValueError("max_bytes must be >= 0 or None")

        self.max_entries = max_entries_int
        self.ttl_seconds = ttl_val
        self.max_bytes = max_bytes_int
        self._size_estimator = size_estimator
        self._clock = clock
        self._sweep_interval = max(1, int(sweep_every_writes))
        self._lock = threading.RLock()
        self._entries: OrderedDict[Any, Tuple[Any, Optional[float], int]] = OrderedDict()
        self._approx_bytes = 0
        self._hits = self._misses = self._evictions = self._expirations = 0
        self._writes_since_sweep = 0

    def _estimate_size(self, value: Any) -> int:
        estimator = self._size_estimator
        return max(0, int(estimator(value) if estimator is not None else sys.getsizeof(value)))

    @staticmethod
    def _is_expired(expires_at: Optional[float], now: float) -> bool:
        return expires_at is not None and now >= expires_at

    def _remove_unlocked(
        self, key: Any, *, expired: bool = False, evicted: bool = False
    ) -> Tuple[Any, Optional[float], int]:
        entry = self._entries.pop(key)
        self._approx_bytes = max(0, self._approx_bytes - entry[2])
        if expired:
            self._expirations += 1
        elif evicted:
            self._evictions += 1
        return entry

    def _sweep_unlocked(self, now: float) -> int:
        expired_keys = [k for k, (_, exp, _) in self._entries.items() if self._is_expired(exp, now)]
        for key in expired_keys:
            self._remove_unlocked(key, expired=True)
        self._writes_since_sweep = 0
        return len(expired_keys)

    def sweep_expired(self) -> int:
        """Actively remove all expired entries and return how many were dropped."""
        with self._lock:
            return self._sweep_unlocked(self._clock())

    def get(self, key: Any, default: Any = None) -> Any:
        """Fetch ``key`` if present and unexpired, promoting it to MRU."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                self._misses += 1
                return default
            if self._is_expired(entry[1], self._clock()):
                self._remove_unlocked(key, expired=True)
                self._misses += 1
                return default
            self._entries.move_to_end(key)
            self._hits += 1
            return entry[0]

    def set(self, key: Any, value: Any, ttl_seconds: Optional[float] = None) -> None:
        """Insert or update ``key`` while enforcing TTL, entry, and byte limits."""
        effective_ttl = self.ttl_seconds if ttl_seconds is None else float(ttl_seconds)
        if effective_ttl is not None and effective_ttl < 0:
            raise ValueError("ttl_seconds must be non-negative or None")
        size_bytes = self._estimate_size(value)

        with self._lock:
            now = self._clock()
            if key in self._entries:
                self._remove_unlocked(key)
            self._writes_since_sweep += 1
            over_byte_budget = (
                self.max_bytes is not None and self._approx_bytes + size_bytes > self.max_bytes
            )
            if (
                self._writes_since_sweep >= self._sweep_interval
                or len(self._entries) >= self.max_entries
                or over_byte_budget
            ):
                self._sweep_unlocked(now)
            if self.max_entries == 0 or (self.max_bytes is not None and size_bytes > self.max_bytes):
                self._evictions += 1
                return
            expires_at = None if effective_ttl is None else now + effective_ttl
            self._entries[key] = (value, expires_at, size_bytes)
            self._approx_bytes += size_bytes
            while len(self._entries) > self.max_entries or (
                self.max_bytes is not None and self._approx_bytes > self.max_bytes
            ):
                self._remove_unlocked(next(iter(self._entries)), evicted=True)

    def pop(self, key: Any, default: Any = _MISSING) -> Any:
        """Remove and return ``key`` if live; return ``default`` or raise ``KeyError``."""
        with self._lock:
            if key not in self._entries:
                if default is _MISSING:
                    raise KeyError(key)
                return default
            value, expires_at, _ = self._remove_unlocked(key)
            if self._is_expired(expires_at, self._clock()):
                self._expirations += 1
                if default is _MISSING:
                    raise KeyError(key)
                return default
            return value

    def clear(self) -> None:
        """Remove all entries from the cache."""
        with self._lock:
            self._entries.clear()
            self._approx_bytes = 0
            self._writes_since_sweep = 0

    def stats(self) -> Dict[str, Any]:
        """Return a snapshot of cache occupancy and counter metrics."""
        with self._lock:
            return {
                "entries": len(self._entries),
                "max_entries": self.max_entries,
                "approx_bytes": self._approx_bytes,
                "max_bytes": self.max_bytes,
                "hits": self._hits,
                "misses": self._misses,
                "evictions": self._evictions,
                "expirations": self._expirations,
            }

    def setdefault(self, key: Any, default: Any = None) -> Any:
        """Return live value for ``key`` if present, otherwise store and return ``default``."""
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                if self._is_expired(entry[1], self._clock()):
                    self._remove_unlocked(key, expired=True)
                else:
                    self._entries.move_to_end(key)
                    return entry[0]
            self.set(key, default)
            return default

    def _live_items_unlocked(self) -> List[Tuple[Any, Any]]:
        self._sweep_unlocked(self._clock())
        return [(k, entry[0]) for k, entry in self._entries.items()]

    def keys(self) -> List[Any]:
        """Return a snapshot list of live keys in LRU-to-MRU order."""
        with self._lock:
            return [k for k, _ in self._live_items_unlocked()]

    def items(self) -> List[Tuple[Any, Any]]:
        """Return a snapshot list of live ``(key, value)`` pairs."""
        with self._lock:
            return self._live_items_unlocked()

    def values(self) -> List[Any]:
        """Return a snapshot list of live values."""
        with self._lock:
            return [v for _, v in self._live_items_unlocked()]

    def __getitem__(self, key: Any) -> Any:
        value = self.get(key, _MISSING)
        if value is _MISSING:
            raise KeyError(key)
        return value

    def __setitem__(self, key: Any, value: Any) -> None:
        self.set(key, value)

    def __delitem__(self, key: Any) -> None:
        self.pop(key)

    def __contains__(self, key: object) -> bool:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return False
            if self._is_expired(entry[1], self._clock()):
                self._remove_unlocked(key, expired=True)
                return False
            return True

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def __iter__(self) -> Iterator[Any]:
        return iter(self.keys())


__all__ = ["BoundedTTLCache"]
