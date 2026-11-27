"""Distributed lock abstraction for write-guard serialization (guard/locks.py).

Implements SPEC.md M1 Redis locking discipline:
- `RedisDistributedLockBackend`: atomic `SET key token NX PX ttl_ms` acquisition +
  Lua compare-and-delete release (prevents a stalled worker from releasing another
  worker's lock after TTL expiry).
- `InProcessLockBackend`: zero-dependency thread-safe local fallback when Redis is
  unavailable or in single-process unit tests.
"""

from __future__ import annotations

import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Protocol, runtime_checkable

# Atomic compare-and-delete Lua script: only deletes the lock if the caller still owns token.
REDIS_UNLOCK_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
""".strip()


@runtime_checkable
class LockBackend(Protocol):
    def acquire(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> str | None: ...

    def release(self, key: str, token: str) -> bool: ...

    @contextmanager
    def hold(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> Iterator[bool]: ...


class InProcessLockBackend:
    """Thread-safe in-process keyed lock with owner-token verification."""

    def __init__(self) -> None:
        self._meta_lock = threading.Lock()
        self._owners: dict[str, tuple[str, float]] = {}  # key -> (token, expires_monotonic)

    def acquire(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> str | None:
        token = uuid.uuid4().hex
        deadline = time.monotonic() + max(0.0, wait_timeout)
        while True:
            now = time.monotonic()
            with self._meta_lock:
                existing = self._owners.get(key)
                if existing is None or existing[1] <= now:
                    self._owners[key] = (token, now + ttl_ms / 1000.0)
                    return token
            if now >= deadline:
                return None
            time.sleep(min(0.005, max(0.0, deadline - now)))

    def release(self, key: str, token: str) -> bool:
        with self._meta_lock:
            existing = self._owners.get(key)
            if existing is not None and existing[0] == token:
                del self._owners[key]
                return True
            return False

    @contextmanager
    def hold(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> Iterator[bool]:
        token = self.acquire(key, ttl_ms=ttl_ms, wait_timeout=wait_timeout)
        try:
            yield token is not None
        finally:
            if token is not None:
                self.release(key, token)


class RedisDistributedLockBackend:
    """Redis 7 distributed lock using `SET NX PX` + atomic Lua compare-and-delete."""

    def __init__(
        self,
        redis_url: str | None = None,
        *,
        client: Any | None = None,
        key_prefix: str = "agent_tx_guard:lock:",
    ) -> None:
        if client is not None:
            self._client = client
        elif redis_url is not None:
            import redis

            self._client = redis.Redis.from_url(redis_url, decode_responses=True)
        else:
            raise ValueError("Either redis_url or client must be provided")
        self._prefix = key_prefix

    def _full_key(self, key: str) -> str:
        return f"{self._prefix}{key}"

    def acquire(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> str | None:
        token = uuid.uuid4().hex
        full_key = self._full_key(key)
        deadline = time.monotonic() + max(0.0, wait_timeout)
        while True:
            acquired = self._client.set(full_key, token, nx=True, px=ttl_ms)
            if acquired:
                return token
            now = time.monotonic()
            if now >= deadline:
                return None
            time.sleep(min(0.01, max(0.0, deadline - now)))

    def release(self, key: str, token: str) -> bool:
        full_key = self._full_key(key)
        res = self._client.eval(REDIS_UNLOCK_LUA, 1, full_key, token)
        return bool(res)

    @contextmanager
    def hold(
        self,
        key: str,
        *,
        ttl_ms: int = 30_000,
        wait_timeout: float = 0.0,
    ) -> Iterator[bool]:
        token = self.acquire(key, ttl_ms=ttl_ms, wait_timeout=wait_timeout)
        try:
            yield token is not None
        finally:
            if token is not None:
                self.release(key, token)


def build_lock_backend(redis_url: str | None = None) -> LockBackend:
    """Build Redis lock backend when `redis_url` is configured & reachable; else local fallback."""
    if not redis_url:
        return InProcessLockBackend()
    try:
        backend = RedisDistributedLockBackend(redis_url=redis_url)
        backend._client.ping()
        return backend
    except Exception:
        return InProcessLockBackend()
