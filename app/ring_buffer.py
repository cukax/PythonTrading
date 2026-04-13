from collections import deque
from typing import Generic, TypeVar, List
import threading
import asyncio

T = TypeVar('T')

class RingBuffer(Generic[T]):
    """Thread-safe ring buffer with both synchronous and asynchronous APIs.

    - append_sync / get_all_sync / get_latest_sync / clear_sync: synchronous, thread-safe
    - append / get_all / get_latest / clear: asynchronous wrappers suitable for asyncio usage
    """
    def __init__(self, capacity: int):
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self._buf = deque(maxlen=capacity)
        self._lock = threading.Lock()

    # Synchronous API
    def append_sync(self, item: T) -> None:
        """Append an item (synchronous)."""
        with self._lock:
            self._buf.append(item)

    def get_all_sync(self) -> List[T]:
        """Return a snapshot list of all items (oldest->newest)."""
        with self._lock:
            return list(self._buf)

    def get_latest_sync(self, n: int) -> List[T]:
        """Return the latest n items (newest last)."""
        if n <= 0:
            return []
        with self._lock:
            items = list(self._buf)
            return items[-n:]

    def clear_sync(self) -> None:
        """Clear the buffer."""
        with self._lock:
            self._buf.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._buf)

    # Asynchronous API (wrappers that run sync ops in a thread)
    async def append(self, item: T) -> None:
        await asyncio.to_thread(self.append_sync, item)

    async def get_all(self) -> List[T]:
        return await asyncio.to_thread(self.get_all_sync)

    async def get_latest(self, n: int) -> List[T]:
        return await asyncio.to_thread(self.get_latest_sync, n)

    async def clear(self) -> None:
        await asyncio.to_thread(self.clear_sync)
