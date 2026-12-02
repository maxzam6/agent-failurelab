"""One-shot in-process test instrumentation; no transport control surface."""

from collections.abc import Callable
from threading import Lock
from uuid import UUID


class Faults:
    def __init__(self) -> None:
        self._lock = Lock()
        self._hooks: dict[tuple[str, UUID], Callable[[], None]] = {}

    def arm(self, point: str, operation: UUID, hook: Callable[[], None]) -> None:
        with self._lock:
            self._hooks[point, operation] = hook

    def hit(self, point: str, operation: UUID) -> None:
        with self._lock:
            hook = self._hooks.pop((point, operation), None)
        if hook:
            hook()
