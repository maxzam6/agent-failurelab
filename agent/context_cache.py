"""Bounded in-memory observations owned by a single Execution."""

import json
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, JsonValue


class CacheMetadata(BaseModel):
    model_config = ConfigDict(frozen=True)

    description: str
    source_type: Literal["TOOL", "RUNTIME"]
    source_name: str
    fetched_at: datetime
    observed_at: datetime
    source_version: str | None = None
    completeness: str
    artifact_refs: tuple[UUID, ...] = ()


class CacheIndexEntry(CacheMetadata):
    cache_ref: UUID


@dataclass(frozen=True)
class CacheHit:
    content: JsonValue
    metadata: CacheIndexEntry


@dataclass(frozen=True)
class CacheMiss:
    cache_ref: UUID
    code: Literal["CACHE_MISS"] = "CACHE_MISS"


class CacheEntryTooLarge(ValueError):
    pass


class ExecutionContextCache:
    def __init__(self, *, max_entries: int = 16, max_bytes: int = 262144) -> None:
        if max_entries < 1 or max_bytes < 1:
            raise ValueError("Cache limits must be positive.")
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._bytes = 0
        self._execution_id: UUID | None = None
        self._items: OrderedDict[UUID, tuple[bytes, CacheIndexEntry, int]] = (
            OrderedDict()
        )

    def bind(self, execution_id: UUID) -> None:
        if self._execution_id is not None or self._items:
            raise ValueError("An execution must acquire a fresh cache.")
        self._execution_id = execution_id

    def put(self, content: JsonValue, metadata: CacheMetadata) -> CacheIndexEntry:
        payload = json.dumps(content, allow_nan=False, separators=(",", ":")).encode()
        entry = CacheIndexEntry(cache_ref=uuid4(), **metadata.model_dump())
        size = len(payload) + len(entry.model_dump_json().encode())
        if size > self._max_bytes:
            raise CacheEntryTooLarge
        while (
            len(self._items) >= self._max_entries
            or self._bytes + size > self._max_bytes
        ):
            _, (_, _, removed) = self._items.popitem(last=False)
            self._bytes -= removed
        self._items[entry.cache_ref] = payload, entry, size
        self._bytes += size
        return entry

    def get(self, cache_ref: UUID) -> CacheHit | CacheMiss:
        existing = self._items.get(cache_ref)
        if existing is None:
            return CacheMiss(cache_ref)
        self._items.move_to_end(cache_ref)
        payload, entry, _ = existing
        return CacheHit(json.loads(payload), entry)

    def get_index(self) -> tuple[CacheIndexEntry, ...]:
        return tuple(entry for _, entry, _ in self._items.values())

    def clear(self) -> None:
        self._items.clear()
        self._bytes = 0
