import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from agent.context_cache import (
    CacheEntryTooLarge,
    CacheHit,
    CacheMetadata,
    CacheMiss,
    ExecutionContextCache,
)
from agent.decisions import DecisionEnvelope
from agent.state import AgentState


@pytest.mark.parametrize(
    "proposal",
    [
        {
            "type": "REQUEST_CONTEXT",
            "cache_refs": [],
            "runtime_needs": [{"need_type": "ACTION_STATUS", "purpose": "Read status"}],
        },
        {
            "type": "SELECT_SKILL",
            "skill_name": "consumer-regression",
            "purpose": "Investigate",
        },
        {"type": "CALL_TOOL", "tool_name": "get_service_health", "arguments": {}},
        {
            "type": "UPDATE_LEDGER",
            "base_revision": 0,
            "operations": [
                {
                    "type": "ADD",
                    "question": "why",
                    "status": "OPEN",
                    "finding": "",
                    "artifact_refs": [],
                }
            ],
        },
        {
            "type": "COMPLETE",
            "conclusion": "Deployment regression",
            "evidence_refs": [str(uuid4())],
            "unresolved_items": [],
        },
        {
            "type": "YIELD",
            "reason": "Missing evidence",
            "unresolved_items": ["Read logs"],
        },
    ],
)
def test_decision_contract(proposal: dict[str, object]) -> None:
    assert (
        DecisionEnvelope.model_validate_json(
            json.dumps({"decision": proposal})
        ).decision.type
        == proposal["type"]
    )


@pytest.mark.parametrize(
    "proposal",
    [
        {"type": "PAUSE"},
        {"type": "RESUME"},
        {"type": "OTHER"},
        {"type": "YIELD"},
        {"type": "YIELD", "reason": 7, "unresolved_items": []},
        {
            "type": "YIELD",
            "reason": "stop",
            "unresolved_items": [],
            "writer_token": "forged",
        },
        {
            "type": "REQUEST_CONTEXT",
            "cache_refs": [],
            "runtime_needs": [
                {
                    "need_type": "ACTION_STATUS",
                    "purpose": "lookup",
                    "execution_id": str(uuid4()),
                }
            ],
        },
        {"type": "UPDATE_LEDGER", "base_revision": "1", "operations": []},
        {
            "type": "UPDATE_LEDGER",
            "base_revision": 1,
            "operations": [
                {
                    "type": "UPDATE",
                    "item_id": str(uuid4()),
                    "changes": {"finding": None},
                }
            ],
        },
    ],
)
def test_invalid_decision_is_rejected(proposal: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        DecisionEnvelope.model_validate_json(json.dumps({"decision": proposal}))


def test_execution_cache_boundaries() -> None:
    now = datetime.now(UTC)
    cache = ExecutionContextCache(max_entries=2, max_bytes=2048)
    md = CacheMetadata(
        description="health",
        source_type="TOOL",
        source_name="sandbox",
        fetched_at=now,
        observed_at=now,
        completeness="COMPLETE",
    )
    first = cache.put({"diagnostics": "private-payload"}, md)
    second = cache.put("another", md)
    hit = cache.get(first.cache_ref)
    assert isinstance(hit, CacheHit) and hit.content == {
        "diagnostics": "private-payload"
    }
    refreshed = cache.put({"diagnostics": "private-payload"}, md)
    assert refreshed.cache_ref != first.cache_ref
    assert isinstance(cache.get(second.cache_ref), CacheMiss)
    assert cache.get_index() == (first, refreshed)
    state = AgentState(
        task_id=uuid4(), plan_version_id=uuid4(), context_index=cache.get_index()
    )
    assert "private-payload" not in str(state)
    with pytest.raises(CacheEntryTooLarge):
        cache.put("x" * 3000, md)
    assert len(cache.get_index()) == 2
    cache.clear()
    assert isinstance(cache.get(first.cache_ref), CacheMiss)


def test_byte_limit_evicts_before_entry_count() -> None:
    now = datetime.now(UTC)
    cache = ExecutionContextCache(max_entries=10, max_bytes=750)
    md = CacheMetadata(
        description="health",
        source_type="TOOL",
        source_name="sandbox",
        fetched_at=now,
        observed_at=now,
        completeness="COMPLETE",
    )
    first = cache.put("a" * 250, md)
    second = cache.put("b" * 250, md)
    assert isinstance(cache.get(first.cache_ref), CacheMiss)
    assert cache.get_index() == (second,)
