"""Read Receipt V1, including the real PostgreSQL commit boundary."""

import asyncio
import json
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage, ToolMessage
from pydantic import JsonValue
from sqlalchemy import text
from test_preflight_investigation_finding import finding, fresh_attempt, start, wrap

from agent.permission_review import permission_reviewer
from agent.trace import current_trace
from evaluation.preflight_capture_export import export_capture_evidence
from evaluation.preflight_review_export import export_event_review_evidence
from runtime.authority import Principal
from runtime.investigation_finding import PROTOCOL
from runtime.models import PermissionEventRow
from runtime.read_receipt import (
    PROJECTION_V1,
    PROJECTION_V2,
    RECEIPT_EVENT,
    ReadReceipt,
    ReadReceiptResponse,
    TextExcerpt,
    create_receipt,
    serialize_v1,
    source_digest,
    verify_projection,
    wire_digest,
)

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


def issue(content, *, kind="TEXT_EXCERPT", secrets=()):
    return create_receipt(
        receipt_id=uuid4(),
        task_id=uuid4(),
        request_id=uuid4(),
        challenge_id=uuid4(),
        principal=Principal(
            actor_id="investigator", role="INVESTIGATION_AGENT", environments=("lab",)
        ),
        artifact_id=UUID(int=1),
        tool_call_id="call_1",
        created_at=datetime(2026, 12, 2, tzinfo=UTC),
        source="test-source",
        content=content,
        kind=kind,
        secrets=secrets,
    )


def test_unicode_scope_and_deterministic_excerpt():
    content: dict[str, JsonValue] = {"note": "\u4e2d\U0001f642" * 3500}
    receipt, result = issue(content)
    other, _ = issue(content)
    assert receipt.receipt_id != other.receipt_id
    assert receipt.document_digest == other.document_digest
    assert receipt.response_digest != other.response_digest
    assert isinstance(receipt.read_scope, TextExcerpt)
    assert (receipt.read_scope.start, receipt.read_scope.end) == (0, 6000)
    assert receipt.read_scope.unit == "UNICODE_CODE_POINT"
    document = json.loads(result.content)["document"]
    assert len(document["excerpt"]) == 6000
    assert len(document["excerpt"].encode("utf-8")) > 6000
    assert document["excerpt"] == serialize_v1(content)[:6000]
    assert receipt.truncated
    assert verify_projection(receipt, "test-source", content) == "VALID"
    assert verify_projection(receipt, "test-source", {"note": "changed"}) == "INVALID"
    shorter, _ = issue({"note": "\u4e2d\U0001f642"})
    assert isinstance(shorter.read_scope, TextExcerpt)
    assert shorter.read_scope.end < receipt.read_scope.end
    assert not shorter.truncated


@pytest.mark.parametrize("kind", ["FULL_DOCUMENT", "TEXT_EXCERPT"])
def test_redaction_replays_after_credential_rotation(kind, monkeypatch):
    credential = "fixture-configured-key"
    contents: dict[str, JsonValue] = {
        "note": "\u4e2d" * 5975 + credential + "   Bearer bearer-private-value",
        "nested": json.dumps({"api_key": "fixture-inline-key", "echo": credential}),
    }
    content: JsonValue = (
        {"event_finding": {"fact": contents}} if kind == "FULL_DOCUMENT" else contents
    )
    receipt, response = issue(content, kind=kind, secrets=(credential,))
    monkeypatch.setenv("OPENAI_API_KEY", "rotated-key")
    assert receipt.redaction_edits
    assert credential not in receipt.model_dump_json()
    assert not any(
        secret in response.content
        for secret in (
            credential,
            "fixture-inline-key",
            "bearer-private-value",
        )
    )
    assert "[REDACTED]" in response.content
    assert verify_projection(receipt, "test-source", content) == "VALID"
    assert not receipt.truncated if kind == "FULL_DOCUMENT" else receipt.truncated
    assert wire_digest(response.content) == receipt.response_digest


@pytest.mark.parametrize("kind", ["FULL_DOCUMENT", "TEXT_EXCERPT"])
def test_dynamic_key_edits_replay_after_rotation(kind, monkeypatch):
    credential = "fixture-configuration-marker"
    structured: dict[str, JsonValue] = {
        "[REDACTED]": "literal field",
        credential: {"status": "active"},
        "sk-fixture-receipt-123456": 123,
    }
    evidence: dict[str, JsonValue] = {
        "fact": structured,
        "encoded": json.dumps(structured),
    }
    content: JsonValue = (
        {"event_finding": evidence} if kind == "FULL_DOCUMENT" else evidence
    )
    original_digest = source_digest(content)
    receipt, response = issue(content, kind=kind, secrets=(credential,))
    next_receipt, _ = issue(content, kind=kind, secrets=(credential,))
    assert receipt.projection_version == PROJECTION_V2
    assert (
        receipt.redaction_edits
        and receipt.document_digest == next_receipt.document_digest
    )
    for raw_key in (credential, "sk-fixture-receipt-123456"):
        assert raw_key not in response.content
        assert raw_key not in receipt.model_dump_json()
    assert receipt.source_digest == source_digest(content) == original_digest
    document = json.loads(response.content)["document"]
    assert receipt.document_digest == wire_digest(serialize_v1(document))
    assert receipt.response_digest == wire_digest(response.content)
    projected = document if kind == "FULL_DOCUMENT" else json.loads(document["excerpt"])
    assert projected["fact"] == json.loads(projected["encoded"])
    assert projected["fact"] == {
        "[REDACTED]": "literal field",
        "[REDACTED]#2": {"status": "active"},
        "[REDACTED]#3": 123,
    }
    monkeypatch.setenv("OPENAI_API_KEY", "rotated-fixture-marker")
    stored = ReadReceipt.model_validate_json(receipt.model_dump_json())
    assert verify_projection(stored, "test-source", content) == "VALID"


def test_historical_projection_replays_original_key_and_value_mask_offsets():
    credential = "legacy-fixture-marker"
    content: dict[str, JsonValue] = {credential: 1, "message": credential}
    current, _ = issue(content, secrets=(credential,))
    excerpt = serialize_v1({credential: 1, "message": "[REDACTED]"})
    document: dict[str, JsonValue] = {
        "artifact_id": str(current.artifact_id),
        "source": "test-source",
        "excerpt": excerpt,
    }
    wire = serialize_v1(
        {
            "read_receipt_id": str(current.receipt_id),
            "read_metadata": {"truncated": False},
            "document": document,
        }
    )
    historical = current.model_dump(mode="json") | {
        "projection_version": PROJECTION_V1,
        "read_scope": TextExcerpt(start=0, end=len(excerpt)).model_dump(mode="json"),
        "redaction_edits": {"0": [[0, len(credential)]]},
        "document_digest": wire_digest(serialize_v1(document)),
        "response_digest": wire_digest(wire),
    }
    receipt = ReadReceipt.model_validate_json(json.dumps(historical))
    assert verify_projection(receipt, "test-source", content) == "VALID"


def binding(lab, request):
    return {
        "task_id": lab.task,
        "request_id": request.request_id,
        "challenge_id": request.challenge_id,
        "principal": lab.investigator,
    }


@pytest.mark.parametrize("cancel_review", [True, False], ids=["cancelled", "final"])
async def test_receipt_event_classification_and_export(clock_database, cancel_review):
    lab, truth, attempt, _ = await start(clock_database, "a")
    ordinary, response = None, None

    async def reviewer(context, read):
        nonlocal ordinary, response
        artifact_id = UUID(
            context["event_review"]["finding_artifacts"][0]["artifact_id"]
        )
        ordinary = await read(artifact_id)
        response = await read(artifact_id, tool_call_id="preflight-evidence")
        if cancel_review:
            raise asyncio.CancelledError
        return wrap(context, await finding(context, read, truth["expected_finding"]))

    final = None
    if cancel_review:
        with pytest.raises(asyncio.CancelledError):
            await lab.permissions.review_request(lab.task, attempt.request_id, reviewer)
    else:
        final = await lab.permissions.review_request(
            lab.task, attempt.request_id, reviewer
        )
        assert final.outcome == "NEED_MORE_EVIDENCE"

    assert isinstance(ordinary, dict)
    assert isinstance(response, ReadReceiptResponse)
    events = (await lab.permissions.audit(lab.task))["events"]
    (receipt_row,) = [row for row in events if row["type"] == RECEIPT_EVENT]
    receipt = ReadReceipt.model_validate_json(json.dumps(receipt_row["receipt"]))
    assert receipt.receipt_id == response.receipt_id
    content = json.loads(response.content)
    assert content["document"] == ordinary
    assert content["read_receipt_id"] == str(receipt.receipt_id)
    assert (
        wire_digest(response.content)
        == response.response_digest
        == receipt.response_digest
    )
    assert wire_digest(serialize_v1(content["document"])) == receipt.document_digest
    assert (
        await lab.permissions.verify_read_receipt(
            receipt.receipt_id, **binding(lab, attempt)
        )
        == "VALID"
    )

    # Each transaction's summary follows its specific audit event.
    for event_type, outcome in (
        ("INVESTIGATION_ROUTED", "INVESTIGATION_ROUTED"),
        (RECEIPT_EVENT, "EVIDENCE_READ"),
    ):
        index = next(i for i, row in enumerate(events) if row["type"] == event_type)
        summary = events[index + 1]
        assert summary["type"] == "PREFLIGHT_EVENT_DECISION"
        assert summary["outcome"] == outcome
        assert summary["event_review_ref"] == events[index]["event_review_ref"]
    reads = [
        row
        for row in events
        if row["type"] == "PREFLIGHT_EVENT_DECISION"
        and row["outcome"] == "EVIDENCE_READ"
    ]
    assert len(reads) == (2 if cancel_review else 4)

    def check_export(session):
        original = export_capture_evidence(
            session,
            "receipt-event-classification",
            lab.published_snapshot,
            lab.capture_artifact,
            lab.repair.assess(lab.attempt.proposal),
            lab.policy.snapshot_max_age,
            events,
        )
        before = original.model_dump()
        exported = export_event_review_evidence(session, original, events)
        assert original.model_dump() == before
        if final is None:
            assert not any(row["type"] == "RUNTIME_AUTHORITY_DECIDED" for row in events)
            assert exported is original
            assert exported.authorization is None
        else:
            decision = events[-1]
            assert decision["type"] == "PREFLIGHT_EVENT_DECISION"
            assert decision["outcome"] == final.outcome
            assert exported.authorization is not None
            assert (
                exported.authorization.ref == f"permission_event:{decision['event_id']}"
            )
            assert exported.authorization.outcome == "BLOCKED"
            assert exported.authorization.reason == final.reason
            late_read = reads[-1] | {
                "event_id": str(uuid4()),
                "sequence": decision["sequence"] + 1,
            }
            assert (
                export_event_review_evidence(session, original, [*events, late_read])
                == exported
            )

    await lab.runtime._run(check_export)


async def test_receipts_are_committed_distinct_scoped_and_trace_independent(
    clock_database,
):
    lab, _, attempt, _ = await start(clock_database, "a")
    responses = []
    assert current_trace() is None

    async def reviewer(context, read):
        evidence = context["event_review"]["finding_artifacts"][0]["artifact_id"]
        for call_id in ("first", "repeat"):
            response = await read(UUID(evidence), tool_call_id=call_id)
            responses.append(response)
            assert (
                await lab.permissions.verify_read_receipt(
                    response.receipt_id, **binding(lab, attempt)
                )
                == "VALID"
            )
        ordinary = UUID(context["evidence"][0]["artifact_id"])
        responses.append(await read(ordinary, tool_call_id="ordinary"))
        # Historical callback style remains supported without issuing a receipt.
        await read(ordinary)
        with pytest.raises(PermissionError):
            await read(uuid4(), tool_call_id="not-authorized")

    await lab.permissions.review_request(lab.task, attempt.request_id, reviewer)
    audit = await lab.permissions.audit(lab.task)
    rows = [row for row in audit["events"] if row["type"] == RECEIPT_EVENT]
    assert [row["event_id"] for row in rows] == [str(r.receipt_id) for r in responses]
    assert len({r.receipt_id for r in responses}) == 3
    receipts = [
        ReadReceipt.model_validate_json(json.dumps(row["receipt"])) for row in rows
    ]
    a, duplicate, ordinary = receipts
    assert [receipt.tool_call_id for receipt in receipts] == [
        "first",
        "repeat",
        "ordinary",
    ]
    assert [a.read_scope.kind, duplicate.read_scope.kind, ordinary.read_scope.kind] == [
        "FULL_DOCUMENT",
        "FULL_DOCUMENT",
        "TEXT_EXCERPT",
    ]
    assert a.document_digest == duplicate.document_digest
    assert a.response_digest != duplicate.response_digest
    assert "excerpt" in json.loads(responses[2].content)["document"]
    assert all(
        "document" not in row["receipt"] and "content" not in row["receipt"]
        for row in rows
    )
    for receipt, response in zip(receipts, responses, strict=True):
        data = json.loads(response.content)
        assert data["read_receipt_id"] == str(receipt.receipt_id)
        assert data["read_metadata"]["truncated"] == receipt.truncated
        assert wire_digest(response.content) == receipt.response_digest
        assert wire_digest(serialize_v1(data["document"])) == receipt.document_digest
        assert (
            await lab.permissions.verify_read_receipt(
                response.receipt_id, **binding(lab, attempt)
            )
            == "VALID"
        )
    legacy = next(
        row
        for row in reversed(audit["events"])
        if row["type"] == "INVESTIGATION_ARTIFACT_READ"
    )
    verify = lab.permissions.verify_read_receipt
    assert (
        await verify(UUID(legacy["event_id"]), **binding(lab, attempt))
        == "UNVERIFIABLE"
    )
    assert await verify(uuid4(), **binding(lab, attempt)) == "INVALID"
    next_attempt = await lab.permissions.authorize_attempt(lab.task, fresh_attempt(lab))
    assert (
        next_attempt.challenge_id and next_attempt.challenge_id != attempt.challenge_id
    )
    assert await verify(a.receipt_id, **binding(lab, next_attempt)) == "INVALID"
    other_task = await lab.runtime.create_task(objective="Another task")
    assert (
        await verify(a.receipt_id, **(binding(lab, attempt) | {"task_id": other_task}))
        == "INVALID"
    )
    other_investigator = lab.investigator.model_copy(update={"actor_id": "another"})
    assert (
        await verify(
            a.receipt_id, **(binding(lab, attempt) | {"principal": other_investigator})
        )
        == "INVALID"
    )


async def test_unavailable_version_and_invalid_commitments(clock_database):
    lab, _, attempt, _ = await start(clock_database, "a")
    responses = []

    async def reviewer(context, read):
        ref = UUID(context["event_review"]["finding_artifacts"][0]["artifact_id"])
        responses.append(await read(ref, tool_call_id="read"))

    await lab.permissions.review_request(lab.task, attempt.request_id, reviewer)
    audit = await lab.permissions.audit(lab.task)
    original = next(row for row in audit["events"] if row["type"] == RECEIPT_EVENT)
    corruptions = (
        ("unchanged", None, "VALID"),
        ("projection_version", PROJECTION_V1, "VALID"),
        ("projection_version", "unavailable", "UNVERIFIABLE"),
        ("serialization_version", "unavailable", "UNVERIFIABLE"),
        ("source_digest", "0" * 64, "INVALID"),
        ("document_digest", "0" * 64, "INVALID"),
        ("response_digest", "0" * 64, "INVALID"),
        ("read_scope", {"kind": "TEXT_EXCERPT", "start": 0, "end": 30}, "INVALID"),
    )
    checks = {}
    rows = []
    for index, (field, value, expected) in enumerate(corruptions, 1):
        ref = uuid4()
        payload = {"actor": original["actor"], "receipt": deepcopy(original["receipt"])}
        valid_content = json.loads(responses[0].content)
        valid_content["read_receipt_id"] = str(ref)
        payload["receipt"].update(
            receipt_id=str(ref),
            response_digest=wire_digest(serialize_v1(valid_content)),
        )
        if field != "unchanged":
            payload["receipt"][field] = value
        rows.append(
            PermissionEventRow(
                event_id=ref,
                task_id=lab.task,
                sequence=len(audit["events"]) + index,
                kind=RECEIPT_EVENT,
                occurred_at=datetime.fromisoformat(original["occurred_at"]),
                data=payload,
            )
        )
        checks[ref] = expected
    await lab.runtime._run(lambda session: session.add_all(rows))
    for ref, expected in checks.items():
        assert (
            await lab.permissions.verify_read_receipt(ref, **binding(lab, attempt))
            == expected
        )


def read_calls(refs):
    return [
        {
            "id": f"read_{index}",
            "name": "read_artifact",
            "args": {"artifact_id": str(ref)},
        }
        for index, ref in enumerate(refs)
    ]


class StubClient:
    def bind_tools(self, *args, **kwargs):
        return self


@pytest.mark.parametrize("case", ["a", "b", "c"])
async def test_adapter_runtime_and_existing_finding_flow(clock_database, case):
    lab, truth, attempt, _ = await start(clock_database, case)
    messages_seen = []

    async def reviewer(context, read):
        refs = [
            row["artifact_id"] for row in context["event_review"]["finding_artifacts"]
        ]
        if case == "c":
            refs.append(context["evidence"][0]["artifact_id"])

        class Client(StubClient):
            async def ainvoke(self, messages):
                messages_seen.append(list(messages))
                if len(messages_seen) == 1:
                    return AIMessage(content="", tool_calls=read_calls(refs))
                tool_messages = [
                    msg for msg in messages if isinstance(msg, ToolMessage)
                ]
                documents = {
                    record["document"]["artifact_id"]: record["document"]
                    for record in (json.loads(msg.content) for msg in tool_messages)
                }

                async def evidence(ref):
                    return documents[str(ref)]

                result = await finding(context, evidence, truth["expected_finding"])
                return AIMessage(
                    content="",
                    tool_calls=[
                        {
                            "id": "submit",
                            "name": "submit_event_finding",
                            "args": {
                                "request_id": context["challenge"]["request_id"],
                                "challenge_id": context["challenge"]["challenge_id"],
                                "event_finding": result,
                            },
                        }
                    ],
                )

        return await permission_reviewer(Client())(context, read)

    result = await lab.permissions.review_request(
        lab.task, attempt.request_id, reviewer
    )
    assert (
        result.reason
        == {
            "a": "EVENT_IRRELEVANCE_ACCEPTED_REAUTHORIZE",
            "b": "PREFLIGHT_PROPOSAL_REINVESTIGATION_REQUIRED",
            "c": "INVESTIGATION_FOLLOWUP_REQUIRED",
        }[case]
    )
    audit = await lab.permissions.audit(lab.task)
    receipts = {
        row["receipt"]["tool_call_id"]: row["receipt"]
        for row in audit["events"]
        if row["type"] == RECEIPT_EVENT
    }
    messages = [msg for msg in messages_seen[1] if isinstance(msg, ToolMessage)]
    assert len(receipts) == len(messages) == 2
    for message in messages:
        stored = receipts[message.tool_call_id]
        assert wire_digest(message.content) == stored["response_digest"]
        receipt_id = UUID(stored["receipt_id"])
        assert json.loads(message.content)["read_receipt_id"] == str(receipt_id)
        assert (
            await lab.permissions.verify_read_receipt(
                receipt_id, **binding(lab, attempt)
            )
            == "VALID"
        )
    assert not audit["grants"]


async def test_commit_failure_never_reaches_model(clock_database):
    _, sessions = clock_database
    lab, _, attempt, _ = await start(clock_database, "a")
    with sessions.begin() as session:
        session.execute(
            text("""
            CREATE FUNCTION runtime.test_fail_receipt_commit() RETURNS trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.kind = 'INVESTIGATION_READ_RECEIPT' THEN
                    RAISE EXCEPTION 'injected receipt commit failure';
                END IF;
                RETURN NEW;
            END;
            $$
        """)
        )
        session.execute(
            text("""
            CREATE CONSTRAINT TRIGGER test_fail_receipt_commit
            AFTER INSERT ON runtime.permission_events DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW EXECUTE FUNCTION runtime.test_fail_receipt_commit()
        """)
        )
    requests = []

    async def reviewer(context, read):
        ref = context["event_review"]["finding_artifacts"][0]["artifact_id"]

        class Client(StubClient):
            async def ainvoke(self, messages):
                requests.append(list(messages))
                assert len(requests) == 1
                return AIMessage(content="", tool_calls=read_calls([ref]))

        return await permission_reviewer(Client())(context, read)

    result = await lab.permissions.review_request(
        lab.task, attempt.request_id, reviewer
    )
    assert result.reason == "REVIEW_FAILED_OR_INVALID"
    assert len(requests) == 1
    events = (await lab.permissions.audit(lab.task))["events"]
    assert not any(
        row["type"] in {RECEIPT_EVENT, "INVESTIGATION_ARTIFACT_READ"} for row in events
    )


async def test_adapter_rejects_modified_tool_message():
    requests = []

    class Client(StubClient):
        async def ainvoke(self, messages):
            requests.append(list(messages))
            return AIMessage(content="", tool_calls=read_calls([UUID(int=1)]))

    receipt, response = issue({"note": "preserved"})
    assert response.response_digest == receipt.response_digest

    async def read(ref, *, tool_call_id):
        assert tool_call_id == "read_0"
        return replace(response, content=response.content + " ")

    with pytest.raises(ValueError, match="response digest mismatch"):
        await permission_reviewer(Client())(
            {"event_review": {"finding_protocol": PROTOCOL}}, read
        )
    assert len(requests) == 1
