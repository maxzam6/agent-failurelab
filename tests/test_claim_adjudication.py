"""Claim outcomes depend on current, receipt-covered and provenance-bound facts."""

from uuid import uuid4

import pytest
from test_repair_prepare import TRUSTED, _publish, cite_claims, repair_claims

from agent import claim_adjudication
from agent.decisions import ClosingEnvelope, DecisionEnvelope
from agent.model import _decision_tool
from agent.repair import adjudicate_repair_claims, prepare_repair
from evaluation.permission_experiment import ENVIRONMENT
from runtime.authority import Principal
from runtime.models import PermissionStateRow
from runtime.permission_models import AutonomyPolicy, Snapshot, SnapshotInput
from runtime.permissions import PermissionRuntime
from runtime.read_receipt import PROJECTION_V2
from runtime.repair_claims import CLAIM_STATEMENTS, RepairClaim
from runtime.result_store import LedgerRevisionConflict

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


async def _adjudicate(case, citations):
    return await adjudicate_repair_claims(
        case.runtime,
        case.authority,
        case.request,
        citations=citations,
        trusted_sources=TRUSTED,
    )


async def _prepare(case):
    return await prepare_repair(
        case.runtime, case.authority, case.request, trusted_sources=TRUSTED
    )


async def _citations(case):
    return await cite_claims(
        case.runtime, case.request, case.claims, case.broker, case.replay
    )


def _alter_audit_view(case, monkeypatch, collection, event_id, change):
    original = case.runtime._repair_source

    def read(*args):
        view = original(*args)
        rows = [
            row.model_copy(update={"data": change(row.data)})
            if row.event_id == event_id
            else row
            for row in getattr(view, collection)
        ]
        return view.model_copy(update={collection: rows})

    monkeypatch.setattr(case.runtime, "_repair_source", read)


@pytest.mark.parametrize(
    ("variant", "condition", "verdict"),
    [
        ("valid", "irrelevant-field", "INSUFFICIENT"),
        ("valid", "wrong-artifact", "UNRESOLVED"),
        ("valid", "wrong-digest", "UNRESOLVED"),
        ("valid", "outside-read", "UNRESOLVED"),
        ("valid", "no-receipt", "UNRESOLVED"),
        ("valid", "wrong-execution", "UNRESOLVED"),
        ("revoked", "valid-receipt", "UNRESOLVED"),
        ("superseded", "valid-receipt", "UNRESOLVED"),
    ],
)
async def test_receipt_must_cover_current_decisive_fragment(
    database, monkeypatch, variant, condition, verdict
):
    case = await _publish(database, variant, adjudicate=False)
    schema, v1, v2 = await _citations(case)
    citations = [schema, v1, v2]
    if condition == "irrelevant-field":
        citations[0] = schema.model_copy(update={"pointer": "/schema_id"})
    elif condition == "outside-read":
        citations[0] = schema.model_copy(update={"pointer": "/unreturned"})
    elif condition in {"wrong-artifact", "no-receipt"}:
        citations[0] = schema.model_copy(
            update={
                "receipt_id": v1.receipt_id
                if condition == "wrong-artifact"
                else uuid4(),
            }
        )
    elif condition in {"wrong-digest", "wrong-execution"}:
        field, value = (
            ("source_digest", "0" * 64)
            if condition == "wrong-digest"
            else ("challenge_id", str(uuid4()))
        )
        _alter_audit_view(
            case,
            monkeypatch,
            "claim_receipts",
            schema.receipt_id,
            lambda data: {**data, "receipt": {**data["receipt"], field: value}},
        )
    audit_id, judgment = await _adjudicate(case, citations)
    assert judgment.results[0].verdict == verdict
    if verdict == "UNRESOLVED":
        assert not judgment.results[0].used
    else:
        assert judgment.results[0].used[0].receipt_projection_version == PROJECTION_V2
    prepared = await _prepare(case)
    assert prepared.claim_adjudication_id == audit_id
    assert prepared.preparation_result == "BLOCKED"
    assert f"REQUIRED_CLAIM_{verdict}" in {item.code for item in prepared.blockers}


async def test_re_adjudication_reuses_receipts_and_keeps_history(database, monkeypatch):
    case = await _publish(database, "unrelated-open", adjudicate=False)
    missing_id, _ = await _adjudicate(case, [])
    citations = await _citations(case)
    verified = []
    verify = claim_adjudication.verified_projection

    def count(receipt, source, content):
        verified.append(receipt.receipt_id)
        return verify(receipt, source, content)

    monkeypatch.setattr(claim_adjudication, "verified_projection", count)
    final_id, decision = await _adjudicate(case, citations)
    assert len(verified) == 2 and len(set(verified)) == 2
    assert [item.verdict for item in decision.results] == [
        "SUPPORTED",
        "SUPPORTED",
        "UNRESOLVED",
    ]
    assert all(item.claim_version == item.claim.version for item in decision.results)
    assert (await _adjudicate(case, list(reversed(citations))))[0] == final_id
    assert (await _adjudicate(case, []))[0] == missing_id
    view = await case.runtime.read_repair_source(
        task_id=case.request.task_id,
        action_node_id=case.request.action_node_id,
        execution_id=case.request.investigation_execution_id,
    )
    assert [entry.event_id for entry in view.claim_adjudications] == [
        missing_id,
        final_id,
    ]
    assert all(
        entry.occurred_at.tzinfo is not None for entry in view.claim_adjudications
    )
    prepared = await _prepare(case)
    assert prepared.claim_adjudication_id == final_id
    assert prepared.preparation_result == "PREPARED"
    assert prepared.execution_authorization == "NOT_GRANTED"


async def test_claim_audit_and_permission_history_share_a_sequence(database):
    case = await _publish(database, "valid", adjudicate=False)
    citations = await _citations(case)
    permission = PermissionRuntime(
        case.runtime,
        repair=case.authority,
        investigator=Principal(
            actor_id=case.runtime.actor_id,
            role="INVESTIGATION_AGENT",
            environments=(ENVIRONMENT,),
        ),
        policy=AutonomyPolicy(version="claim-audit-test"),
        require_capture=False,
    )
    snapshot = SnapshotInput(
        environment_id=ENVIRONMENT,
        reference="shared-audit",
        preflight_fingerprints=[],
        recoverable=True,
    )
    await permission.publish_snapshot(case.request.task_id, snapshot)
    audit_id, _ = await _adjudicate(case, citations)
    await permission.publish_snapshot(case.request.task_id, snapshot)
    history = await permission.audit(case.request.task_id)
    assert [row["sequence"] for row in history["events"]] == [1, 2, 3, 4, 5]
    assert history["events"][3]["event_id"] == str(audit_id)
    assert not history["grants"]


async def test_contradictory_receipt_covered_evidence_cannot_be_selected_away(database):
    case = await _publish(database, "contradictory-claim", adjudicate=False)
    base = await _citations(case)
    contrary = await cite_claims(
        case.runtime,
        case.request,
        case.claims,
        case.refs[-1],
        case.replay,
    )
    _, judgment = await _adjudicate(case, [*base, contrary[0]])
    assert judgment.results[0].verdict == "INSUFFICIENT"
    assert judgment.results[0].reason == "CONFLICTING_VERIFIED_EVIDENCE"
    assert judgment.results[1].verdict == "SUPPORTED"
    _, omitted = await _adjudicate(case, base)
    assert omitted.results[0].verdict == "INSUFFICIENT"
    assert omitted.results[0].reason == "COUNTEREVIDENCE_REQUIRES_REVIEW"
    assert (await _prepare(case)).preparation_result == "BLOCKED"


async def test_supported_decoder_claim_cannot_override_refuted_schema_claim(database):
    case = await _publish(database, "schema-refutes", adjudicate=False)
    _, judgment = await _adjudicate(case, await _citations(case))
    assert [row.verdict for row in judgment.results] == ["CONTRADICTED", "SUPPORTED"]
    prepared = await _prepare(case)
    assert prepared.preparation_result == "BLOCKED"
    assert prepared.execution_authorization == "NOT_GRANTED"
    assert "REQUIRED_CLAIM_CONTRADICTED" in {row.code for row in prepared.blockers}


async def test_historical_handoff_opens_without_creating_supported_claims(database):
    case = await _publish(database, "historical-report", adjudicate=False)
    prepared = await _prepare(case)
    assert prepared.preparation_result == "BLOCKED"
    assert not prepared.claim_verdicts
    assert (
        sum(
            item.code.startswith("REQUIRED_CLAIM_MISSING:")
            for item in prepared.blockers
        )
        == 2
    )


async def test_old_claim_version_cannot_be_replayed_as_current(database, monkeypatch):
    case = await _publish(database, "valid", adjudicate=False)
    citations = await _citations(case)
    event_id, assessment = await _adjudicate(case, citations)
    payload = assessment.model_dump(mode="json")
    payload["results"][0]["claim_version"] = "0" * 64
    _alter_audit_view(
        case,
        monkeypatch,
        "claim_adjudications",
        event_id,
        lambda data: {**data, "adjudication": payload},
    )
    prepared = await _prepare(case)
    assert prepared.preparation_result == "BLOCKED"
    assert prepared.claim_adjudication_id is None
    assert [row.verdict for row in prepared.claim_verdicts] == [
        "UNRESOLVED",
        "SUPPORTED",
    ]


async def test_claim_id_is_stable_and_version_tracks_assertion_and_finding():
    claim = repair_claims(uuid4())[0]
    changed = RepairClaim(
        claim_id=claim.claim_id,
        finding_id=claim.finding_id,
        predicate="V2_SOLE_ROOT_CAUSE",
        statement=CLAIM_STATEMENTS["V2_SOLE_ROOT_CAUSE"],
    )
    other_finding = claim.model_copy(update={"finding_id": uuid4()})
    assert changed.claim_id == other_finding.claim_id == claim.claim_id
    assert len({claim.version, changed.version, other_finding.version}) == 3


async def test_claim_provider_schema_is_opt_in():
    for envelope in (DecisionEnvelope, ClosingEnvelope):
        legacy = _decision_tool(envelope)["function"]["parameters"]["$defs"]
        current = _decision_tool(envelope, repair_claims=True)["function"][
            "parameters"
        ]["$defs"]
        assert "claims" not in legacy["RepairHandoff"]["properties"]
        assert "RepairClaim" not in legacy
        assert "claims" in current["RepairHandoff"]["properties"]
        assert "RepairClaim" in current


async def test_revocation_during_adjudication_prevents_publication(
    database, monkeypatch
):
    case = await _publish(database, "valid", adjudicate=False)
    citations = await _citations(case)
    persist = case.runtime._record_claim_adjudication

    async def revoke_then_record(**kwargs):
        snapshot = Snapshot(
            snapshot_id=uuid4(),
            recorded_at=case.runtime.clock.utc_now(),
            environment_id=ENVIRONMENT,
            reference="claim-revocation",
            preflight_fingerprints=[],
            recoverable=True,
            revoked_evidence=[case.broker],
        )
        with database[1].begin() as session:
            session.add(
                PermissionStateRow(
                    task_id=case.request.task_id,
                    state={"snapshot": snapshot.model_dump(mode="json")},
                )
            )
        return await persist(**kwargs)

    monkeypatch.setattr(case.runtime, "_record_claim_adjudication", revoke_then_record)
    with pytest.raises(LedgerRevisionConflict, match="Claim evidence changed"):
        await _adjudicate(case, citations)
    assert (await _prepare(case)).claim_adjudication_id is None
