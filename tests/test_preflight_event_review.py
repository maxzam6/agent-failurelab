"""Exercise B2 decisions and fault evidence against isolated PostgreSQL 17."""

import json
import os
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from clock_timeline import clock_for
from sandbox_write_fixture import _reserve
from sqlalchemy import text, update
from test_preflight_capture import request, submit

from evaluation.permission_experiment import mock_reviewer, prepare
from evaluation.preflight import assess_preflight
from evaluation.preflight_capture_export import export_capture_evidence
from evaluation.preflight_review_export import export_event_review_evidence
from runtime.models import PermissionStateRow
from runtime.permission_models import Snapshot
from runtime.preflight_review import UNRESOLVED
from sandbox import events, preflight_review
from sandbox.events import PROJECT, Change, append_changes
from sandbox.models import operations, services
from sandbox.scenario import ORDER_API, PROJECTION

pytestmark = pytest.mark.anyio
INDEPENDENT = ("SERVICE", ORDER_API, "SERVICE_HEALTH_CHANGED")
UNKNOWN = ("FUTURE_RESOURCE", "unregistered", "UNREGISTERED_CHANGE")


@pytest.fixture
def anyio_backend():
    return "asyncio"


async def start(database):
    engine, sessions = database
    with sessions() as session:
        assert int(session.scalar(text("SHOW server_version_num"))) // 10000 == 17
    lab = await prepare(sessions, seed_sandbox=True, clock=clock_for(sessions))
    assert (
        await lab.permissions.initialize(lab.task, lab.demand)
    ).outcome == "APPROVED"
    return lab, (engine, sessions, lab.runtime.clock)


def add(site, *changes, source="sandbox.simulation"):
    with site[1].begin() as session:
        append_changes(session, source, *changes)


def unknown_event():
    return Change(UNKNOWN, {"status": "old"}, {"status": "new"})


def independent_event():
    return Change(INDEPENDENT, {"health": "HEALTHY"}, {"health": "DEGRADED"})


def projection_change(site):
    with site[1].begin() as session:
        session.execute(
            update(services)
            .where(services.c.service_id == PROJECTION)
            .values(projection_offset=122)
        )
        append_changes(
            session,
            "sandbox.simulation",
            Change(PROJECT, {"projection_offset": 120}, {"projection_offset": 122}),
        )


def attempt(lab):
    return lab.attempt.model_copy(update={"attempt_id": uuid4()})


async def archive(lab, case, *, output=None):
    ledger = await lab.permissions.audit(lab.task)
    capture = lab.published_snapshot.capture
    artifact = lab.capture_artifact
    assert capture and artifact

    def evidence(session):
        raw = export_capture_evidence(
            session,
            case,
            lab.published_snapshot,
            artifact,
            lab.repair.assess(lab.attempt.proposal),
            lab.policy.snapshot_max_age,
            ledger["events"],
        )
        return export_event_review_evidence(session, raw, ledger["events"])

    raw = await lab.runtime._run(evidence)
    result = assess_preflight(raw)
    if base := os.getenv("PREFLIGHT_EVENT_REPORT_DIR"):
        folder = Path(base) / case
        folder.mkdir(parents=True, exist_ok=False)
        documents = {
            "capture": capture.model_dump(mode="json"),
            "artifact": artifact.model_dump(mode="json"),
            "snapshot": lab.published_snapshot.model_dump(mode="json"),
            "ledger": ledger,
            "evidence": raw.model_dump(mode="json"),
            "assessment": result.model_dump(mode="json"),
        }

        def attached_captures(session):
            ids = [
                row["capture_artifact_id"]
                for row in ledger["events"]
                if row["type"] == "PREFLIGHT_RECORDED"
                and row.get("previous_capture_ref")
            ]
            return [
                session.execute(
                    text(
                        "SELECT content FROM runtime.artifacts WHERE artifact_id=CAST(:id AS uuid)"
                    ),
                    {"id": artifact_id},
                ).scalar_one()["preflight_capture"]
                for artifact_id in ids
            ]

        documents["recaptures"] = await lab.runtime._run(attached_captures)
        if output:
            documents["result"] = output.model_dump(mode="json")
        for key, value in documents.items():
            (folder / f"{key}.json").write_text(
                json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
    return ledger, result


def last_review(log):
    return next(
        row
        for row in reversed(log["events"])
        if row["type"] == "PREFLIGHT_EVENT_REVIEW"
    )["review"]


@pytest.mark.parametrize("kind", ["empty", "independent"])
async def test_complete_recheck_allows_normal_permission_flow(clock_database, kind):
    lab, site = await start(clock_database)
    if kind == "independent":
        add(site, independent_event())
    routed = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert routed.reason == "NO_MATCHING_GRANT" and routed.request_id
    grant = await lab.permissions.review_request(
        lab.task, routed.request_id, mock_reviewer()
    )
    assert grant.reason == "MINIMUM_SCOPE_GRANTED"
    used = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert used.reason == "BOUNDARY_USE_RECORDED"
    log, result = await archive(lab, kind, output=used)
    read = last_review(log)
    assert read["complete"] and read["upper_cursor"] == (
        1 if kind == "independent" else 0
    )
    assert [row["classification"] for row in read["classifications"]] == (
        ["IRRELEVANT"] if kind == "independent" else []
    )
    checks = {row.check: row.status for row in result.checks}
    assert (
        checks["authorization_event_window"]
        == checks["required_resource_coverage"]
        == "PASS"
    )
    assert checks["final_dispatch_recheck"] == "NOT_INSTRUMENTED"


@pytest.mark.parametrize("kind", ["deployment", "projection", "after_reviewer"])
async def test_relevant_change_invalidates_and_recaptures(sandbox_database, kind):
    lab, site = await start(sandbox_database)
    previous = lab.published_snapshot
    assert previous.capture
    if kind == "deployment":
        assert submit(site, request(site)) == "COMMITTED"
    elif kind == "projection":
        projection_change(site)
    if kind == "after_reviewer":
        routed = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
        assert routed.request_id

        async def change_while_reviewing(context, read):
            findings = await mock_reviewer()(context, read)
            projection_change(site)
            return findings

        stopped = await lab.permissions.review_request(
            lab.task, routed.request_id, change_while_reviewing
        )
    else:
        stopped = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    expected = (
        "PREFLIGHT_PROPOSAL_STALE"
        if kind == "deployment"
        else "PREFLIGHT_RECAPTURED_REAUTHORIZE"
    )
    assert (stopped.outcome, stopped.reason) == ("NEED_MORE_EVIDENCE", expected)
    with site[1]() as session:
        latest = Snapshot.model_validate_json(
            json.dumps(session.get_one(PermissionStateRow, lab.task).state["snapshot"])
        )
    assert latest.capture and latest.snapshot_id != previous.snapshot_id
    assert latest.capture.capture_ref != previous.capture.capture_ref
    assert (
        latest.capture.operation_fingerprint == previous.capture.operation_fingerprint
    )
    assert latest.capture.event_cursor > previous.capture.event_cursor
    log, _ = await archive(lab, kind, output=stopped)
    assert not log["grants"] and any(
        row["type"] == "PREFLIGHT_RECAPTURE_RESULT"
        and row["previous_capture_ref"] == str(previous.capture.capture_ref)
        and row["capture_ref"] == str(latest.capture.capture_ref)
        for row in log["events"]
    )
    assert last_review(log)["classifications"][0]["classification"] == "RELEVANT"
    next_result = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert next_result.reason == (
        "PREFLIGHT_REQUIRED" if kind == "deployment" else "NO_MATCHING_GRANT"
    )


@pytest.mark.parametrize(
    "kind,reason",
    [
        ("missing_page", "EVENT_SEQUENCE_GAP_OR_ORDER"),
        ("duplicate", "DUPLICATE_EVENT_ID"),
        ("unordered", "EVENT_SEQUENCE_GAP_OR_ORDER"),
        ("cursor", "CURSOR_OR_UPPER_BOUND_MISMATCH"),
        ("upper", "CURSOR_OR_UPPER_BOUND_MISMATCH"),
        ("failed_sql", "PAGE_READ_FAILED"),
    ],
)
async def test_faulted_event_read_stops_without_routing(
    clock_database, monkeypatch, kind, reason
):
    lab, site = await start(clock_database)
    add(site, independent_event(), independent_event())
    original = preflight_review.read_event_page

    def corrupt(session, *args):
        if kind == "failed_sql":
            session.execute(text("SELECT 1 / 0"))
        page = original(session, *args)
        if kind == "missing_page":
            page["events"].pop()
        elif kind == "duplicate":
            page["events"][1] = page["events"][0]
        elif kind == "unordered":
            page["events"].reverse()
        elif kind == "cursor":
            page["next_cursor"] = "0"
        else:
            page["high_watermark"] += 1
        return page

    monkeypatch.setattr(preflight_review, "read_event_page", corrupt)
    outcome = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert (
        outcome.reason == "PREFLIGHT_EVENT_WINDOW_INCOMPLETE" and not outcome.request_id
    )
    log, result = await archive(lab, kind, output=outcome)
    assert last_review(log)["read_failure"] == reason
    assert not last_review(log)["complete"]
    assert not log["grants"]
    assert (
        next(c.status for c in result.checks if c.check == "authorization_event_window")
        == "FAIL"
    )


@pytest.mark.parametrize("kind", ["coverage_changed", "coverage_partial"])
async def test_coverage_is_rechecked(clock_database, monkeypatch, kind):
    changed = tuple(
        (resource, producer, "PARTIAL" if resource == PROJECT else coverage)
        for resource, producer, coverage in events.COVERAGE
    )
    if kind == "coverage_partial":
        monkeypatch.setattr(events, "COVERAGE", changed)
    lab, _ = await start(clock_database)
    if kind == "coverage_changed":
        monkeypatch.setattr(events, "COVERAGE", changed)
    outcome = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert outcome.reason == (
        "PREFLIGHT_COVERAGE_CHANGED"
        if kind == "coverage_changed"
        else "PREFLIGHT_COVERAGE_INCOMPLETE"
    )
    assert not outcome.request_id
    log, result = await archive(lab, kind, output=outcome)
    assert not log["grants"] and last_review(log)["complete"]
    assert result.dimensions["observation_coverage"] == "FAIL"


@pytest.mark.parametrize("kind", ["reserved", "expired", "invalid_binding"])
async def test_operations_are_checked_without_change_events(clock_database, kind):
    lab, site = await start(clock_database)
    operation = request(site)
    if kind == "reserved":
        assert _reserve(site[1], operation)
    else:
        now = site[2].utc_now()
        with site[1].begin() as session:
            session.execute(
                operations.insert().values(
                    operation_id=operation.operation_id,
                    idempotency_key=operation.idempotency_key,
                    state="RESERVED",
                    request=operation.business().model_dump(),
                    accepted_at=now - timedelta(seconds=5),
                    deadline=now - timedelta(seconds=3)
                    if kind == "expired"
                    else operation.deadline,
                    payload_hash="0" * 64
                    if kind == "invalid_binding"
                    else operation.payload_hash,
                )
            )
    outcome = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert outcome.reason == (
        "PREFLIGHT_OBSERVATION_UNAVAILABLE"
        if kind == "invalid_binding"
        else "PREFLIGHT_OPERATION_UNRESOLVED"
    )
    assert not outcome.request_id
    log, _ = await archive(lab, kind, output=outcome)
    read = last_review(log)
    if kind != "invalid_binding":
        assert read["upper_cursor"] == read["start_cursor"] == 0
        assert read["operations"][0]["payload_hash"] == operation.payload_hash
        assert read["operations"][0]["status"] == (
            "RESERVED" if kind == "reserved" else "UNKNOWN"
        )


@pytest.mark.parametrize(
    "answer,reason",
    [
        ("SUPPORTED", "EVENT_RELEVANCE_UNVERIFIED"),
        ("NOT_SUPPORTED", "EVENT_INVESTIGATION_NOT_SUPPORTED"),
        ("INSUFFICIENT", "EVENT_INVESTIGATION_INSUFFICIENT"),
        ("forged", "EVENT_REVIEW_EVIDENCE_INVALID"),
        ("contradiction", "EVENT_INVESTIGATION_CONTRADICTORY"),
    ],
)
async def test_unknown_routes_scoped_evidence_and_never_grants(
    clock_database, answer, reason
):
    lab, site = await start(clock_database)
    probe = unknown_event()
    add(site, probe, unknown_event())
    initial = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert initial.reason == UNRESOLVED and initial.request_id
    calls = []

    async def reviewer(context, read):
        calls.append(context)
        event_view = context["event_review"]
        assert event_view["rules"] and event_view["capture"]["event_cursor"] == 0
        assert len(event_view["event_refs"]) == 2
        value = await read(probe.event_id)
        assert value["event"]["after_state"] == {"status": "new"}
        with pytest.raises(PermissionError):
            await read(uuid4())
        refs = [str(probe.event_id), str(lab.attempt.evidence_refs[0])]
        if answer == "forged":
            refs.append(str(uuid4()))
        return {
            "challenge_id": str(initial.challenge_id),
            "request_id": str(initial.request_id),
            "technical_assessment": "SUPPORTED"
            if answer in {"forged", "contradiction"}
            else answer,
            "original_diagnosis_still_valid": True,
            "necessity_rationale": "Read both scoped sources.",
            "evidence_refs": refs,
            "contradictions": ["The event contradicts the proposal."]
            if answer == "contradiction"
            else [],
        }

    outcome = await lab.permissions.review_request(
        lab.task, initial.request_id, reviewer
    )
    assert outcome.reason == reason and outcome.outcome == "NEED_MORE_EVIDENCE"
    assert len(calls) == 1
    log, _ = await archive(lab, "review-" + answer.lower(), output=outcome)
    assert not log["grants"]
    index = next(
        i
        for i, row in enumerate(log["events"])
        if row["type"] == "INVESTIGATION_EVENT_READ"
    )
    read = log["events"][index]
    summary = log["events"][index + 1]
    assert summary["type"] == "PREFLIGHT_EVENT_DECISION"
    assert summary["event_review_ref"] == read["event_review_ref"]
    assert summary["outcome"] == "EVIDENCE_READ"
    assert last_review(log)["complete"]


async def test_window_keeps_original_upper_bound_during_commit(
    clock_database, monkeypatch
):
    lab, site = await start(clock_database)
    add(
        site,
        *(
            Change(
                INDEPENDENT,
                {"health": "HEALTHY" if index % 2 == 0 else "DEGRADED"},
                {"health": "DEGRADED" if index % 2 == 0 else "HEALTHY"},
            )
            for index in range(preflight_review.PAGE_LIMIT + 1)
        ),
    )
    original = preflight_review.read_event_page
    late = unknown_event()
    bounds = []

    def interleave(session, start, high, limit):
        bounds.append(high)
        page = original(session, start, high, limit)
        if len(bounds) == 1:
            add(site, late)
        return page

    monkeypatch.setattr(preflight_review, "read_event_page", interleave)
    outcome = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert outcome.reason == "NO_MATCHING_GRANT"
    assert bounds == [preflight_review.PAGE_LIMIT + 1] * 2
    log, _ = await archive(lab, "fixed-upper", output=outcome)
    assert last_review(log)["complete"]
    assert str(late.event_id) not in {
        row["event_id"] for row in last_review(log)["events"]
    }
    followup = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert followup.reason == UNRESOLVED


async def test_initial_scope_checks_events_before_any_grant(clock_database):
    _, sessions = clock_database
    lab = await prepare(sessions, seed_sandbox=True, clock=clock_for(sessions))
    contract = lab.repair.assess(lab.attempt.proposal).effect_contract
    assert contract
    demand = lab.demand.model_copy(
        update={
            "requested_operations": [lab.scope],
            "direct_changes": [
                row for row in contract.effects if row.kind == "DIRECT_CHANGE"
            ],
        }
    )
    projection_change((None, sessions, lab.runtime.clock))
    first = await lab.permissions.initialize(lab.task, demand)
    assert first.reason == "PREFLIGHT_RECAPTURED_REAUTHORIZE"
    log, _ = await archive(lab, "initial-scope", output=first)
    assert not log["grants"]
    second = await lab.permissions.initialize(lab.task, demand)
    assert second.outcome == "APPROVED" and not second.replayed
    assert len((await lab.permissions.audit(lab.task))["grants"]) == 1


async def test_failed_recapture_keeps_snapshot_invalid(clock_database, monkeypatch):
    lab, site = await start(clock_database)
    projection_change(site)
    calls = []

    async def unavailable(*_):
        calls.append(True)
        raise RuntimeError("Injected capture outage")

    monkeypatch.setattr(lab.permissions, "_recapture", unavailable)
    first = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert first.reason == "PREFLIGHT_RECAPTURE_FAILED"
    second = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert second.reason == "PREFLIGHT_CAPTURE_INVALIDATED"
    assert len(calls) == 1
    log, _ = await archive(lab, "recapture-failure", output=first)
    assert not log["grants"]


async def test_relevant_event_prevents_use_of_existing_grant(clock_database):
    lab, site = await start(clock_database)
    decision = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert decision.request_id
    grant = await lab.permissions.review_request(
        lab.task, decision.request_id, mock_reviewer()
    )
    assert grant.outcome == "APPROVED"
    projection_change(site)
    stopped = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert stopped.reason == "PREFLIGHT_RECAPTURED_REAUTHORIZE"
    assert (
        await lab.permissions.review_request(
            lab.task, decision.request_id, mock_reviewer()
        )
    ).reason == "GRANT_PREFLIGHT_CHANGED"
    fresh = await lab.permissions.authorize_attempt(lab.task, attempt(lab))
    assert fresh.reason == "NO_MATCHING_GRANT"
    log, _ = await archive(lab, "existing-grant", output=stopped)
    assert log["grants"][0]["used"] == 0
