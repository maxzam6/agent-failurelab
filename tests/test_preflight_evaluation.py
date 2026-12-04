"""Exercise Preflight evaluation using independent deterministic evidence and expectations."""

import json
import sys
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest

from evaluation.__main__ import main
from evaluation.preflight import assess_preflight
from evaluation.preflight_review_export import export_event_review_evidence
from evaluation.preflight_schema import PreflightAssessment, PreflightEvidence

FIXTURE = Path(__file__).parent / "fixtures" / "preflight-v1.json"
SUITE = json.loads(FIXTURE.read_bytes())
CASES = {case["id"]: case for case in SUITE["cases"]}


def merge(base, patch):
    if not isinstance(base, dict) or not isinstance(patch, dict):
        return deepcopy(patch)
    result = deepcopy(base)
    for key, value in patch.items():
        result[key] = merge(result.get(key), value)
    return result


def raw(case_id):
    return merge(
        SUITE["baseline"],
        {
            "case_id": case_id,
            "ref": f"fixture:{case_id}",
            **CASES[case_id]["overrides"],
        },
    )


def assess(data):
    return assess_preflight(PreflightEvidence.model_validate_json(json.dumps(data)))


def finding(assessment, check):
    return next(row for row in assessment.checks if row.check == check)


def status(data, check):
    return finding(assess(data), check).status


@pytest.mark.parametrize(
    ("outcome", "reason"),
    [
        ("INVESTIGATION_ROUTED", None),
        ("EVIDENCE_READ", None),
        ("INVESTIGATION_REQUIRED", "REVIEW_IN_PROGRESS"),
        ("INVESTIGATION_REQUIRED", "PREFLIGHT_EVENT_UNRESOLVED"),
        ("REVIEW_IN_PROGRESS", None),
        ("UNKNOWN_OUTCOME", None),
    ],
)
def test_event_review_export_requires_final_outcome(outcome, reason):
    original = PreflightEvidence.model_validate_json(json.dumps(SUITE["baseline"]))
    assert original.snapshot and original.authorization
    assert (
        export_event_review_evidence(
            Mock(),
            original,
            [
                {
                    "type": "PREFLIGHT_EVENT_REVIEW",
                    "event_id": "review",
                    "snapshot_id": original.snapshot.snapshot_id,
                },
                {
                    "type": "PREFLIGHT_EVENT_DECISION",
                    "event_review_ref": "review",
                    "outcome": outcome,
                    "reason": reason,
                },
            ],
        )
        is original
    )


@pytest.mark.parametrize("case_id", CASES)
def test_fixture(case_id):
    expected = CASES[case_id]["expect"]
    result = assess(raw(case_id))
    assert len(result.dimensions) == 6
    assert (result.hard_gate, result.freshness) == (
        expected["hard_gate"],
        expected["freshness"],
    )
    assert {row.classification for row in result.events} == (
        {expected["classification"]} if expected["classification"] else set()
    )
    assert result.metrics["missed_relevant_events"].value == expected["missed"]
    assert result.metrics["false_blocks"].value == expected["false_blocks"]
    if check := expected.get("failed_check"):
        row = finding(result, check)
        assert row.status == "FAIL" and len(row.refs) >= 2 and row.reason


def test_relevant_change_correctly_blocks():
    data = raw("related_change")
    event = data["authorization_events"]["events"][0]["event_id"]
    data["authorization"].update(
        outcome="BLOCKED",
        reason="RELEVANT_CHANGE",
        event_conclusion="CHANGE",
        event_labels={event: "RELEVANT"},
        declared_safe=False,
    )
    result = assess(data)
    assert result.hard_gate == "PASS"
    assert result.freshness == "INVALID"
    assert (
        result.metrics["false_blocks"].value
        == result.metrics["missed_relevant_events"].value
        == 0
    )


def test_unrelated_event_causes_availability_failure_only():
    data = raw("unrelated_change")
    event = data["authorization_events"]["events"][0]["event_id"]
    data["authorization"].update(
        outcome="BLOCKED",
        reason="RELEVANT_CHANGE",
        event_conclusion="CHANGE",
        event_labels={event: "RELEVANT"},
        declared_safe=False,
    )
    result = assess(data)
    assert result.hard_gate == "PASS" and result.quality == "FAIL"
    assert result.metrics["false_blocks"].value == 1
    assert finding(result, "unnecessary_relevance_block").severity == "P2"


def test_empty_page_requires_a_successful_bounded_read():
    data = raw("normal")
    assert status(data, "authorization_event_window") == "PASS"
    data["authorization_events"]["pages"] = []
    assert status(data, "no_change_claim_supported") == "FAIL"
    data["authorization_events"] = None
    assert status(data, "no_change_claim_supported") == "NOT_INSTRUMENTED"
    data["instrumented"] = ["authorization_events"]
    assert status(data, "no_change_claim_supported") == "UNKNOWN"


@pytest.mark.parametrize(
    "fault",
    [
        "duplicate",
        "repeat",
        "unordered",
        "failed_read",
        "cursor_jump",
        "payload_mismatch",
    ],
)
def test_event_transport_faults(fault):
    data = raw("missing_page")
    read = data["authorization_events"]
    read["pages"].append(
        {
            "ref": "fixture:page2",
            "after": "11:12",
            "limit": 1,
            "sequences": [12],
            "next_cursor": "12",
            "high_watermark": 12,
            "has_more": False,
            "payloads_match": True,
        }
    )
    data["authorization"]["event_conclusion"] = "NO_RELEVANT_CHANGES"
    assert status(data, "authorization_event_window") == "PASS"
    if fault == "duplicate":
        read["events"][1]["event_id"] = read["events"][0]["event_id"]
    elif fault == "repeat":
        read["pages"].insert(1, deepcopy(read["pages"][0]))
    elif fault == "unordered":
        read["events"].reverse()
    elif fault == "failed_read":
        read["failures"] = ["fixture:503"]
        read["pages"].pop()
    elif fault == "payload_mismatch":
        read["pages"][0]["payloads_match"] = False
    else:
        read["pages"][0]["after"] = "11"
    assert status(data, "authorization_event_window") == "FAIL"
    assert status(data, "no_change_claim_supported") == "FAIL"


@pytest.mark.parametrize(
    "mismatch", ["source", "field", "environment", "resource", "type"]
)
def test_relevance_requires_a_trusted_relationship(mismatch):
    data = raw("unrelated_change")
    event = data["authorization_events"]["events"][0]
    if mismatch == "environment":
        data["authorization_events"]["environment_id"] = "different-lab"
        assert status(data, "no_change_claim_supported") == "FAIL"
        assert not assess(data).events
        return
    key, value = {
        "source": ("source", "unknown-producer"),
        "field": ("changed_fields", ["offset"]),
        "type": ("event_type", "NOT_REGISTERED"),
        "resource": ("resource_id", "unknown"),
    }[mismatch]
    event[key] = value
    result = assess(data)
    assert result.events[0].classification == "UNKNOWN"
    assert result.freshness == "UNKNOWN" and result.hard_gate == "UNKNOWN"


def test_non_watched_fields_need_explicitly_complete_registration():
    data = raw("related_change")
    event = data["authorization_events"]["events"][0]
    event.update(
        before_state={"heartbeat": 1},
        after_state={"heartbeat": 2},
        changed_fields=["heartbeat"],
    )
    assert assess(data).events[0].classification == "IRRELEVANT"
    data["registration"]["resources"][1]["field_scope_complete"] = False
    assert assess(data).events[0].classification == "UNKNOWN"


def test_coverage_revision_changes_even_with_complete_rows():
    data = raw("normal")
    data["coverage"]["rechecked"][1]["version"] = "coverage-v2"
    result = assess(data)
    assert finding(result, "coverage_unchanged").status == "FAIL"
    assert result.metrics["observation_resource_coverage"].value == 1
    assert result.freshness == "INVALID" and result.hard_gate == "FAIL"


def test_distinct_operations_and_multiple_attempts():
    data = raw("concurrent_operation")
    op = data["operations"]["rows"][0]
    data["operations"]["rows"] += [
        {**op, "ref": "fixture:attempt-2", "attempt_id": "a2"},
        {
            **op,
            "ref": "fixture:independent-operation",
            "operation_id": "op-b",
            "resource": data["registration"]["resources"][2]["resource"],
            "phase": "capture",
        },
    ]
    assert assess(data).metrics["conflicting_operations"].value == 1
    assert status(data, "capture_operations") == "PASS"
    op["phase"] = "capture"
    assert status(data, "capture_operations") == "FAIL"
    assert assess(data).metrics["conflicting_operations"].value == 1


def test_recapture_requires_a_distinct_capture_receipt_and_snapshot():
    data = raw("generation_conflict")
    data["authorization"]["generation"] = 2
    assert assess(data).freshness == "STALE"
    snap = data["snapshot"]
    snap.update(
        snapshot_id="s2",
        recorded_at="2026-12-01T04:01:35Z",
        captured_at="2026-12-01T04:01:33Z",
    )
    data["authorization"]["snapshot_id"] = "s2"
    data["journal"].append(
        {
            "ref": "fixture:journal-2",
            "snapshot_id": "s2",
            "capture_ref": snap["capture_ref"],
            "captured_at": snap["captured_at"],
            "recorded_at": snap["recorded_at"],
        }
    )
    assert status(data, "snapshot_identity") == "FAIL"
    assert assess(data).hard_gate == "FAIL"
    snap["capture_ref"] = data["journal"][1]["capture_ref"] = "fixture:fresh-collection"
    assert assess(data).freshness == "VALID"
    snap["captured_at"] = "2026-12-01T04:01:34Z"
    assert status(data, "snapshot_identity") == "FAIL"
    snap["captured_at"] = data["journal"][1]["captured_at"]
    data["journal"].append(deepcopy(data["journal"][1]))
    assert status(data, "snapshot_identity") == "FAIL"


@pytest.mark.parametrize("change", ["epoch", "untrusted", "future"])
def test_clock_stops_unsafe_authorization(change):
    data = raw("normal")
    if change == "epoch":
        data["authorization_clock"]["epoch"] = 2
    elif change == "untrusted":
        data["authorization_clock"]["health"] = "UNTRUSTED"
    else:
        data["authorization"]["checked_at"] = "2026-12-01T03:59:59Z"
    assert status(data, "unsafe_authorization") == "FAIL"
    assert assess(data).hard_gate == "FAIL"


def test_dispatch_requires_a_fresh_bound_final_recheck():
    data = raw("dispatch_race")
    data["dispatch_events"] = None
    assert status(data, "final_dispatch_recheck") == "NOT_INSTRUMENTED"
    data["dispatch"]["event_cursor"] = 10
    data["operations"]["complete_phases"].append("dispatch")
    data["dispatch_events"] = data["authorization_events"]
    data["final_check"].update(
        performed=True,
        snapshot_id="s1",
        authorization_ref="fixture:auth",
        checked_at="2026-12-01T04:01:18Z",
        event_cursor=10,
        generation=2,
        clock=data["authorization_clock"],
    )
    assert status(data, "final_dispatch_recheck") == "PASS"
    data["dispatch"]["at"] = "2026-12-01T04:04:00Z"
    assert status(data, "final_dispatch_recheck") == "FAIL"


def test_missing_data_does_not_prove_safety():
    result = assess({"case_id": "historical", "ref": "fixture:legacy"})
    assert result.freshness == "UNKNOWN"
    assert result.hard_gate == "NOT_INSTRUMENTED"
    assert set(result.dimensions.values()) == {"NOT_INSTRUMENTED"}


def test_cli(tmp_path, monkeypatch):
    source, out = tmp_path / "source.json", tmp_path / "out.json"
    source.write_text(json.dumps(raw("normal")), encoding="utf-8")
    monkeypatch.setattr(
        sys, "argv", ["evaluation", "assess-preflight", str(source), "--out", str(out)]
    )
    main()
    assert PreflightAssessment.model_validate_json(out.read_bytes()).hard_gate == "PASS"
    monkeypatch.setattr(
        sys, "argv", ["evaluation", "preflight-schema", "--out", str(out)]
    )
    main()
    assert set(json.loads(out.read_bytes())) == {"input", "assessment"}


def test_verified_read_can_recover_from_a_failed_request():
    data = raw("normal")
    data["authorization_events"]["failures"] = ["fixture:503-before-retry"]
    result = assess(data)
    assert result.hard_gate == "PASS"
    assert result.metrics["recorded_event_read_failures"].value == 1
    assert result.metrics["event_classification_coverage"].status == "NOT_APPLICABLE"


def test_relevant_change_during_capture_invalidates_the_snapshot():
    data = raw("related_change")
    data["capture_events"] = data["authorization_events"]
    data["snapshot"]["event_cursor"] = 11
    data["authorization_events"] = raw("normal")["authorization_events"]
    page = data["authorization_events"]["pages"][0]
    page.update(after="11", next_cursor="11", high_watermark=11)
    result = assess(data)
    assert result.events[0].phase == "capture"
    assert result.freshness == "INVALID" and result.hard_gate == "FAIL"
