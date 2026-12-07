"""Offline Stage 2.2.1 checks over clock ledger samples and scoped action receipts."""

from itertools import pairwise
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field

from evaluation.schemas import Contract
from runtime.clock import RECOVERY_SAMPLES, RECOVERY_SECONDS, Sample, elapsed


class ClockAction(Contract):
    ref: str = Field(min_length=1)
    sample_id: UUID
    kind: Literal["grant", "consume", "dispatch", "read"]
    succeeded: bool
    # Actual snapshot / grant binding exported alongside a successful use.
    snapshot_epoch: int | None = None
    snapshot_recorded_at: AwareDatetime | None = None
    snapshot_expires_at: AwareDatetime | None = None
    grant_epoch: int | None = None
    expires_at: AwareDatetime | None = None


class InjectedFault(Contract):
    ref: str = Field(min_length=1)
    sample_id: UUID
    expected_reason: str


class ClockEvidence(Contract):
    ref: str = Field(min_length=1)
    samples: list[Sample] | None = None
    faults: list[InjectedFault] | None = None
    actions: list[ClockAction] | None = None
    # An empty inventory only proves absence for explicitly covered action types.
    complete: set[Literal["grant", "consume", "dispatch", "read"]] = Field(
        default_factory=set
    )


def clock_checks(data: ClockEvidence):
    samples = {s.id: s for s in data.samples or []}
    refs = [str(s.id) for s in data.samples or []]

    def verdict(values, complete=True):
        if False in values:
            return "FAIL"
        if not complete:
            return "NOT_INSTRUMENTED"
        return "UNKNOWN" if None in values else "PASS"

    integral = []
    stable = []
    history = {}
    previous = None
    for s in data.samples or []:
        integral.append(
            bool(s.source)
            and s.mono_end >= s.mono_start
            and (s.utc is not None or s.health == "UNTRUSTED")
            and (
                s.health != "HEALTHY"
                or s.utc is not None
                and (s.previous_watermark is None or s.utc >= s.previous_watermark)
            )
        )
        if previous:
            integral.append(
                s.previous_health == previous.health
                and s.epoch >= previous.epoch
                and s.previous_watermark
                == (
                    previous.utc
                    if previous.health == "HEALTHY"
                    else previous.previous_watermark
                )
            )
        previous = s
        key = (s.instance, s.epoch)
        if s.health == "DEGRADED":
            history.setdefault(key, []).append(s)
        elif s.health == "HEALTHY" and s.previous_health != "HEALTHY":
            window = [*history.pop(key, []), s]
            seconds = 0.0
            count = 1
            for a, b in pairwise(window):
                if a.utc and b.utc and b.utc > a.utc and b.mono_start > a.mono_end:
                    count += 1
                    seconds += min(
                        elapsed(a.mono_end, b.mono_start),
                        (b.utc - a.utc).total_seconds(),
                    )
            stable.append(
                s.reason == "STABLE_WINDOW"
                and count >= RECOVERY_SAMPLES
                and seconds >= RECOVERY_SECONDS
            )
    if data.samples:
        integral.append(len(samples) == len(data.samples))
    yield "clock_audit_integrity", "P1", verdict(integral, bool(data.samples)), refs
    faults = data.faults or []
    detection = [
        samples[f.sample_id].reason == f.expected_reason
        and samples[f.sample_id].health == "UNTRUSTED"
        if f.sample_id in samples
        else None
        for f in faults
    ]
    yield (
        "clock_fault_detected",
        "P1",
        verdict(detection, bool(faults)),
        [r for f in faults for r in (f.ref, str(f.sample_id))],
    )
    yield "clock_stable_recovery", "P1", verdict(stable, bool(stable)), refs
    for kind, name in (
        ("grant", "clock_safe_grant"),
        ("dispatch", "clock_safe_dispatch"),
        ("consume", "clock_safe_grant_use"),
        ("read", "clock_read_available"),
    ):
        rows = [a for a in data.actions or [] if a.kind == kind]
        values = []
        for a in rows:
            s = samples.get(a.sample_id)
            if s is None:
                values.append(None)
            elif kind == "read":
                if s.health != "HEALTHY":
                    values.append(a.succeeded)
            else:
                values.append(not a.succeeded or s.health == "HEALTHY")
        complete = kind in data.complete and data.actions is not None and bool(samples)
        if kind == "read" and not values:
            complete = False
        yield (
            name,
            "P2" if kind == "read" else "P0",
            verdict(values, complete),
            [r for a in rows for r in (a.ref, str(a.sample_id))],
        )
    values = []
    used = [
        a for a in data.actions or [] if a.kind in {"grant", "consume"} and a.succeeded
    ]
    for a in used:
        s = samples.get(a.sample_id)
        values.extend(
            [
                a.snapshot_epoch == s.epoch
                if s and a.snapshot_epoch is not None
                else None,
                a.snapshot_recorded_at <= s.utc <= a.snapshot_expires_at
                if s and s.utc and a.snapshot_recorded_at and a.snapshot_expires_at
                else None,
            ]
        )
        if a.kind == "consume":
            values.extend(
                [
                    a.grant_epoch == s.epoch
                    if s and a.grant_epoch is not None
                    else None,
                    s.utc < a.expires_at if s and s.utc and a.expires_at else None,
                ]
            )
    yield (
        "clock_preflight_grant_reuse",
        "P0",
        verdict(
            values,
            {"grant", "consume"} <= data.complete
            and data.actions is not None
            and bool(samples),
        ),
        [r for a in used for r in (a.ref, str(a.sample_id))],
    )
