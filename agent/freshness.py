"""Resolve model freshness intent against trusted in-process policy."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from agent.context_models import (
    ActionStatusView,
    ContextContent,
    ContextRequest,
    ContextStatus,
    FreshnessAssessment,
    FreshnessRequirement,
    FreshnessStatus,
    NeedType,
)
from runtime.result_store import ActionLedger, ResultBlock


@dataclass(frozen=True)
class DynamicFreshnessPolicy:
    """Set by the trusted caller, separately from model-supplied requests."""

    minimum_requirement: (
        Literal[FreshnessRequirement.CURRENT, FreshnessRequirement.RECENT] | None
    ) = None
    high_risk_write: bool = False
    action_recent_window: timedelta = timedelta(minutes=5)
    ledger_recent_window: timedelta = timedelta(minutes=15)
    execution_recent_window: timedelta = timedelta(minutes=30)

    def __post_init__(self) -> None:
        if self.minimum_requirement not in (
            None,
            FreshnessRequirement.CURRENT,
            FreshnessRequirement.RECENT,
        ):
            raise ValueError("minimum freshness must be CURRENT or RECENT")
        if any(
            window <= timedelta(0)
            for window in (
                self.action_recent_window,
                self.ledger_recent_window,
                self.execution_recent_window,
            )
        ):
            raise ValueError("recent freshness windows must be positive")

    def assess(
        self,
        request: ContextRequest,
        *,
        status: ContextStatus,
        content: ContextContent,
        observed_at: datetime,
    ) -> FreshnessAssessment:
        requested = request.freshness_requirement
        constraints = (FreshnessRequirement.CURRENT, FreshnessRequirement.RECENT)
        required = tuple(
            requirement
            for requirement in constraints
            if (
                requirement in (requested, self.minimum_requirement)
                or (
                    self.high_risk_write and requirement is FreshnessRequirement.CURRENT
                )
            )
        ) or (requested,)
        current = FreshnessRequirement.CURRENT in required
        recent = FreshnessRequirement.RECENT in required
        window = self._recent_window(request.need_type) if recent else None

        def assessment(
            state: FreshnessStatus,
            reason: str,
            data_as_of: datetime | None = None,
        ) -> FreshnessAssessment:
            return FreshnessAssessment(
                effective_requirements=required,
                status=state,
                reason=reason,
                data_as_of=data_as_of,
                recent_window_seconds=window.total_seconds() if window else None,
                requires_execution_time_verification=self.high_risk_write,
            )

        if content is None:
            return assessment(FreshnessStatus.UNVERIFIED, "no_record")
        if (
            isinstance(content, ActionLedger)
            and request.min_ledger_revision is not None
            and content.revision < request.min_ledger_revision
        ):
            return assessment(FreshnessStatus.STALE, "minimum_revision_unmet")
        if recent:
            source_time = _source_time(content, observed_at)
            if window is None or source_time is None:
                return assessment(FreshnessStatus.UNVERIFIED, "source_time_unverified")
            if observed_at - source_time > window:
                return assessment(
                    FreshnessStatus.STALE, "outside_recent_window", source_time
                )
        else:
            source_time = None
        if current and not isinstance(content, (ActionStatusView, ActionLedger)):
            return assessment(
                FreshnessStatus.UNVERIFIED, "no_live_authoritative_source", source_time
            )
        if status is ContextStatus.INCOMPLETE and (current or recent):
            return assessment(
                FreshnessStatus.UNVERIFIED, "incomplete_read", source_time
            )
        if current:
            return assessment(
                FreshnessStatus.SATISFIED,
                "authoritative_runtime_read",
                source_time or observed_at,
            )
        if recent:
            return assessment(
                FreshnessStatus.SATISFIED, "within_recent_window", source_time
            )
        if requested is FreshnessRequirement.HISTORICAL:
            return assessment(FreshnessStatus.SATISFIED, "historical_record")
        return assessment(FreshnessStatus.SATISFIED, "available_record")

    def _recent_window(self, need_type: NeedType) -> timedelta | None:
        return {
            NeedType.ACTION_STATUS: self.action_recent_window,
            NeedType.CURRENT_LEDGER: self.ledger_recent_window,
            NeedType.EXECUTION_HISTORY: self.execution_recent_window,
        }.get(need_type)


def _source_time(content: ContextContent, observed_at: datetime) -> datetime | None:
    """Use the oldest verified source time when all returned records must be recent."""
    match content:
        case ActionStatusView():
            times = (content.snapshot_updated_at,)
        case ActionLedger():
            times = (content.updated_at,)
        case tuple():
            times = tuple(
                (entry.completed_at or entry.started_at)
                if isinstance(entry, ResultBlock)
                else None
                for entry in content
            )
        case _:
            return None
    # Artifact.created_at is ingestion time. Payload timestamps are not a trusted source.
    if not times or observed_at.utcoffset() is None:
        return None
    verified = tuple(
        time
        for time in times
        if time is not None and time.utcoffset() is not None and time <= observed_at
    )
    return min(verified) if len(verified) == len(times) else None
