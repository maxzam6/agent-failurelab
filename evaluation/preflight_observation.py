"""Check bounded event reads and derive relevance from registered resource relationships."""

from collections import Counter
from dataclasses import dataclass

from evaluation.event_delivery import page_start
from evaluation.observation_schema import ChangeEvent
from evaluation.preflight_schema import (
    CoverageRead,
    EventRead,
    Registration,
    Relevance,
    Request,
    ResourceRule,
)

Identity = tuple[str, str, str]


@dataclass(frozen=True)
class Scope:
    rules: dict[Identity, ResourceRule]
    watched: dict[Identity, set[str]]

    def classify(
        self, event: ChangeEvent, environment: str
    ) -> tuple[Relevance, str, ResourceRule | None]:
        key = (environment, *event.identity)
        rule = self.rules.get(key)
        if (
            not rule
            or event.source != rule.source
            or event.event_type not in rule.event_types
        ):
            return "UNKNOWN", "Unregistered resource, event type or producer", rule
        actual = {
            field
            for field in event.before_state.keys() & event.after_state.keys()
            if type(event.before_state[field]) is not type(event.after_state[field])
            or event.before_state[field] != event.after_state[field]
        }
        if (
            event.before_state.keys() != event.after_state.keys()
            or not actual
            or sorted(actual) != sorted(event.changed_fields)
        ):
            return (
                "UNKNOWN",
                "Event field list conflicts with before and after evidence",
                rule,
            )
        if rule.relation == "INDEPENDENT":
            return (
                "IRRELEVANT",
                "Registry declares this resource independent of the operation",
                rule,
            )
        if actual & self.watched[key]:
            return (
                "RELEVANT",
                "Change intersects contract or registered dependency fields",
                rule,
            )
        if rule.field_scope_complete:
            return (
                "IRRELEVANT",
                "Fields are outside the complete registered operation scope",
                rule,
            )
        return (
            "UNKNOWN",
            "Registry does not establish that these fields are independent",
            rule,
        )


def registered_scope(registration: Registration, request: Request) -> Scope | None:
    contract = registration.contract
    rules = {rule.resource.key: rule for rule in registration.resources}
    if (
        contract.target != request.target
        or contract.operation != request.operation
        or len(rules) != len(registration.resources)
        or any(key[0] != request.target.environment_id for key in rules)
    ):
        return None
    watched = {
        key: set(rule.watched_fields)
        for key, rule in rules.items()
        if rule.relation == "IN_SCOPE"
    }
    if not any(
        effect.kind == "DIRECT_CHANGE" and effect.resource == request.target
        for effect in contract.effects
    ):
        return None
    for effect in contract.effects:
        key = effect.resource.key
        if key not in watched or not effect.fields:
            return None
        watched[key].update(field.name for field in effect.fields)
    if any(not fields for fields in watched.values()):
        return None
    return Scope(rules, watched)


@dataclass(frozen=True)
class Window:
    complete: bool | None
    reason: str
    events: tuple[ChangeEvent, ...] = ()


def inspect_window(
    read: EventRead | None, environment: str | None, start: int | None, end: int | None
) -> Window:
    if read is None or environment is None or start is None or end is None:
        return Window(None, "Cursor boundary, environment or event export unavailable")
    if read.environment_id != environment or end < start:
        return Window(
            False, "Read is outside the trusted environment or cursor interval"
        )

    events = read.events or []
    ids = Counter(event.event_id for event in events)
    positions = Counter(event.sequence for event in events)
    known = tuple(
        event
        for event in events
        if start < event.sequence <= end
        and ids[event.event_id] == positions[event.sequence] == 1
    )
    if read.events is None or read.pages is None:
        return Window(
            False if read.failures else None,
            "No complete bounded read accompanies the recorded failure"
            if read.failures
            else "Successful bounded pages and authoritative events are required",
            known,
        )
    if not read.pages:
        return Window(False, "Read inventory contains no successful page", known)
    if (
        len(events) != end - start
        or any(event.sequence != start + index for index, event in enumerate(events, 1))
        or len(ids) != len(events)
    ):
        return Window(
            False,
            "Authoritative event inventory has missing, duplicated or unordered records",
            known,
        )
    cursor = read.pages[0].after
    if cursor not in {str(start), f"{start}:{end}"}:
        return Window(
            False, "First page did not resume from the recorded cursor", known
        )
    checked_payloads = True
    for index, page in enumerate(read.pages, 1):
        if (
            page.after != cursor
            or page.high_watermark != end
            or page_start(page) is None
            or not page.has_more
            and index != len(read.pages)
        ):
            return Window(
                False,
                "Page chain has a gap, repeat, malformed cursor or wrong watermark",
                known,
            )
        checked_payloads &= page.payloads_match is True
        cursor = page.next_cursor
    if read.pages[-1].has_more or cursor != str(end):
        return Window(
            False,
            "Page export did not reach the independently recorded watermark",
            known,
        )
    if not checked_payloads:
        return Window(
            None, "Page payloads were not verified against authoritative events", known
        )
    return Window(
        True,
        "Pages reached the fixed watermark and matched authoritative events",
        known,
    )


@dataclass(frozen=True)
class CoverageResult:
    complete: bool | None
    unchanged: bool | None
    covered: int
    required: int
    reason: str


def inspect_coverage(
    data: CoverageRead | None, scope: Scope | None, environment: str | None
) -> CoverageResult:
    required = len(scope.watched) if scope else 0
    if not data or not scope or not environment:
        return CoverageResult(
            None, None, 0, required, "Coverage export or registered scope unavailable"
        )
    if data.environment_id != environment:
        return CoverageResult(
            False, False, 0, required, "Coverage belongs to a different environment"
        )
    if data.captured is None or data.rechecked is None:
        return CoverageResult(
            None, None, 0, required, "Coverage is required at capture and recheck"
        )

    def index(rows):
        return {(environment, *row.identity): row for row in rows}

    before, after = index(data.captured), index(data.rechecked)
    if len(before) != len(data.captured) or len(after) != len(data.rechecked):
        return CoverageResult(
            False, False, 0, required, "Coverage identifies a resource more than once"
        )
    covered = 0
    unchanged: bool | None = True
    for key in scope.watched:
        first, last = before.get(key), after.get(key)
        if not first or not last:
            unchanged = False
            continue
        rule = scope.rules[key]
        first_signature = (
            first.coverage_status,
            set(first.supported_event_types),
            first.observation_source,
            first.version,
        )
        last_signature = (
            last.coverage_status,
            set(last.supported_event_types),
            last.observation_source,
            last.version,
        )
        if first_signature != last_signature:
            unchanged = False
        if all(
            row.coverage_status == "COMPLETE_WITHIN_CONTRACT"
            and row.observation_source == rule.source
            and set(rule.event_types) <= set(row.supported_event_types)
            for row in (first, last)
        ):
            covered += 1
    return CoverageResult(
        covered == required,
        unchanged,
        covered,
        required,
        "Compare required resources, event types, producers and coverage revisions at both reads",
    )
