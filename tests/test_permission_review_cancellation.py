"""Exercise review cancellation at the real PostgreSQL commit boundary."""

import asyncio
from uuid import UUID

import pytest
from clock_timeline import clock_for
from sqlalchemy.exc import OperationalError
from test_preflight_investigation_finding import finding, start, wrap

from agent.permission_review import permission_reviewer
from evaluation.permission_experiment import mock_reviewer, prepare
from runtime.models import PermissionStateRow
from runtime.permission_models import Result

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def pending_review(database):
    _, sessions = database
    lab = await prepare(sessions, clock=clock_for(sessions))
    await lab.permissions.initialize(lab.task, lab.demand)
    pending = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert pending.outcome == "INVESTIGATION_REQUIRED" and pending.request_id
    return lab, pending


async def challenge(lab, request):
    return await lab.runtime._run(
        lambda session: session.get_one(PermissionStateRow, lab.task).state[
            "challenges"
        ][str(request.request_id)]
    )


@pytest.mark.parametrize("adapter", [False, True])
async def test_cancelled_reviewer_releases_request_for_retry(pending_review, adapter):
    lab, request = pending_review
    control = lab.permissions
    entered = asyncio.Event()
    before = await control.audit(lab.task)

    async def block():
        entered.set()
        await asyncio.Future()

    async def reviewer(context, read):
        await block()

    class Provider:
        def bind_tools(self, *_args, **_kwargs):
            return self

        async def ainvoke(self, _messages):
            await block()

    callback = permission_reviewer(Provider()) if adapter else reviewer
    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, callback)
    )
    await asyncio.wait_for(entered.wait(), 5)
    assert (await challenge(lab, request))["status"] == "REVIEWING"
    running.cancel("external cancellation")
    with pytest.raises(asyncio.CancelledError, match="external cancellation"):
        await running

    state = await challenge(lab, request)
    assert state["status"] == "PENDING" and state["result"] is None
    after = await control.audit(lab.task)
    assert after["grants"] == before["grants"]
    assert [e["type"] for e in after["events"][len(before["events"]) :]] == [
        "INVESTIGATION_ROUTED"
    ]
    result = await control.review_request(lab.task, request.request_id, mock_reviewer())
    assert result.outcome == "APPROVED" and result.grant_id


async def test_repeated_cancellation_waits_for_cleanup(pending_review, monkeypatch):
    lab, request = pending_review
    control = lab.permissions
    reviewer_started, cleanup_started, release = (
        asyncio.Event(),
        asyncio.Event(),
        asyncio.Event(),
    )
    recover = control._recover_cancelled_review

    async def delayed_cleanup(*args):
        cleanup_started.set()
        await release.wait()
        await recover(*args)

    async def block(context, read):
        reviewer_started.set()
        await asyncio.Future()

    async def unexpected(context, read):
        pytest.fail("Competing call entered the reviewer")

    monkeypatch.setattr(control, "_recover_cancelled_review", delayed_cleanup)
    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, block)
    )
    try:
        await asyncio.wait_for(reviewer_started.wait(), 5)
        assert (
            await control.review_request(lab.task, request.request_id, unexpected)
        ).reason == "REVIEW_IN_PROGRESS"
        running.cancel("original cancellation")
        await asyncio.wait_for(cleanup_started.wait(), 5)
        running.cancel("second cancellation")
        await asyncio.sleep(0)
        assert not running.done()
        assert (
            await control.review_request(lab.task, request.request_id, unexpected)
        ).reason == "REVIEW_IN_PROGRESS"
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError, match="original cancellation"):
        await running
    assert (await challenge(lab, request))["status"] == "PENDING"
    assert (
        await control.review_request(lab.task, request.request_id, mock_reviewer())
    ).outcome == "APPROVED"


async def test_cancel_while_routing_commit_is_unconfirmed(pending_review, monkeypatch):
    lab, request = pending_review
    control = lab.permissions
    routed, release = asyncio.Event(), asyncio.Event()
    original_run = lab.runtime._run

    async def lose_route_ack(work):
        result = await original_run(work)
        if (
            isinstance(result, tuple)
            and isinstance(result[0], tuple)
            and not routed.is_set()
        ):
            routed.set()
            await release.wait()
            raise OperationalError(
                None, None, RuntimeError("lost routing acknowledgement")
            )
        return result

    async def unexpected(context, read):
        pytest.fail("Cancelled call invoked the reviewer")

    monkeypatch.setattr(lab.runtime, "_run", lose_route_ack)
    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, unexpected)
    )
    try:
        await asyncio.wait_for(routed.wait(), 5)
        assert (await challenge(lab, request))["status"] == "REVIEWING"
        running.cancel()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert (await challenge(lab, request))["status"] == "PENDING"
    assert (
        await control.review_request(lab.task, request.request_id, mock_reviewer())
    ).outcome == "APPROVED"


async def test_cancelled_review_joins_committing_evidence_reads(
    pending_review, monkeypatch
):
    lab, request = pending_review
    control = lab.permissions
    read_committed, release, recovering = (asyncio.Event() for _ in range(3))
    original_run = lab.runtime._run
    recover = control._recover_cancelled_review

    async def delay_read(work):
        result = await original_run(work)
        if (
            isinstance(result, tuple)
            and isinstance(result[0], dict)
            and "excerpt" in result[0]
        ):
            read_committed.set()
            await release.wait()
        return result

    async def observed_cleanup(*args):
        recovering.set()
        await recover(*args)

    monkeypatch.setattr(lab.runtime, "_run", delay_read)
    monkeypatch.setattr(control, "_recover_cancelled_review", observed_cleanup)
    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, mock_reviewer())
    )
    try:
        await asyncio.wait_for(read_committed.wait(), 5)
        running.cancel()
        await asyncio.wait_for(recovering.wait(), 5)
        assert (await challenge(lab, request))["status"] == "REVIEWING"
        assert not running.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert (await challenge(lab, request))["status"] == "PENDING"
    audit = await control.audit(lab.task)
    assert not audit["grants"]
    assert sum(e["type"] == "INVESTIGATION_ARTIFACT_READ" for e in audit["events"]) == 1


@pytest.mark.parametrize("ack_lost", [False, True])
async def test_cancel_after_final_commit_preserves_grant(
    pending_review, monkeypatch, ack_lost
):
    lab, request = pending_review
    control = lab.permissions
    committed, release = asyncio.Event(), asyncio.Event()
    original_run = lab.runtime._run

    async def delayed_ack(work):
        value = await original_run(work)
        if (
            isinstance(value, tuple)
            and isinstance(value[0], Result)
            and value[0].grant_id
            and not value[0].replayed
        ):
            committed.set()
            await release.wait()
            if ack_lost:
                raise OperationalError(
                    None, None, RuntimeError("lost commit acknowledgement")
                )
        return value

    monkeypatch.setattr(lab.runtime, "_run", delayed_ack)
    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, mock_reviewer())
    )
    try:
        await asyncio.wait_for(committed.wait(), 5)
        before = await control.audit(lab.task)
        assert len(before["grants"]) == 1
        running.cancel("final response cancelled")
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError, match="final response cancelled"):
        await running
    state = await challenge(lab, request)
    assert state["status"] == "FINAL" and state["result"]["outcome"] == "APPROVED"
    assert await control.audit(lab.task) == before
    replay = await control.review_request(lab.task, request.request_id, mock_reviewer())
    assert replay.replayed and str(replay.grant_id) == before["grants"][0]["grant_id"]


async def test_cleanup_retry_does_not_reset_a_newer_route(pending_review, monkeypatch):
    lab, request = pending_review
    control = lab.permissions
    started, reset_committed, lose_ack, next_started, finish_next = (
        asyncio.Event() for _ in range(5)
    )
    original_run = lab.runtime._run

    async def lose_reset_ack(work):
        result = await original_run(work)
        if work.__name__ == "reset" and not reset_committed.is_set():
            reset_committed.set()
            await lose_ack.wait()
            raise OperationalError(
                None, None, RuntimeError("lost reset acknowledgement")
            )
        return result

    async def abandoned(context, read):
        started.set()
        await asyncio.Future()

    async def retry(context, read):
        next_started.set()
        await finish_next.wait()
        return await mock_reviewer()(context, read)

    monkeypatch.setattr(lab.runtime, "_run", lose_reset_ack)
    first = asyncio.create_task(
        control.review_request(lab.task, request.request_id, abandoned)
    )
    await asyncio.wait_for(started.wait(), 5)
    first.cancel()
    await asyncio.wait_for(reset_committed.wait(), 5)
    second = asyncio.create_task(
        control.review_request(lab.task, request.request_id, retry)
    )
    try:
        await asyncio.wait_for(next_started.wait(), 5)
        lose_ack.set()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert (await challenge(lab, request))["status"] == "REVIEWING"
    finally:
        lose_ack.set()
        finish_next.set()
    assert (await second).outcome == "APPROVED"


async def test_cancelled_finding_keeps_receipt_and_retry_has_fresh_route(
    clock_database,
):
    lab, truth, request, _ = await start(clock_database, "a")
    control = lab.permissions
    entered = asyncio.Event()
    receipts = []
    readers = []

    async def abandoned(context, read):
        ref = UUID(context["event_review"]["finding_artifacts"][0]["artifact_id"])
        receipts.append(await read(ref, tool_call_id="cancelled-read"))
        readers.append((read, ref))
        entered.set()
        await asyncio.Future()

    async def retry(context, read):
        prior_read, ref = readers[0]
        with pytest.raises(PermissionError, match="REVIEW_CONTEXT_NO_LONGER_CURRENT"):
            await prior_read(ref)
        return wrap(context, await finding(context, read, truth["expected_finding"]))

    running = asyncio.create_task(
        control.review_request(lab.task, request.request_id, abandoned)
    )
    await asyncio.wait_for(entered.wait(), 5)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    audit = await control.audit(lab.task)
    assert not audit["grants"]
    result = await control.review_request(lab.task, request.request_id, retry)
    assert result.reason == "EVENT_IRRELEVANCE_ACCEPTED_REAUTHORIZE"
    assert (
        await control.verify_read_receipt(
            receipts[0].receipt_id,
            task_id=lab.task,
            request_id=request.request_id,
            challenge_id=request.challenge_id,
            principal=lab.investigator,
        )
        == "VALID"
    )


async def test_reviewer_timeout_remains_a_final_fail_closed_result(
    pending_review, monkeypatch
):
    lab, request = pending_review
    control = lab.permissions
    monkeypatch.setattr(control, "_review_timeout", 0.01)

    async def block(context, read):
        await asyncio.Future()

    result = await control.review_request(lab.task, request.request_id, block)
    assert (result.outcome, result.reason) == (
        "NEED_MORE_EVIDENCE",
        "REVIEW_FAILED_OR_INVALID",
    )
    assert (await challenge(lab, request))["status"] == "FINAL"
    assert not (await control.audit(lab.task))["grants"]


async def test_authorize_without_reviewer_leaves_challenge_pending(pending_review):
    lab, request = pending_review
    assert (await challenge(lab, request))["status"] == "PENDING"
    replay = await lab.permissions.authorize_attempt(lab.task, lab.attempt)
    assert replay.replayed and replay.request_id == request.request_id
    audit = await lab.permissions.audit(lab.task)
    assert not audit["grants"]
    assert not any(e["type"].startswith("INVESTIGATION_") for e in audit["events"])
