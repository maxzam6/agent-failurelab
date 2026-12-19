"""Exercise one-shot launch and approval gates without a model or Sandbox write."""

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from agent.dashboard_lab import ContinueRun, DashboardLab, StartRun


@pytest.fixture
def lab(monkeypatch, tmp_path):
    monkeypatch.setenv("FAILURELAB_DASHBOARD_RUNS", str(tmp_path))
    monkeypatch.setenv("FAILURELAB_DASHBOARD_SCENARIO", "CANARY_R1")
    monkeypatch.setenv("FAILURELAB_ENVIRONMENT_ID", "autonomous-canary-isolated")
    monkeypatch.setenv(
        "RUNTIME_DATABASE_URL",
        "postgresql+psycopg://local@127.0.0.1/af_sandbox_dashboard01",
    )
    monkeypatch.setenv("DEEPSEEK_API_KEY", "test-provider-config")
    monkeypatch.setenv("FAILURELAB_OPERATOR_TOKENS_JSON", "test-sensitive")
    instance = DashboardLab(Mock())
    monkeypatch.setattr(instance, "_database_preflight", AsyncMock())
    monkeypatch.setattr(
        instance, "_git", lambda *args: "a" * 40 if args[0] == "rev-parse" else ""
    )
    return instance


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_canary_uses_fixed_runner_and_rejects_repeat(lab, monkeypatch):
    env = ("autonomous-canary-isolated",)
    launch = Mock()
    monkeypatch.setattr(lab, "_launch", launch)
    with pytest.raises(HTTPException, match="outside"):
        await lab.start(StartRun(scenario="CANARY_R1"), ("other",))
    with pytest.raises(HTTPException, match="does not match"):
        await lab.start(StartRun(scenario="ROLLBACK_R3"), env)
    assert lab.view(env)["status"] == "READY"
    await lab.start(StartRun(scenario="CANARY_R1"), env)
    args = launch.call_args.args[1]
    assert args[:2] == ["-m", "evaluation.autonomous_canary_e2e"]
    assert args[-2:] == ["--expected-sha", "a" * 40]
    assert "FAILURELAB_OPERATOR_TOKENS_JSON" not in lab._environment()
    with pytest.raises(HTTPException, match="already been started"):
        await lab.start(StartRun(scenario="CANARY_R1"), env)
    launch.assert_called_once()


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_r3_requires_actual_approval_and_matching_grant(lab, monkeypatch):
    lab.profile = "ROLLBACK_R3"
    env = ("autonomous-canary-isolated",)
    _, folder, _ = lab.configuration()
    (folder / "artifacts").mkdir(parents=True)
    ids = [uuid4() for _ in range(4)]
    (folder / "artifacts" / "proposal-summary.json").write_text(
        json.dumps(
            {
                "investigation": {
                    "task_id": str(ids[0]),
                    "capture_artifact_id": str(ids[1]),
                    "ledger_revision": 4,
                },
                "prepare_and_proposal": {
                    "proposal_id": str(ids[2]),
                    "status": "PREPARED",
                    "execution_authorization": "NOT_GRANTED",
                    "formal_host_expires_at": (
                        datetime.now(UTC) + timedelta(seconds=90)
                    ).isoformat(),
                    "authoritative_operation": {
                        "actual_risk": "R3",
                        "required_authorization": "HUMAN_APPROVAL",
                        "operation_fingerprint": "b" * 64,
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    lab._save(folder, "AWAITING_APPROVAL")
    launch = Mock()
    monkeypatch.setattr(lab, "_launch", launch)
    monkeypatch.setattr(lab, "command", lambda name: folder / "execute.py")
    command = ContinueRun(grant_id=ids[3])
    with pytest.raises(HTTPException, match="not approved"):
        await lab.continue_run(
            command, env, inspect=AsyncMock(return_value={"status": "REJECTED"})
        )

    binding = {
        "task_id": str(ids[0]),
        "capture_artifact_id": str(ids[1]),
        "environment_id": lab.environment,
        "ledger_revision": 4,
        "operation_fingerprint": "b" * 64,
    }
    approve = AsyncMock(
        return_value={"status": "APPROVED", "proposal": {"capture_binding": binding}}
    )
    monkeypatch.setattr(lab, "_approved_grant", AsyncMock(return_value=None))
    with pytest.raises(HTTPException, match="does not match"):
        await lab.continue_run(command, env, inspect=approve)
    launch.assert_not_called()
    assert not (folder / "continuation.started").exists()

    monkeypatch.setattr(lab, "_approved_grant", AsyncMock(return_value=ids[3]))
    binding["ledger_revision"] = 5
    with pytest.raises(HTTPException, match="does not match"):
        await lab.continue_run(command, env, inspect=approve)
    launch.assert_not_called()
    binding["ledger_revision"] = 4
    await lab.continue_run(command, env, inspect=approve)
    options = launch.call_args.args[1]
    assert options[options.index("--expected-proposal-id") + 1] == str(ids[2])
    assert options[options.index("--grant-id") + 1] == str(ids[3])
    with pytest.raises(HTTPException, match="already submitted"):
        await lab.continue_run(command, env, inspect=approve)
    launch.assert_called_once()


def test_workers_share_preflight_target_and_limit_credentials(lab, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://invalid.example/another")
    env = lab._environment()
    assert env["DATABASE_URL"] == env["RUNTIME_DATABASE_URL"] == lab.database_url
    assert env["OPENAI_API_KEY"] == "test-provider-config"
    executor_env = lab._environment(continuation=True)
    assert "OPENAI_API_KEY" not in executor_env
    assert "DEEPSEEK_API_KEY" not in executor_env


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_preflight_consistent_with_start(lab, monkeypatch):
    env = (lab.environment,)
    assert (await lab.status(env))["status"] == "READY"
    monkeypatch.setattr(lab, "_git", lambda *args: "changed")
    status = await lab.status(env)
    assert status["status"] == "BLOCKED"
    with pytest.raises(HTTPException) as rejected:
        await lab.start(StartRun(scenario="CANARY_R1"), env)
    assert rejected.value.detail == status["reason"]
    assert not lab.configuration()[1].exists()


def test_usage_and_uncertain_outcome_are_scoped_and_fail_closed(lab):
    env = (lab.environment,)
    _, folder, _ = lab.configuration()
    artifacts = folder / "artifacts"
    artifacts.mkdir(parents=True)
    lab._save(folder, "VERIFIED")
    usage = {"requests": 3, "input_tokens": 123, "output_tokens": 51}
    path = artifacts / "provider-usage.json"
    path.write_text(json.dumps({**usage, "private": "hidden"}))
    view = lab.view(env)
    assert view["usage"] == usage
    assert view["status"] == "STOPPED"
    assert view["reason"] == "REVIEW_VERIFICATION_RECEIPTS"
    assert lab.view(("other",)) == {"status": "DISABLED"}
    path.write_text("[]")
    assert "usage" not in lab.view(env)
    lab._save(folder, "STOPPED", "RUNNER_EXITED")
    (artifacts / "dispatch.json").write_text('{"status":"UNKNOWN_OUTCOME"}')
    assert "manually" in lab.view(env)["reason"]


@pytest.mark.anyio
@pytest.mark.parametrize("anyio_backend", ["asyncio"])
async def test_approved_grant_round_trip_from_runtime(database, monkeypatch):
    import httpx
    from test_phase4_first_scripted_repair import _bootstrap_real_sandbox
    from test_phase22_security_closure import OP_HEADER

    from agent.dashboard_lab import ProposalSummary

    async for fx in _bootstrap_real_sandbox(database, monkeypatch, approve=False):
        host = fx["host"]
        task = fx["case"].request.task_id
        pid = fx["proposal_id"]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=fx["app"]), base_url="http://host"
        ) as client:
            path = f"/tasks/{task}/repair-proposals/{pid}"
            detail = (await client.get(path, headers=OP_HEADER)).json()
            summary = ProposalSummary(
                task_id=task,
                proposal_id=pid,
                capture_artifact_id=detail["proposal"]["capture_binding"][
                    "capture_artifact_id"
                ],
                operation_fingerprint=detail["authoritative_operation"][
                    "operation_fingerprint"
                ],
                ledger_revision=fx["case"].request.ledger_revision,
                expires_at=datetime.fromisoformat(detail["expires_at"]),
            )
            ui = DashboardLab(host.store)
            assert ui.environment is not None
            assert await ui._approved_grant(summary) is None
            result = await client.post(
                path + "/decision",
                headers=OP_HEADER,
                json={
                    "version": fx["proposal_version"],
                    "decision": "APPROVED",
                    "reason": "Test operator approval",
                },
            )
            assert result.json()["grant_id"]
            assert str(await ui._approved_grant(summary)) == result.json()["grant_id"]
            assert (
                await ui._approved_grant(
                    summary.model_copy(update={"capture_artifact_id": uuid4()})
                )
                is None
            )
            assert (
                await ui._approved_grant(
                    summary.model_copy(update={"operation_fingerprint": "a" * 64})
                )
                is None
            )
            monkeypatch.setattr(
                ui,
                "view",
                lambda env, current=summary: {
                    "status": "AWAITING_APPROVAL",
                    "proposal": current,
                },
            )
            assert (await ui.status((ui.environment,)))["status"] == "APPROVED"
            await client.post(
                path + "/revoke",
                headers=OP_HEADER,
                json={"reason": "Close test approval"},
            )
            assert await ui._approved_grant(summary) is None
            assert (await ui.status((ui.environment,)))["status"] == "INVALIDATED"
            assert fx["adapter"].execute_calls == 0
