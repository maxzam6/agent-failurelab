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

    approve = AsyncMock(return_value={"status": "APPROVED"})
    monkeypatch.setattr(lab, "_approved_grant", AsyncMock(return_value=None))
    with pytest.raises(HTTPException, match="does not match"):
        await lab.continue_run(command, env, inspect=approve)
    launch.assert_not_called()
    assert not (folder / "continuation.started").exists()

    monkeypatch.setattr(lab, "_approved_grant", AsyncMock(return_value=ids[3]))
    await lab.continue_run(command, env, inspect=approve)
    options = launch.call_args.args[1]
    assert options[options.index("--expected-proposal-id") + 1] == str(ids[2])
    assert options[options.index("--grant-id") + 1] == str(ids[3])
    with pytest.raises(HTTPException, match="already submitted"):
        await lab.continue_run(command, env, inspect=approve)
    launch.assert_called_once()
