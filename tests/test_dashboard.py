"""Exercise the Dashboard's read boundary and the existing approval API."""

from uuid import uuid4

import httpx
import pytest
from test_phase4_first_scripted_repair import _bootstrap_real_sandbox, _sandbox_snapshot
from test_phase22_security_closure import OP_HEADER

from evaluation.permission_experiment import ENVIRONMENT
from runtime.service import PostgresRuntime

pytestmark = [pytest.mark.anyio, pytest.mark.parametrize("anyio_backend", ["asyncio"])]


async def test_dashboard_reads_scoped_task_and_reports_formal_rejection(
    database, monkeypatch
):
    initialize = PostgresRuntime.initialize_action

    async def scope_action(self, *, action):
        scope = {"repair_candidate": {"target": {"environment_id": ENVIRONMENT}}}
        return await initialize(
            self, action=action.model_copy(update={"required_state": scope})
        )

    monkeypatch.setattr(PostgresRuntime, "initialize_action", scope_action)
    async for fixture in _bootstrap_real_sandbox(database, monkeypatch, approve=False):
        request = fixture["case"].request
        dashboard = f"/dashboard/tasks/{request.task_id}"
        proposal = f"/tasks/{request.task_id}/repair-proposals/{fixture['proposal_id']}"
        decision = {
            "version": fixture["proposal_version"],
            "decision": "REJECTED",
            "reason": "Reject controlled test rollback",
        }
        transport = httpx.ASGITransport(app=fixture["app"])
        async with httpx.AsyncClient(
            transport=transport, base_url="http://host"
        ) as client:
            assert (
                await client.post(
                    "/dashboard/lab/start", json={"scenario": "CANARY_R1"}
                )
            ).status_code == 401
            lab = await client.get("/dashboard/lab", headers=OP_HEADER)
            assert lab.status_code == 200 and lab.json() == {"status": "DISABLED"}
            assert (await client.get("/dashboard/tasks")).status_code == 401
            assert (
                await client.get(dashboard, headers={"Authorization": "Bearer wrong"})
            ).status_code == 403

            assert (
                await client.post(f"{proposal}/decision", json=decision)
            ).status_code == 401

            tasks = await client.get("/dashboard/tasks", headers=OP_HEADER)
            assert tasks.status_code == 200, tasks.text
            assert [task["task_id"] for task in tasks.json()] == [str(request.task_id)]
            response = await client.get(dashboard, headers=OP_HEADER)
            assert response.status_code == 200, response.text
            detail = response.json()
            assert detail["approval"]["proposal_id"] == str(fixture["proposal_id"])
            assert detail["approval"]["status"] == "PENDING"
            assert any(
                row["kind"] == "REPAIR_PROPOSAL_PREPARED" for row in detail["activity"]
            )
            assert not any(
                row["kind"] == "EXECUTION_RECEIPT_RECORDED"
                for row in detail["activity"]
            )
            assert (
                await client.get(f"/dashboard/tasks/{uuid4()}", headers=OP_HEADER)
            ).status_code == 404

            reviewed = await client.get(proposal, headers=OP_HEADER)
            assert reviewed.status_code == 200, reviewed.text
            assert reviewed.json()["authoritative_operation"]["actual_risk"] == "R3"
            rejected = await client.post(
                f"{proposal}/decision", headers=OP_HEADER, json=decision
            )
            assert rejected.status_code == 200, rejected.text
            assert rejected.json()["reason"] == "HUMAN_REJECTED"
            assert rejected.json()["grant_id"] is None
            after = (await client.get(dashboard, headers=OP_HEADER)).json()
            assert after["approval"]["status"] == "REJECTED"
            assert {"phase": "Authorization", "status": "BLOCKED"} in after["timeline"]
            decision["decision"] = "APPROVED"
            retry = await client.post(
                f"{proposal}/decision", headers=OP_HEADER, json=decision
            )
            assert retry.status_code == 200
            assert retry.json()["grant_id"] is None

        assert fixture["adapter"].execute_calls == 0
        assert _sandbox_snapshot(database) == ("consumer-v2", 2, ["consumer-v2"], 0)
