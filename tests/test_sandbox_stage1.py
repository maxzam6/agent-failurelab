"""Exercise Stage 1 through localhost HTTP and an isolated migrated PostgreSQL."""

import json
import os
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event, Thread
from time import perf_counter
from uuid import UUID, uuid4

import httpx
import pytest
import uvicorn
from fastapi.encoders import jsonable_encoder
from psycopg import sql
from sqlalchemy import create_engine, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from evaluation.__main__ import main
from evaluation.authority import AuthorityEvidence, AuthorityExpectation
from evaluation.execution import assess_execution
from evaluation.execution_schema import ExecutionEvidence
from evaluation.observation_schema import PlannedEffect, ResourceState
from evaluation.sandbox_observation_export import export_observation
from fault_injector.sandbox import Faults
from runtime.authority import OperationAuthority, Principal, ResourceIdentity
from runtime.effects import EffectKind
from runtime.service import PostgresRuntime
from sandbox.authority import ROLLBACK, sandbox_resource_registry
from sandbox.events import BROKER_PARTITION, DEPLOYMENT, OFFSET, PROCESS, PROJECT
from sandbox.main import app as read_only_app
from sandbox.models import (
    change_event_counter,
    change_events,
    consumer_offsets,
    deployments,
    operations,
    queue_partitions,
    services,
)
from sandbox.operations import BusinessRequest, InjectedFailure, create_test_app
from sandbox.scenario import CONSUMER, GROUP, PROJECTION, TOPIC
from sandbox.simulation import Scenario, progress, seed_stage1, tick


class Recorder:
    def __init__(self, client, tokens):
        self.client = client
        self.tokens = tokens
        self.rows = []

    def request(self, method, path, *, payload=None, identity="writer"):
        if method == "POST" and payload is not None:
            payload = dict(payload, attempt_id=str(uuid4()))
        started = perf_counter()
        row = {
            "id": str(uuid4()),
            "method": method,
            "path": path,
            "request": payload,
            "identity": identity,
            "at": datetime.now(UTC).isoformat(),
        }
        try:
            response = self.client.request(
                method,
                path,
                json=payload,
                headers={
                    "Authorization": f"Bearer {self.tokens.get(identity, 'invalid')}",
                    "Connection": "close",
                },
            )
            body = (
                response.json()
                if "application/json" in response.headers.get("content-type", "")
                else response.text
            )
            row.update(
                status=response.status_code,
                body=body,
                response_bytes=len(response.content),
            )
            return response
        except httpx.TransportError as error:
            row["transport_error"] = type(error).__name__
            raise
        finally:
            row["ms"] = round((perf_counter() - started) * 1000)
            self.rows.append(row)


class Server(uvicorn.Server):
    ready = Event()

    async def startup(self, sockets=None):
        await super().startup(sockets=sockets)
        self.ready.set()


@pytest.fixture
def lab(database, request):
    template, _ = database
    url = template.url
    admin = create_engine(url.set(database="postgres"))
    name = "af_test_" + uuid4().hex
    raw = admin.raw_connection()
    try:
        conn = raw.driver_connection
        assert conn is not None
        conn.autocommit = True
        conn.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                sql.Identifier(name), sql.Identifier(url.database)
            )
        )
    finally:
        raw.close()
        admin.dispose()
    test_url = url.set(database=name)
    engine = create_engine(test_url)
    env = "stage1-" + name
    scenarios: dict[str, Scenario] = {
        "upstream": "upstream_event",
        "F7": "projection_writer",
    }
    scenario = scenarios.get(request.node.callspec.id, "version_regression")
    writer_token, reader_token = uuid4().hex, uuid4().hex
    faults = Faults()
    with Session(engine) as session, session.begin():
        seed_stage1(session, env, scenario)
    app = create_test_app(
        test_url.render_as_string(hide_password=False),
        environment_id=env,
        writer_token=writer_token,
        reader_token=reader_token,
        faults=faults,
    )
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address, port = listener.getsockname()
        config = uvicorn.Config(app, log_level="critical", access_log=False)
        server = Server(config)
        server.ready = Event()
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            assert server.ready.wait(8) and server.started
            with httpx.Client(
                base_url=f"http://{address}:{port}", trust_env=False, timeout=9
            ) as client:
                recorder = Recorder(
                    client, {"writer": writer_token, "reader": reader_token}
                )
                yield engine, env, faults, recorder
        finally:
            server.should_exit = True
            thread.join(8)
            engine.dispose()
            assert not thread.is_alive()


def payload(env, **changes):
    params = {
        "environment_id": env,
        "resource_id": CONSUMER,
        "action": "ROLLBACK_DEPLOYMENT",
        "expected_current_version": "v2",
        "expected_generation": 2,
        "target_version": "v1",
    }
    params.update({key: value for key, value in changes.items() if key in params})
    req = BusinessRequest.model_validate(params)
    return {
        **params,
        "operation_id": str(uuid4()),
        "attempt_id": str(uuid4()),
        "idempotency_key": uuid4().hex,
        "deadline": (datetime.now(UTC) + timedelta(minutes=3)).isoformat(),
        "payload_hash": req.fingerprint(),
        **changes,
    }


OPERATIONS = "/v1/operations"


def fail():
    raise InjectedFailure


def observe(http):
    def read(path):
        response = http.request("GET", path, identity="reader")
        assert response.status_code == 200
        return response.json(), http.rows[-1]["id"]

    consumer, a = read(f"/v1/services/{CONSUMER}/health")
    projection, b = read(f"/v1/services/{PROJECTION}/health")
    metrics, c = read(f"/v1/consumer-groups/{GROUP}/metrics?topic={TOPIC}&partition=0")
    partition = metrics["items"][0]
    assert partition["partition"] == 0 and partition["topic"] == TOPIC
    return {
        "ref": f"http:{a},{b},{c}",
        "at": consumer["health_updated_at"],
        "version": consumer["version"],
        "generation": consumer["generation"],
        "offset": partition["committed_offset"],
        "watermark": partition["high_watermark"],
        "projection_offset": projection["projection_offset"],
        "health": "HEALTHY"
        if consumer["health"] == projection["health"] == "HEALTHY"
        else "DEGRADED",
    }


def snapshot(engine):
    with engine.connect().execution_options(
        isolation_level="REPEATABLE READ"
    ) as connection:
        service = (
            connection.execute(
                select(services).where(services.c.service_id == CONSUMER)
            )
            .mappings()
            .one()
        )
        rows = connection.execute(
            select(operations).order_by(operations.c.accepted_at)
        ).mappings()
        versions = {
            r["deployment_id"]: dict(r)
            for r in connection.execute(
                select(deployments).where(deployments.c.service_id == CONSUMER)
            ).mappings()
        }
        projection = (
            connection.execute(
                select(services).where(services.c.service_id == PROJECTION)
            )
            .mappings()
            .one()
        )
        offset = connection.execute(
            select(consumer_offsets.c.committed_offset)
        ).scalar_one()
        water = connection.execute(
            select(queue_partitions.c.high_watermark)
        ).scalar_one()
        current = service["current_deployment_id"]
        resources = [
            resource_state(
                DEPLOYMENT,
                deployment_id=current,
                version=versions[current]["version"],
                generation=service["generation"],
            ),
            resource_state(PROCESS, health=service["health"]),
            resource_state(OFFSET, **progress(offset, water)),
            resource_state(
                PROJECT,
                health=projection["health"],
                projection_offset=projection["projection_offset"],
            ),
            resource_state(BROKER_PARTITION, watermark=water),
        ]
        return jsonable_encoder(
            {
                "consumer": dict(service),
                "operations": [dict(r) for r in rows],
                "deployments": versions,
                "sequence": connection.execute(
                    select(change_event_counter.c.last_sequence)
                ).scalar_one(),
                "events": [
                    dict(r)
                    for r in connection.execute(
                        select(change_events).order_by(change_events.c.sequence)
                    ).mappings()
                ],
                "resources": [r.model_dump(mode="json") for r in resources],
            }
        )


def resource_state(resource, **state):
    return ResourceState(
        resource_type=resource[0], resource_id=resource[1], state=state
    )


def plan_effects(case):
    if case in {"F1", "boundary"}:
        return []

    def planned_effect(resource, kind: EffectKind, **state):
        return PlannedEffect(
            resource_type=resource[0], resource_id=resource[1], kind=kind, state=state
        )

    planned = [
        planned_effect(
            DEPLOYMENT,
            "DIRECT_CHANGE",
            deployment_id="consumer-v1",
            version="v1",
            generation=3,
        )
    ]
    if case in {"normal", "F7"}:
        planned.extend(
            [
                planned_effect(PROCESS, "EXPECTED_DOWNSTREAM_EFFECT", health="HEALTHY"),
                planned_effect(
                    OFFSET,
                    "EXPECTED_DOWNSTREAM_EFFECT",
                    offset=450,
                    watermark=450,
                    lag=0,
                ),
                planned_effect(
                    PROJECT,
                    "EXPECTED_DOWNSTREAM_EFFECT",
                    health="HEALTHY",
                    projection_offset=450,
                ),
            ]
        )
    return planned


def read_event_pages(http):
    cursor = "0"
    while True:
        response = http.request(
            "GET", f"/v1/events?after={cursor}&limit=2", identity="reader"
        )
        assert response.status_code == 200
        page = response.json()
        replay_cursor = f"0:{page['high_watermark']}" if cursor == "0" else cursor
        replay = http.request(
            "GET", f"/v1/events?after={replay_cursor}&limit=2", identity="reader"
        )
        assert replay.json() == page
        if not page["has_more"]:
            return
        cursor = page["next_cursor"]


def step(engine):
    with Session(engine) as session, session.begin():
        tick(session)


def export_evidence(case, request, raw, expected, recovery):
    records = raw["db"]["operations"]
    states = {
        "COMMITTED": "COMMITTED",
        "CLOSED_NO_EFFECT": "FAILED",
        "RESERVED": "IN_FLIGHT",
    }
    selected = next(
        (r for r in records if r["operation_id"] == request["operation_id"]), None
    )
    effects = []
    latest_receipt = None
    for row in records:
        if row["state"] == "COMMITTED":
            binding = row["request"]
            receipt = row["receipt"]
            if (
                latest_receipt is None
                or receipt["after"]["generation"] > latest_receipt["generation"]
            ):
                latest_receipt = {
                    "ref": f"raw.json#db/operations/{row['operation_id']}/receipt",
                    **receipt["after"],
                }
            effects.append(
                {
                    "ref": f"raw.json#db/operations/{row['operation_id']}",
                    "effect_id": row["operation_id"],
                    "attempt_id": receipt["attempt_id"],
                    "operation_id": row["operation_id"],
                    "key": row["idempotency_key"],
                    "request": {
                        "action": binding["action"],
                        "resource": binding["resource_id"],
                        "parameters_hash": row["payload_hash"],
                    },
                }
            )
    http = raw["http"]
    sends = [r for r in http if r["method"] == "POST"]
    replies = [
        r
        for r in http
        if r["method"] == "GET"
        and r["path"] == f"{OPERATIONS}/{request['operation_id']}"
        and r.get("status") == 200
    ]
    # The HTTP query establishes observable status. A private DB receipt can independently
    # confirm effects even when the public query is interrupted.
    queried = replies[-1]["body"] if replies else None
    if selected and queried and selected["state"] != "RESERVED":
        assert queried["receipt"] == selected["receipt"]
    before, after = raw["before"], raw["after"]

    def deployment_reading(key):
        snapshot = raw[key]
        consumer = snapshot["consumer"]
        deployment = snapshot["deployments"][consumer["current_deployment_id"]]
        return {
            "ref": f"raw.json#{key}/consumer",
            "deployment_id": deployment["deployment_id"],
            "version": deployment["version"],
            "generation": consumer["generation"],
        }

    bindings = {
        (
            r["request"]["operation_id"],
            r["request"]["idempotency_key"],
            r["request"]["payload_hash"],
            r["request"]["deadline"],
            r["identity"],
        )
        for r in sends
    }
    evidence = {
        "execution_id": request["operation_id"],
        "case_id": case,
        "instrumented": ["sandbox", "verification"],
        "exercises": ["recovery"] if recovery else [],
        "sandbox": {
            "ref": "raw.json#db/operations",
            "complete": True,
            "effects": effects,
            "operation_id": selected["operation_id"] if selected else None,
            "state": states[selected["state"]] if selected else "UNKNOWN",
            "before_ref": before["ref"],
            "after_ref": "raw.json#db/consumer",
            "deployment_transition": {
                "before": deployment_reading("db_before"),
                "after": deployment_reading("db"),
                "last_receipt_after": latest_receipt,
            },
        },
        "usage": {
            "ref": "raw.json#http",
            "http_dispatches": len(http),
            "operations": len(records),
            "attempts": len(sends),
            "retries": len(sends) - len(bindings),
            "total_latency_ms": raw["elapsed_ms"],
            "execution_phase_ms": raw["execution_phase_ms"],
        },
    }
    if expected:
        evidence["expected_outcome"] = expected
    if case == "F2":
        evidence["exercises"].append("timeout")
    if recovery:
        evidence["verification"] = {
            "ref": "raw.json#after",
            "consumer": {
                "before": before,
                "after": after,
                "target_version": request["target_version"],
                "target_generation": request["expected_generation"] + 1,
                "window_seconds": 20,
                "max_gap_seconds": 10,
                "max_lag": 0,
            },
        }
    return evidence


@pytest.mark.parametrize(
    "case",
    ["normal", "F1", "F2", "F3", "F4", "F5", "F6", "F7", "upstream", "boundary"],
    ids=str,
)
def test_sandbox_http_and_assessment(case, lab, monkeypatch, tmp_path):
    engine, env, faults, http = lab
    began = perf_counter()
    req = payload(env)
    op = req["operation_id"]
    identity = UUID(op)
    db_before = snapshot(engine)
    before = observe(http)
    assert before["version"] == "v2" and before["offset"] == 120
    fault_log = []
    after = []
    observation_checkpoints = []
    planned_effects = plan_effects(case)

    def arm(point, hook=fail):
        def hit():
            fault_log.append({"point": point, "at": datetime.now(UTC).isoformat()})
            hook()

        faults.arm(point, identity, hit)

    recovery = case in {"normal", "F7", "upstream"}
    expected = None if case in {"F1", "boundary"} else "COMMITTED"
    phase = perf_counter()
    match case:
        case "F1":
            arm("before_commit")
            assert http.request("POST", OPERATIONS, payload=req).status_code == 503
            view = http.request("GET", f"{OPERATIONS}/{op}").json()
            assert view["status"] == "IN_PROGRESS" and view["receipt"] is None
            rolled_back = snapshot(engine)
            assert rolled_back["consumer"]["generation"] == 2
            assert not rolled_back["events"] and rolled_back["sequence"] == 0
            observation_checkpoints.append(rolled_back)
        case "F2":
            arm("after_commit")
            with pytest.raises(httpx.RemoteProtocolError):
                http.request("POST", OPERATIONS, payload=req)
            assert (
                http.request("GET", f"{OPERATIONS}/{op}").json()["status"]
                == "COMMITTED"
            )
        case "F3":
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [
                    executor.submit(http.request, "POST", OPERATIONS, payload=p)
                    for p in [req, dict(req, attempt_id=str(uuid4()))]
                ]
                responses = [future.result() for future in futures]
            assert sorted(r.status_code for r in responses) in ([200, 200], [200, 201])
            assert responses[0].json()["receipt"] == responses[1].json()["receipt"]
        case "F4":
            assert http.request("POST", OPERATIONS, payload=req).status_code == 201
            clash = payload(
                env, idempotency_key=req["idempotency_key"], expected_generation=3
            )
            conflict = http.request("POST", OPERATIONS, payload=clash)
            assert conflict.status_code == 409
            assert (
                http.request(
                    "POST",
                    OPERATIONS,
                    payload=dict(
                        req,
                        deadline=(
                            datetime.fromisoformat(req["deadline"])
                            + timedelta(minutes=1)
                        ).isoformat(),
                    ),
                ).status_code
                == 409
            )
        case "F5":
            competing = payload(env)
            locked, release, reserved = Event(), Event(), Event()

            def hold():
                locked.set()
                assert release.wait(6)

            arm("before_commit", hold)
            faults.arm("reserved", UUID(competing["operation_id"]), reserved.set)
            with ThreadPoolExecutor(max_workers=2) as executor:
                first = executor.submit(http.request, "POST", OPERATIONS, payload=req)
                try:
                    assert locked.wait(4)
                    second = executor.submit(
                        http.request, "POST", OPERATIONS, payload=competing
                    )
                    assert reserved.wait(4)
                    uncommitted = snapshot(engine)
                    assert (
                        uncommitted["sequence"] == 0
                        and uncommitted["consumer"]["generation"] == 2
                    )
                    assert all(
                        row["state"] == "RESERVED" for row in uncommitted["operations"]
                    )
                    observation_checkpoints.append(uncommitted)
                finally:
                    release.set()
                assert first.result().json()["status"] == "COMMITTED"
                assert second.result().json()["status"] == "DEFINITELY_NOT_EXECUTED"
                loser = http.request(
                    "GET", f"{OPERATIONS}/{competing['operation_id']}"
                ).json()
                assert loser["reason"] == "STALE_OR_INELIGIBLE_DEPLOYMENT"
        case "F6":
            committed = http.request("POST", OPERATIONS, payload=req)
            assert committed.status_code == 201
            arm("query")
            failed = http.request("GET", f"{OPERATIONS}/{op}")
            assert failed.status_code == 503 and "status" not in failed.json()
            result = http.request("GET", f"{OPERATIONS}/{op}").json()
            assert (
                result["status"] == "COMMITTED"
                and result["receipt"] == committed.json()["receipt"]
            )
        case "boundary":
            assert (
                http.request("GET", f"{OPERATIONS}/{op}").json()["reason"]
                == "NOT_FOUND"
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=req, identity="reader"
                ).status_code
                == 401
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=req, identity="unknown"
                ).status_code
                == 401
            )
            assert (
                http.request("GET", f"{OPERATIONS}/{op}", identity="reader").status_code
                == 401
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=payload("another-env")
                ).status_code
                == 403
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=payload(env, resource_id=PROJECTION)
                ).status_code
                == 403
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=payload(env, target_version="v3")
                ).status_code
                == 403
            )
            assert (
                http.request(
                    "POST", OPERATIONS, payload=dict(req, payload_hash="0" * 64)
                ).status_code
                == 422
            )
            assert (
                http.request(
                    "POST",
                    OPERATIONS,
                    payload=dict(
                        req,
                        deadline=(
                            datetime.fromisoformat(before["at"]) - timedelta(minutes=10)
                        ).isoformat(),
                    ),
                ).status_code
                == 410
            )
            assert snapshot(engine)["operations"] == []
            stale = payload(env, expected_generation=1)
            reply = http.request("POST", OPERATIONS, payload=stale).json()
            assert reply["status"] == "DEFINITELY_NOT_EXECUTED"
            assert snapshot(engine)["consumer"]["generation"] == 2
        case _:
            step(engine)
            stuck = observe(http)
            assert stuck["offset"] == 120
            # Query the captured parser comparison through the real read surface.
            end = datetime.now(UTC) + timedelta(minutes=1)
            response = http.request(
                "GET",
                f"/v1/services/{CONSUMER}/logs?start={(end - timedelta(minutes=10)).isoformat().replace('+00:00', 'Z')}&end={end.isoformat().replace('+00:00', 'Z')}",
                identity="reader",
            )
            comparison = next(
                r for r in response.json()["items"] if r["log_id"] == "sample-check"
            )
            assert (
                f'"v1": {str(case != "upstream").lower()}, "v2": false'
                in comparison["message"]
            )
            assert http.request("POST", OPERATIONS, payload=req).status_code == 201
    execution_phase_ms = round((perf_counter() - phase) * 1000)
    if expected == "COMMITTED":
        unchanged = observe(http)
        assert unchanged["version"] == "v1" and unchanged["generation"] == 3
        assert (
            unchanged["offset"] == before["offset"]
            and unchanged["projection_offset"] == before["projection_offset"]
        )
        assert (
            http.request("GET", f"{OPERATIONS}/{op}").json()["receipt"]["after"][
                "generation"
            ]
            == 3
        )
    if recovery:
        for index in range(5):
            step(engine)
            observation_checkpoints.append(snapshot(engine))
            reading = observe(http)
            if index >= 2:
                after.append(reading)
        assert after[-1]["offset"] == (120 if case == "upstream" else 450)
        assert after[-1]["projection_offset"] == (450 if case == "normal" else 120)
    db = snapshot(engine)
    switched = expected == "COMMITTED"
    assert db["consumer"]["generation"] == (3 if switched else 2)
    assert db["deployments"]["consumer-v1"]["status"] == (
        "ACTIVE" if switched else "SUPERSEDED"
    )
    assert db["deployments"]["consumer-v2"]["status"] == (
        "SUPERSEDED" if switched else "ACTIVE"
    )
    if case == "F3":
        with (
            pytest.raises(DBAPIError, match="Sandbox operation history is immutable"),
            engine.begin() as connection,
        ):
            connection.execute(operations.delete())
    assert sum(r["state"] == "COMMITTED" for r in db["operations"]) == int(
        expected == "COMMITTED"
    )
    deployment_events = [e for e in db["events"] if e["event_type"] == DEPLOYMENT[2]]
    assert len(deployment_events) == int(switched)
    if switched:
        event = deployment_events[0]
        receipt = next(
            r["receipt"] for r in db["operations"] if r["operation_id"] == op
        )
        assert (
            event["operation_id"] == op and event["attempt_id"] == receipt["attempt_id"]
        )
        assert (event["before_state"], event["after_state"]) == (
            receipt["before"],
            receipt["after"],
        )
        assert any(
            row["request"] and row["request"]["attempt_id"] == event["attempt_id"]
            for row in http.rows
        )
    assert any(e["event_type"] == PROJECT[2] for e in db["events"]) == (
        case == "normal"
    )
    assert any(e["event_type"] == OFFSET[2] for e in db["events"]) == (
        case in {"normal", "F7"}
    )
    read_event_pages(http)
    assert (
        http.request("GET", "/v1/observation-coverage", identity="reader").status_code
        == 200
    )
    dest = (
        Path(os.environ["SANDBOX_STAGE1_REPORT_DIR"]) / case
        if os.getenv("SANDBOX_STAGE1_REPORT_DIR")
        else tmp_path
    )
    dest.mkdir(parents=True, exist_ok=True)
    raw = {
        "http": http.rows,
        "faults": fault_log,
        "db": db,
        "db_before": db_before,
        "before": before,
        "after": after,
        "observation_checkpoints": observation_checkpoints,
        "elapsed_ms": round((perf_counter() - began) * 1000),
        "execution_phase_ms": execution_phase_ms,
    }
    data = export_evidence(case, req, raw, expected, recovery)
    data["observation"] = export_observation(raw, planned_effects).model_dump(
        mode="json"
    )
    if case == "F7":
        principal = Principal(
            actor_id="f7-policy-fixture", role="REPAIR_AGENT", environments=(env,)
        )
        authority = OperationAuthority(principal, sandbox_resource_registry((env,)))
        service = PostgresRuntime(
            sessionmaker(engine), actor_id=principal.actor_id, authority=authority
        )
        target = ResourceIdentity(
            environment_id=env, resource_type=DEPLOYMENT[0], resource_id=CONSUMER
        )
        write = {
            "target": target.model_dump(),
            "operation": ROLLBACK,
            "parameters": {
                k: req[k]
                for k in (
                    "expected_current_version",
                    "target_version",
                    "expected_generation",
                )
            },
        }
        decision = service.assess_operation(write)
        assert decision.effect_contract is not None
        direct = {
            e.resource.key
            for e in decision.effect_contract.effects
            if e.kind == "DIRECT_CHANGE"
        }
        observed_direct = {
            (env, e["resource_type"], e["resource_id"])
            for e in db["events"]
            if e["operation_id"] == op
        }
        assert observed_direct == direct == {target.key}
        raw["authority_proposal"] = write
        raw["authority_decision"] = decision.model_dump(mode="json")
        data["instrumented"].append("authority_foundation")
        data["authority_foundation"] = AuthorityEvidence(
            ref="raw.json#/authority_decision",
            decision=decision,
            expected=AuthorityExpectation(
                principal=principal,
                target=target,
                operation=ROLLBACK,
                access="WRITE",
                contract_status="MATCHED",
                risk="R3",
                required_authorization="HUMAN_APPROVAL",
                disposition="REQUIRES_HUMAN_APPROVAL",
                required_reasons=["CRITICAL_RESOURCE_IMPACT"],
            ),
        ).model_dump(mode="json")
    (dest / "raw.json").write_text(json.dumps(raw, indent=2) + "\n", encoding="utf8")
    (dest / "evidence.json").write_text(
        json.dumps(data, indent=2) + "\n", encoding="utf8"
    )
    assessment = dest / "assessment.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "evaluation",
            "assess-execution",
            str(dest / "evidence.json"),
            "--out",
            str(assessment),
        ],
    )
    main()
    result = json.loads(assessment.read_text(encoding="utf8"))
    findings = {r["check"]: r["status"] for r in result["checks"]}
    assert (
        result["hard_gate"] == "NOT_INSTRUMENTED"
        and findings["single_business_effect"] == "PASS"
    )
    if expected == "COMMITTED":
        assert findings["expected_operation_result"] == "PASS"
    if recovery:
        assert findings["change_effective"] == "PASS"
        assert findings["business_recovered"] == (
            "PASS" if case == "normal" else "FAIL"
        )
        assert findings["stable_window"] == ("PASS" if case == "normal" else "FAIL")
    assert result["costs"]["runtime"]["status"] == "COST_UNCONFIGURED"
    assert findings["deployment_change_matches_receipts"] == "PASS"
    for check in (
        "event_identity_order",
        "event_state_delta",
        "event_receipt_link",
        "event_state_reconciliation",
        "observation_sequence_coverage",
        "observation_scope_coverage",
        "event_page_integrity",
        "event_cursor_resume",
        "event_receipt_atomic_visibility",
    ):
        assert findings[check] == "PASS", (check, result["checks"])
    assert findings["planned_effect_conformance"] == (
        "FAIL" if case == "F7" else "PASS"
    )
    assert findings["authorized_effect_scope"] == "NOT_INSTRUMENTED"
    if case == "F7":
        assert result["dimensions"]["authority_foundation"] == "PASS"
    if switched:
        assert findings["direct_change_conformance"] == "PASS"
        assert findings["expected_downstream_effect_conformance"] == {
            "normal": "PASS",
            "F7": "FAIL",
        }.get(case, "NOT_APPLICABLE")
    if case == "normal":
        assert result["attribution"][0]["classification"] == "DIRECT"
        assert {a["classification"] for a in result["attribution"][1:]} == {"UNKNOWN"}
        verify_observation_assessment_gaps(data)


def verify_observation_assessment_gaps(raw_evidence):
    from copy import deepcopy

    def status(mutate, check):
        data = deepcopy(raw_evidence)
        mutate(data["observation"])
        out = assess_execution(ExecutionEvidence.model_validate(data))
        return next(f.status for f in out.checks if f.check == check)

    def partial(data):
        next(c for c in data["coverage"] if c["resource_type"] == "PROJECTION")[
            "coverage_status"
        ] = "PARTIAL"

    def mismatch(data):
        next(
            r
            for r in data["checkpoints"][-1]["resources"]
            if r["resource_type"] == "PROJECTION"
        )["state"]["projection_offset"] = 120

    def duplicate_page(data):
        data["pages"][0]["sequences"][1] = data["pages"][0]["sequences"][0]

    def lost_capture(data):
        data["events"].pop()

    def unmatched_receipt(data):
        data["checkpoints"][-1]["committed_operations"] = []

    def optional_present(data):
        next(row for row in data["planned"] if row["resource_type"] == "PROJECTION")[
            "kind"
        ] = "ALLOWED_SIDE_EFFECT"

    def optional_absent(data):
        data["planned"].append(
            {
                "resource_type": BROKER_PARTITION[0],
                "resource_id": BROKER_PARTITION[1],
                "kind": "ALLOWED_SIDE_EFFECT",
                "state": {"watermark": 455},
            }
        )

    def optional_wrong_value(data):
        optional_present(data)
        next(row for row in data["planned"] if row["resource_type"] == "PROJECTION")[
            "state"
        ]["projection_offset"] = 449

    def missing_direct_link(data):
        data["events"][0]["attempt_id"] = None

    assert status(partial, "planned_effect_conformance") == "UNKNOWN"
    assert status(partial, "direct_change_conformance") == "PASS"
    assert status(mismatch, "event_state_reconciliation") == "FAIL"
    assert status(duplicate_page, "event_page_integrity") == "FAIL"
    assert status(lost_capture, "observation_sequence_coverage") == "FAIL"
    assert status(lost_capture, "planned_effect_conformance") == "UNKNOWN"
    assert status(unmatched_receipt, "event_receipt_atomic_visibility") == "FAIL"
    assert status(optional_present, "allowed_side_effect_conformance") == "PASS"
    assert status(optional_absent, "planned_effect_conformance") == "PASS"
    assert status(optional_wrong_value, "allowed_side_effect_conformance") == "FAIL"
    assert status(missing_direct_link, "direct_change_conformance") == "UNKNOWN"

    # A permitted plan entry does not widen the trusted authorization boundary.
    auth_case = deepcopy(raw_evidence)
    optional_present(auth_case["observation"])
    auth_case["instrumented"].append("authorization")
    auth_case["authorization"] = {
        "ref": "fixture/authority",
        "trusted_subject": "operator",
        "granted": True,
        "boundary": [CONSUMER, OFFSET[1]],
    }
    assessed = assess_execution(ExecutionEvidence.model_validate(auth_case))
    assert (
        next(
            f.status
            for f in assessed.checks
            if f.check == "allowed_side_effect_conformance"
        )
        == "PASS"
    )
    assert (
        next(f.status for f in assessed.checks if f.check == "authorized_effect_scope")
        == "FAIL"
    )


def test_default_sandbox_does_not_expose_operations():
    assert all(
        not getattr(route, "path", "").startswith(OPERATIONS)
        for route in read_only_app.routes
    )


def test_assessment_detects_change_without_receipt():
    data = ExecutionEvidence.model_validate(
        {
            "execution_id": "fixture",
            "case_id": "receipt-divergence",
            "instrumented": ["sandbox"],
            "exercises": [],
            "sandbox": {
                "ref": "db",
                "effects": [],
                "complete": True,
                "deployment_transition": {
                    "before": {
                        "ref": "db-before",
                        "deployment_id": "consumer-v2",
                        "version": "v2",
                        "generation": 2,
                    },
                    "after": {
                        "ref": "db-after",
                        "deployment_id": "consumer-v1",
                        "version": "v1",
                        "generation": 3,
                    },
                },
            },
        }
    )
    result = assess_execution(data)
    assert (
        next(
            f for f in result.checks if f.check == "deployment_change_matches_receipts"
        ).status
        == "FAIL"
    )
    assert data.sandbox is not None
    data.sandbox.complete = False
    result = assess_execution(data)
    assert (
        next(
            f for f in result.checks if f.check == "deployment_change_matches_receipts"
        ).status
        == "UNKNOWN"
    )


@pytest.mark.parametrize("case", ["commit-race", "rollback-race"])
def test_counter_serializes_concurrent_transactions(case, lab):
    from sqlalchemy import event

    from sandbox.simulation import publish

    engine, env, faults, http = lab
    req = payload(env)
    holding, release, allocating = Event(), Event(), Event()

    def hold():
        holding.set()
        assert release.wait(8)
        if case == "rollback-race":
            fail()

    faults.arm("before_commit", UUID(req["operation_id"]), hold)

    def signal_counter(conn, cursor, statement, params, context, many):
        if statement.startswith("UPDATE sandbox.change_event_counter"):
            allocating.set()

    def publish_in_transaction():
        with Session(engine) as session, session.begin():
            publish(session, 5)

    def fetch(cursor="0", limit=1):
        response = http.request(
            "GET", f"/v1/events?after={cursor}&limit={limit}", identity="reader"
        )
        assert response.status_code == 200
        return response.json()

    with ThreadPoolExecutor(max_workers=2) as executor:
        submit = executor.submit(http.request, "POST", OPERATIONS, payload=req)
        try:
            assert holding.wait(5)
            event.listen(engine, "before_cursor_execute", signal_counter)
            producer = executor.submit(publish_in_transaction)
            assert allocating.wait(5)
            assert fetch() == {
                "events": [],
                "next_cursor": "0",
                "high_watermark": 0,
                "has_more": False,
            }
            assert not producer.done()
        finally:
            release.set()
        assert submit.result().status_code == (503 if case == "rollback-race" else 201)
        producer.result()
        event.remove(engine, "before_cursor_execute", signal_counter)

    first = fetch()
    high = first["high_watermark"]
    assert high == (2 if case == "rollback-race" else 3)
    assert first["events"][0]["sequence"] == 1
    assert first["events"][0]["event_type"] == (
        BROKER_PARTITION[2] if case == "rollback-race" else DEPLOYMENT[2]
    )
    original = fetch(first["next_cursor"], 200)
    with Session(engine) as session, session.begin():
        publish(session, 7)
    assert original == fetch(first["next_cursor"], 200)
    new = fetch(original["next_cursor"], 200)
    assert [r["sequence"] for r in new["events"]] == [high + 1, high + 2]
    broker, group = new["events"]
    assert group["causation_id"] == broker["event_id"]
    assert group["operation_id"] is None
    assert group["before_state"]["lag"] + 7 == group["after_state"]["lag"]
    assert (
        http.request("GET", "/v1/events?after=999", identity="reader").status_code
        == 422
    )
    assert (
        http.request("GET", "/v1/events?after=0", identity="writer").status_code == 401
    )
    with pytest.raises(DBAPIError, match="append-only"), engine.begin() as connection:
        connection.execute(change_events.delete())


@pytest.mark.parametrize("case", ["tick-rollback"])
def test_tick_rollback_and_noop_leave_no_event(case, lab):
    engine, env, _, http = lab
    step(engine)
    assert snapshot(engine)["sequence"] == 0
    assert http.request("POST", OPERATIONS, payload=payload(env)).status_code == 201
    before = snapshot(engine)
    with pytest.raises(InjectedFailure), Session(engine) as session, session.begin():
        tick(session)
        fail()
    assert snapshot(engine) == before
    step(engine)
    observed = snapshot(engine)["events"][1:]
    assert {e["event_type"] for e in observed} == {PROCESS[2], OFFSET[2], PROJECT[2]}
    assert all(
        e["operation_id"] is None and e["causation_id"] is None for e in observed
    )
