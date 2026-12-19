"""Opt-in, one-shot launch controls for the local acceptance Host."""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError
from sqlalchemy import make_url, text
from sqlalchemy.exc import ArgumentError

from gateway.execution_receipts import ExecutionReceipt
from gateway.independent_verifier import VerificationReceipt
from gateway.sandbox_adapter import ISOLATED_DB_PATTERN, is_isolated_sandbox_engine
from runtime.models import PermissionStateRow
from runtime.permission_models import PermissionState
from runtime.service import PostgresRuntime

Scenario = Literal["CANARY_R1", "ROLLBACK_R3"]
WORKTREE = Path(__file__).resolve().parent.parent
VERIFIER = "dashboard-accept-verifier"


class StartRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scenario: Scenario


class ContinueRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    grant_id: UUID


class ProposalSummary(BaseModel):
    task_id: UUID
    proposal_id: UUID
    capture_artifact_id: UUID
    operation_fingerprint: str
    ledger_revision: int
    expires_at: AwareDatetime


class DashboardLab:
    def __init__(self, store: PostgresRuntime):
        self.store = store
        # All workers, including the Canary CLI which only reads DATABASE_URL,
        # must share the exact database the Host validates.
        self.database_url = (
            os.getenv("RUNTIME_DATABASE_URL") or os.getenv("DATABASE_URL") or ""
        )
        self.profile = os.getenv("FAILURELAB_DASHBOARD_SCENARIO")
        self.environment = os.getenv("FAILURELAB_ENVIRONMENT_ID", "").strip() or None
        root = os.getenv("FAILURELAB_DASHBOARD_RUNS")
        self.root = Path(root).resolve() if root else None
        self.running: asyncio.Task[None] | None = None

    def configuration(self) -> tuple[Scenario, Path, str]:
        if self.profile not in {"CANARY_R1", "ROLLBACK_R3"} or not self.environment:
            raise HTTPException(409, "No local acceptance scenario is configured")
        if not self.root or self.root == WORKTREE or WORKTREE in self.root.parents:
            raise HTTPException(
                409, "Configure an isolated artifact directory outside the worktree"
            )
        try:
            url = make_url(self.database_url)
        except (ArgumentError, ValueError) as exc:
            raise HTTPException(
                409, "Configure a local isolated Sandbox database"
            ) from exc
        if not url.database or not ISOLATED_DB_PATTERN.fullmatch(url.database):
            raise HTTPException(409, "Configure a fresh isolated Sandbox database")
        scenario: Scenario = (
            "CANARY_R1" if self.profile == "CANARY_R1" else "ROLLBACK_R3"
        )
        folder = self.root / f"{scenario.lower()}-{url.database}"
        return scenario, folder, url.database

    @staticmethod
    def _load(path: Path) -> dict:
        if not path.is_file():
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except (ValueError, OSError):
            return {}

    @classmethod
    def _proposal(cls, folder: Path) -> ProposalSummary | None:
        data = cls._load(folder / "artifacts" / "proposal-summary.json")
        try:
            investigation = data["investigation"]
            proposal = data["prepare_and_proposal"]
            authority = proposal["authoritative_operation"]
            if (
                proposal["status"] != "PREPARED"
                or proposal["execution_authorization"] != "NOT_GRANTED"
                or authority["actual_risk"] != "R3"
                or authority["required_authorization"] != "HUMAN_APPROVAL"
            ):
                return None
            return ProposalSummary(
                task_id=investigation["task_id"],
                proposal_id=proposal["proposal_id"],
                capture_artifact_id=investigation["capture_artifact_id"],
                operation_fingerprint=authority["operation_fingerprint"],
                ledger_revision=investigation["ledger_revision"],
                expires_at=proposal["formal_host_expires_at"],
            )
        except (KeyError, TypeError, ValidationError):
            return None

    @classmethod
    def _canary_verified(cls, artifacts: Path) -> bool:
        # A summary flag alone must never display an independently verified run.
        try:
            receipt = ExecutionReceipt.model_validate_json(
                (artifacts / "execution-receipt.json").read_bytes()
            )
            verification = VerificationReceipt.model_validate_json(
                (artifacts / "verification-receipt.json").read_bytes()
            )
        except (OSError, ValidationError):
            return False
        checkpoint = cls._load(artifacts / "checkpoint.json")
        scope = cls._load(artifacts / "scope.json")
        return (
            receipt.digest_valid()
            and not receipt.simulated
            and not receipt.external_authority.simulated
            and receipt.external_authority.authority_status == "COMMITTED"
            and receipt.outcome_status == "SUCCEEDED"
            and receipt.operation == "RESTORE_CANARY_COLLECTION"
            and verification.digest_valid()
            and not verification.simulated
            and verification.infrastructure_status == "LIVE_VERIFIED"
            and verification.verdict == "VERIFIED"
            and bool(verification.checks)
            and all(check.status == "PASS" for check in verification.checks)
            and verification.execution_receipt_id == receipt.receipt_id
            and verification.executor_actor_id == receipt.executor.actor_id
            and checkpoint.get("stage") == "VERIFIED"
            and checkpoint.get("attempt_id") == str(receipt.attempt_id)
            and checkpoint.get("ledger_revision") == receipt.ledger_revision
            and checkpoint.get("proposal_version") == receipt.proposal_version
            and checkpoint.get("verification_id") == str(verification.verification_id)
            and checkpoint.get("receipt_id") == str(receipt.receipt_id)
            and scope.get("task_id") == str(receipt.task_id)
            and scope.get("execution_id") == str(receipt.investigation_execution_id)
            and scope.get("capture_artifact_id") == str(receipt.capture_artifact_id)
            and all(
                getattr(receipt, field) == getattr(verification, field)
                and checkpoint.get(field) == str(getattr(receipt, field))
                for field in (
                    "task_id",
                    "checkpoint_id",
                    "execution_id",
                    "proposal_id",
                    "grant_id",
                    "permit_id",
                    "operation_fingerprint",
                    "capture_artifact_id",
                    "capture_digest",
                    "investigation_execution_id",
                    "plan_version_id",
                    "action_node_id",
                )
            )
        )

    def view(self, environments: tuple[str, ...]) -> dict:
        if not self.environment or self.environment not in environments:
            return {"status": "DISABLED"}
        try:
            scenario, folder, _ = self.configuration()
        except (HTTPException, ArgumentError):
            return {"status": "DISABLED"}
        state = self._load(folder / "state.json")
        status = state.get("status", "READY" if not folder.exists() else "STOPPED")
        reason = state.get("reason")
        if (
            not isinstance(status, str)
            or status
            not in {"READY", "RUNNING", "AWAITING_APPROVAL", "VERIFIED", "STOPPED"}
            or (status == "READY" and folder.exists())
        ):
            status, reason = "STOPPED", "REVIEW_RUN_ARTIFACTS"
        if not isinstance(reason, str):
            reason = None
        if status == "RUNNING" and (self.running is None or self.running.done()):
            status, reason = "STOPPED", "RUN_INTERRUPTED_CHECK_RECEIPTS"
        proposal = self._proposal(folder) if scenario == "ROLLBACK_R3" else None
        if status == "AWAITING_APPROVAL" and proposal is None:
            status, reason = "STOPPED", "PROPOSAL_UNAVAILABLE"
        metrics = {}
        if scenario == "CANARY_R1" and folder.exists():
            artifacts = folder / "artifacts"
            usage = self._load(artifacts / "provider-usage.json")
            fields = ("requests", "input_tokens", "output_tokens")
            if all(type(usage.get(key)) is int and usage[key] >= 0 for key in fields):
                metrics["usage"] = {key: usage[key] for key in fields}
            if status == "VERIFIED" and not self._canary_verified(artifacts):
                status, reason = "STOPPED", "REVIEW_VERIFICATION_RECEIPTS"
            if (
                status == "STOPPED"
                and self._load(artifacts / "dispatch.json").get("status")
                == "UNKNOWN_OUTCOME"
            ):
                reason = "Execution outcome unknown. Check the Sandbox and receipts manually before any further action."
        if (
            status == "AWAITING_APPROVAL"
            and proposal
            and proposal.expires_at <= datetime.now(UTC)
        ):
            status = "EXPIRED"
        return {
            "scenario": scenario,
            "status": status,
            "reason": reason,
            **metrics,
            "proposal": proposal,
        }

    async def status(self, environments: tuple[str, ...]) -> dict:
        result = self.view(environments)
        if result["status"] == "AWAITING_APPROVAL":
            proposal = result["proposal"]

            state = await self._permissions(proposal.task_id)
            approval = (
                state.proposal_authorizations.get(proposal.proposal_id)
                if state
                else None
            )
            decision = approval.status if approval else None
            if decision in ("REJECTED", "INVALIDATED", "APPROVED"):
                return {**result, "status": decision}
        if result["status"] != "READY":
            return result
        try:
            scenario, _, database = self.configuration()
            await self._preflight(scenario, database)
        except HTTPException as exc:
            return {**result, "status": "BLOCKED", "reason": exc.detail}
        return result

    def command(self, name: str) -> Path:
        path = Path(os.getenv(f"FAILURELAB_DASHBOARD_{name}_SCRIPT", "")).resolve()
        digest = os.getenv(f"FAILURELAB_DASHBOARD_{name}_SHA256")
        if (
            not path.is_file()
            or not digest
            or hashlib.sha256(path.read_bytes()).hexdigest() != digest
        ):
            raise HTTPException(409, f"Pinned {name.lower()} entry point unavailable")
        return path

    @staticmethod
    def _git(*args: str) -> str:
        return subprocess.check_output(
            ["git", *args], cwd=WORKTREE, text=True, timeout=10
        ).strip()

    async def _database_preflight(self, scenario: Scenario, database: str) -> None:
        def check(session):
            session.execute(text("SET TRANSACTION READ ONLY"))
            engine = session.get_bind()
            url = make_url(self.database_url)
            actual = engine.url
            if (
                not is_isolated_sandbox_engine(engine)
                or actual != url
                or actual.database != database
                or session.scalar(text("SHOW server_version_num")) != "170011"
            ):
                raise HTTPException(
                    409, "Host must target this isolated PostgreSQL 17.11 database"
                )
            operations = session.scalar(text("SELECT count(*) FROM sandbox.operations"))
            tasks = session.scalar(text("SELECT count(*) FROM runtime.tasks"))
            fixture = session.execute(
                text("SELECT environment_id, scenario FROM sandbox.stage1_fixture")
            ).first()
            if operations or (
                scenario == "CANARY_R1" and (tasks or fixture is not None)
            ):
                raise HTTPException(409, "Use a fresh isolated database for this run")
            if scenario == "ROLLBACK_R3":
                if fixture is None or tuple(fixture) != (
                    self.environment,
                    "version_regression",
                ):
                    raise HTTPException(
                        409, "Version Regression fixture does not match the Host"
                    )
                rollback = session.execute(
                    text(
                        "SELECT current_deployment_id, generation FROM sandbox.services "
                        "WHERE service_id = 'order-event-consumer'"
                    )
                ).first()
                if rollback is None or tuple(rollback) != ("consumer-v2", 2):
                    raise HTTPException(
                        409, "Version Regression needs Consumer v2 at generation 2"
                    )

        await self.store._run(check)

    def _environment(self, *, continuation: bool = False) -> dict[str, str]:
        # Allow only runtime settings and OS essentials; approval credentials
        # are owned by the formal Host process.
        allowed = {
            "PATH",
            "SYSTEMROOT",
            "WINDIR",
            "TEMP",
            "TMP",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "PATHEXT",
            "COMSPEC",
            "RUNTIME_LEASE_SECONDS",
            "RUNTIME_STATEMENT_TIMEOUT_MS",
            "RUNTIME_LOCK_TIMEOUT_MS",
            "RUNTIME_CONNECT_TIMEOUT_SECONDS",
            "RUNTIME_POOL_TIMEOUT_SECONDS",
            "FAILURELAB_ENVIRONMENT_ID",
            "FAILURELAB_POLICY_VERSION",
            "FAILURELAB_IDENTITIES_JSON",
            "FAILURELAB_TRUSTED_SOURCES_JSON",
            "FAILURELAB_ROLLBACK_GENERATIONS",
        }
        env = {
            key: value for key, value in os.environ.items() if key.upper() in allowed
        }
        env["DATABASE_URL"] = env["RUNTIME_DATABASE_URL"] = self.database_url
        if self.environment:
            env["FAILURELAB_ENVIRONMENT_ID"] = self.environment
        if not continuation and (key := os.getenv("DEEPSEEK_API_KEY", "").strip()):
            env["OPENAI_API_KEY"] = key
        env.update(
            OPENAI_MODEL="deepseek-flash",
            OPENAI_BASE_URL="https://api.deepseek.com",
            REVIEWER_ENABLED="0",
            PYTHONDONTWRITEBYTECODE="1",
        )
        return env

    @staticmethod
    def _save(folder: Path, status: str, reason: str | None = None) -> None:
        temp = folder / "state.tmp"
        temp.write_text(
            json.dumps({"status": status, "reason": reason}), encoding="utf-8"
        )
        temp.replace(folder / "state.json")

    def _launch(
        self, folder: Path, args: list[str], *, continuation: bool = False
    ) -> None:
        self._save(folder, "RUNNING")

        env = self._environment(continuation=continuation)

        def invoke() -> tuple[str, str | None]:
            logname = "execution.log" if continuation else "model.log"
            with (folder / logname).open("xb") as log:
                result = subprocess.run(
                    [sys.executable, "-B", *args],
                    cwd=WORKTREE,
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=180,
                    check=False,
                )
            if result.returncode:
                return (
                    "STOPPED",
                    "CHECK_EXECUTION_RECEIPTS" if continuation else "RUNNER_EXITED",
                )
            if continuation:
                verification = self._load(folder / "verification.json")
                if verification.get("status") == "LIVE_VERIFIED":
                    return "VERIFIED", None
                return "STOPPED", "REVIEW_EXECUTION_RECEIPTS"
            if self.profile == "ROLLBACK_R3":
                if self._proposal(folder):
                    return "AWAITING_APPROVAL", None
                return "STOPPED", "PROPOSAL_UNAVAILABLE"
            manifest = self._load(folder / "artifacts" / "run-manifest.json")
            if manifest.get("run_status") == "LIVE_VERIFIED":
                return "VERIFIED", None
            return "STOPPED", "REVIEW_RUN_ARTIFACTS"

        async def run() -> None:
            try:
                status, reason = await asyncio.to_thread(invoke)
            except subprocess.TimeoutExpired:
                status, reason = "STOPPED", "RUNNER_TIMEOUT_CHECK_RECEIPTS"
            except (OSError, subprocess.SubprocessError):
                status, reason = "STOPPED", "RUNNER_FAILED"
            self._save(folder, status, reason)

        self.running = asyncio.create_task(run())

    async def _preflight(self, scenario: Scenario, database: str) -> str:
        if not os.getenv("DEEPSEEK_API_KEY", "").strip():
            raise HTTPException(
                409, "DeepSeek credentials are not configured on the Host"
            )
        if scenario == "CANARY_R1" and self.environment != "autonomous-canary-isolated":
            raise HTTPException(409, "Use the Canary acceptance environment")
        if scenario == "ROLLBACK_R3":
            self.command("PREPARE")
            self.command("EXECUTE")
        try:
            if await asyncio.to_thread(self._git, "status", "--porcelain=v1"):
                raise HTTPException(
                    409, "Commit local source changes before running live"
                )
            sha = await asyncio.to_thread(self._git, "rev-parse", "HEAD")
        except (OSError, subprocess.SubprocessError) as exc:
            raise HTTPException(
                409, "Unable to validate the local Git checkout"
            ) from exc
        await self._database_preflight(scenario, database)
        return sha

    async def start(self, cmd: StartRun, environments: tuple[str, ...]) -> dict:
        if self.environment not in environments:
            raise HTTPException(403, "Operator is outside the acceptance environment")
        scenario, folder, db = self.configuration()
        if scenario != cmd.scenario:
            raise HTTPException(409, "Scenario does not match this Host")
        if folder.exists():
            raise HTTPException(409, "This isolated run has already been started")
        sha = await self._preflight(scenario, db)
        output = str(folder / "artifacts")
        if scenario == "CANARY_R1":
            args = [
                "-m",
                "evaluation.autonomous_canary_e2e",
                "--output-dir",
                output,
                "--expected-sha",
                sha,
            ]
        else:
            args = [
                str(self.command("PREPARE")),
                "--isolated-db",
                db,
                "--output-dir",
                output,
                "--verifier-actor-id",
                VERIFIER,
            ]
        try:
            folder.mkdir(parents=True, exist_ok=False)
        except FileExistsError as exc:
            raise HTTPException(
                409, "This isolated run has already been started"
            ) from exc
        self._launch(folder, args)
        return self.view(environments)

    async def _permissions(self, task_id: UUID) -> PermissionState | None:
        def query(session):
            session.execute(text("SET TRANSACTION READ ONLY"))
            row = session.get(PermissionStateRow, task_id)
            if row is None:
                return None
            return PermissionState.model_validate_json(json.dumps(row.state))

        return await self.store._run(query)

    async def _approved_grant(self, proposal: ProposalSummary) -> UUID | None:
        state = await self._permissions(proposal.task_id)
        if state is None:
            return None
        approval = state.proposal_authorizations.get(proposal.proposal_id)
        if approval is None or approval.status != "APPROVED" or not approval.grant_id:
            return None
        grant = state.grants.get(approval.grant_id)
        if (
            grant is None
            or grant.status != "ACTIVE"
            or grant.used
            or not approval.approval_id
            or grant.grant_id != approval.grant_id
            or grant.task_id != proposal.task_id
            or grant.capture_artifact_id != proposal.capture_artifact_id
            or grant.fingerprint != proposal.operation_fingerprint
            or grant.scope.proposal.target.environment_id != self.environment
            or grant.repair_proposal != approval.binding
            or grant.human_approval_id != approval.approval_id
            or grant.expires_at <= datetime.now(UTC)
        ):
            return None
        return grant.grant_id

    async def continue_run(
        self, cmd: ContinueRun, environments: tuple[str, ...], *, inspect
    ) -> dict:
        if self.environment not in environments:
            raise HTTPException(403, "Operator is outside the acceptance environment")
        scenario, folder, db = self.configuration()
        proposal = self._proposal(folder)
        if (
            scenario != "ROLLBACK_R3"
            or not proposal
            or self.view(environments)["status"] != "AWAITING_APPROVAL"
        ):
            raise HTTPException(409, "No eligible Proposal in this run")
        inspected = await inspect(proposal.task_id, proposal.proposal_id)
        if inspected["status"] != "APPROVED":
            raise HTTPException(409, "The formal Host has not approved this Proposal")
        binding = inspected.get("proposal", {}).get("capture_binding")
        if (
            not isinstance(binding, dict)
            or binding.get("task_id") != str(proposal.task_id)
            or binding.get("capture_artifact_id") != str(proposal.capture_artifact_id)
            or binding.get("operation_fingerprint") != proposal.operation_fingerprint
            or binding.get("ledger_revision") != proposal.ledger_revision
            or binding.get("environment_id") != self.environment
            or await self._approved_grant(proposal) != cmd.grant_id
        ):
            raise HTTPException(409, "Grant does not match the approved Proposal")
        script = self.command("EXECUTE")
        try:
            (folder / "continuation.started").touch(exist_ok=False)
        except FileExistsError as exc:
            raise HTTPException(409, "Execution was already submitted") from exc
        # The existing continuation validates and consumes the real Grant and
        # Permit under the pinned operation and checks independent verification.
        self._launch(
            folder,
            [
                str(script),
                "--isolated-db",
                db,
                "--task-id",
                str(proposal.task_id),
                "--grant-id",
                str(cmd.grant_id),
                "--expected-proposal-id",
                str(proposal.proposal_id),
                "--expected-capture-artifact-id",
                str(proposal.capture_artifact_id),
                "--expected-operation-fingerprint",
                proposal.operation_fingerprint,
                "--expected-ledger-revision",
                str(proposal.ledger_revision),
                "--verifier-actor-id",
                VERIFIER,
                "--output",
                str(folder / "verification.json"),
            ],
            continuation=True,
        )
        return self.view(environments)
