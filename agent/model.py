"""DeepSeek non-thinking structured tool calls using ChatOpenAI."""

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any, Literal

from langchain_core.language_models import LanguageModelInput
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_core.messages.ai import UsageMetadata
from langchain_openai import ChatOpenAI
from pydantic import Field

from agent.decisions import (
    CallTool,
    ClosingEnvelope,
    Complete,
    DecisionEnvelope,
    Proposal,
    ReviewedClosing,
    ReviewedEnvelope,
    Unresolved,
    UpdateLedger,
    Yield,
)
from agent.model_context import model_context
from agent.nodes.investigate import (
    MODEL_OUTPUT_TRUNCATED,
    ModelDecision,
    TruncatedModelOutput,
)
from agent.trace import artifact_ids, content_digest, current_trace
from runtime.clock import elapsed, monotonic_now

GUIDANCE_VERSION = "operational-2.1"

COMPACT_REPAIR_REPORT = (
    "\nKeep the report and each Finding concise. Cite persisted Artifact IDs without "
    "repeating evidence or the same explanation in the report, Ledger and repair handoff. "
    "If a multi-item Ledger patch and a report would be long together, submit UPDATE_LEDGER "
    "first while it is available, then report against the resulting revision."
)
TRUNCATION_RECOVERY = (
    "\nThe previous response reached the output limit. Nothing from that response was "
    "applied. Use the current Ledger and stored evidence. Submit one smaller, complete "
    "decision with short factual text and the required evidence and Claim references. "
    "When UPDATE_LEDGER is available, submit only the necessary Ledger changes in that "
    "decision before writing the final report. Do not repeat completed reads or patches. "
    "When only closure is allowed, submit a compact allowed closure and include any "
    "required Ledger correction."
)


class DeepSeekChatOpenAI(ChatOpenAI):
    """Keep DeepSeek's token field after LangChain normalizes OpenAI parameters."""

    def _get_request_payload(
        self,
        input_: LanguageModelInput,
        *,
        stop: list[str] | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        # langchain-openai 1.8.0 renames max_tokens for OpenAI. DeepSeek
        # Chat Completions accepts max_tokens, so restore it before SDK dispatch.
        if "max_completion_tokens" in payload:
            payload["max_tokens"] = payload.pop("max_completion_tokens")
        trace = current_trace()
        if trace is not None:
            messages = payload.get("messages")
            working: dict[str, Any] = {}
            if isinstance(messages, list) and messages:
                human = messages[-1]
                if isinstance(human, dict) and isinstance(human.get("content"), str):
                    try:
                        decoded = json.loads(human["content"])
                        if isinstance(decoded, dict):
                            working = decoded
                    except ValueError:
                        pass
            ledger = working.get("ledger")
            parameters = {
                key: payload.get(key)
                for key in (
                    "max_tokens",
                    "temperature",
                    "top_p",
                    "thinking",
                    "tool_choice",
                    "parallel_tool_calls",
                )
                if key in payload
            }
            trace.model_parameters = parameters
            trace.emit(
                "model_request",
                model=payload.get("model"),
                guidance_version=GUIDANCE_VERSION,
                parameters=parameters,
                system_message_digest=content_digest(messages[0].get("content"))
                if isinstance(messages, list)
                and messages
                and isinstance(messages[0], dict)
                else None,
                ledger_revision=ledger.get("revision")
                if isinstance(ledger, dict)
                else None,
                visible_artifact_ids=artifact_ids(working),
                exposed_tool_catalog=working.get("tools", []),
                messages=messages,
                tools=payload.get("tools"),
            )
        return payload

    def _create_chat_result(
        self, response: Any, generation_info: dict | None = None
    ) -> Any:
        trace = current_trace()
        if trace is not None:
            try:
                data = (
                    response
                    if isinstance(response, dict)
                    else response.model_dump(warnings=False)
                    if hasattr(response, "model_dump")
                    else {}
                )
            except Exception:  # noqa: BLE001 - preserve provider parsing behavior
                data = {}
            choices = data.get("choices") if isinstance(data, dict) else None
            visible_choices: list[dict[str, Any]] = []
            if isinstance(choices, list):
                for index, choice in enumerate(choices):
                    message = (
                        choice.get("message", {}) if isinstance(choice, dict) else {}
                    )
                    if not isinstance(message, dict):
                        message = {}
                    visible_choices.append(
                        {
                            "choice_index": index,
                            "content": message.get("content"),
                            "tool_calls": message.get("tool_calls", []),
                            "finish_reason": choice.get("finish_reason")
                            if isinstance(choice, dict)
                            else None,
                        }
                    )
            raw_calls = visible_choices[0]["tool_calls"] if visible_choices else []
            trace.raw_provider_calls = raw_calls if isinstance(raw_calls, list) else []
            trace.emit(
                "provider_response_raw",
                choices=visible_choices,
                model=data.get("model") if isinstance(data, dict) else None,
                usage=data.get("usage") if isinstance(data, dict) else None,
            )
        return super()._create_chat_result(response, generation_info)


def _compact_schema(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _compact_schema(child)
            for key, child in value.items()
            if key not in {"title", "default", "discriminator"}
        }
    if isinstance(value, list):
        return [_compact_schema(child) for child in value]
    return value


class _WaitForRead(Proposal):
    type: Literal["YIELD"]
    reason: str = Field(min_length=1, max_length=1000, pattern=r"\S")
    unresolved_items: Unresolved
    wait_for: Literal["EXTERNAL_EVIDENCE", "DEPENDENCY_RECOVERY"]


class _CanaryRead(Proposal):
    decision: Annotated[CallTool | _WaitForRead, Field(discriminator="type")]


class _CanaryAssessment(Proposal):
    decision: Annotated[UpdateLedger | Complete | Yield, Field(discriminator="type")]


def _decision_tool(
    envelope: type[DecisionEnvelope]
    | type[ClosingEnvelope]
    | type[ReviewedEnvelope]
    | type[ReviewedClosing]
    | type[_CanaryRead]
    | type[_CanaryAssessment],
    *,
    repair_claims: bool = False,
) -> dict[str, Any]:
    parameters = envelope.model_json_schema()
    if not repair_claims and "RepairHandoff" in parameters["$defs"]:
        # Preserve the historical provider schema for previously configured callers.
        definitions = parameters["$defs"]
        definitions["RepairHandoff"]["properties"].pop("claims", None)
        definitions.pop("RepairClaim", None)
    return {
        "type": "function",
        "function": {
            "name": DecisionEnvelope.__name__,
            "description": "Propose exactly one decision using current evidence.",
            "strict": False,
            "parameters": _compact_schema(parameters),
        },
    }


def investigation_client() -> DeepSeekChatOpenAI:
    return DeepSeekChatOpenAI(
        model=os.environ["OPENAI_MODEL"],
        base_url=os.getenv("OPENAI_BASE_URL") or "https://api.deepseek.com",
        max_retries=0,
        timeout=30,
        max_tokens=2200,
        extra_body={"thinking": {"type": "disabled"}},
    )


def openai_decider(
    prompt: str,
    *,
    on_usage: Callable[[UsageMetadata | None], None] | None = None,
    repair_claims: bool = False,
    canary: bool = False,
) -> ModelDecision:
    reviewed = os.getenv("REVIEWER_ENABLED") == "1"
    if canary and (repair_claims or reviewed):
        raise ValueError("The isolated Canary does not use Broker claims or Reviewer")
    guidance = (
        ""
        if canary
        else (Path(__file__).with_name("prompts") / "operational.md").read_text(
            encoding="utf-8"
        )
    )
    client = investigation_client()

    def bind(tool: dict[str, Any]):
        return client.bind_tools(
            [tool], tool_choice="required", parallel_tool_calls=False, strict=False
        )

    investigate = bind(
        _decision_tool(
            _CanaryRead
            if canary
            else ReviewedEnvelope
            if reviewed
            else DecisionEnvelope,
            repair_claims=repair_claims,
        )
    )
    assess = bind(_decision_tool(_CanaryAssessment)) if canary else None
    close = bind(
        _decision_tool(
            ReviewedClosing if reviewed else ClosingEnvelope,
            repair_claims=repair_claims,
        )
    )

    async def decide(context: dict[str, object]) -> object:
        bound = investigate
        progress = context.get("investigation_progress")
        if context.get("closing"):
            bound = close
        elif (
            assess is not None
            and isinstance(progress, dict)
            and progress.get("canary_observation")
        ):
            bound = assess
        feedback = context.get("schema_feedback")
        retrying_truncation = (
            isinstance(feedback, dict)
            and feedback.get("code") == MODEL_OUTPUT_TRUNCATED
        )
        trace = current_trace()
        if trace is not None:
            trace.raw_provider_calls = []
            trace.selected_proposal_id = None
        started = monotonic_now()
        messages = [
            SystemMessage(
                content=prompt
                + "\n\n"
                + guidance
                + "\n每轮只有第一个 DecisionEnvelope 提案会被处理，其余提案全部丢弃。"
                "必须等实际执行结果和最新 Ledger 返回后，再选择下一个行动。"
                + (COMPACT_REPAIR_REPORT if repair_claims else "")
                + (TRUNCATION_RECOVERY if retrying_truncation else "")
            ),
            HumanMessage(
                content=json.dumps(
                    model_context(context),
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            ),
        ]
        try:
            raw = await bound.ainvoke(messages)
        except Exception as exc:
            if trace is not None:
                trace.emit(
                    "model_request_failed",
                    error_type=type(exc).__name__,
                    request_latency_ms=round(elapsed(started, monotonic_now()) * 1000),
                )
            raise
        if on_usage is not None:
            on_usage(raw.usage_metadata if isinstance(raw, AIMessage) else None)
        finish_reason = (
            raw.response_metadata.get("finish_reason")
            if isinstance(raw, AIMessage)
            else None
        )
        truncated = finish_reason in ("length", "max_tokens")
        if trace is not None:
            usage = raw.usage_metadata if isinstance(raw, AIMessage) else None
            if usage:
                trace.total_input_tokens += usage.get("input_tokens", 0)
                trace.total_output_tokens += usage.get("output_tokens", 0)
                details = usage.get("input_token_details") or {}
                trace.total_cached_tokens += details.get("cache_read", 0)
            original = trace.raw_provider_calls
            invalid = bool(isinstance(raw, AIMessage) and raw.invalid_tool_calls)
            rejection = MODEL_OUTPUT_TRUNCATED if truncated else None
            if invalid and rejection is None:
                rejection = "INVALID_TOOL_CALL_IN_RESPONSE"
            parsed = raw.tool_calls if isinstance(raw, AIMessage) else []
            candidates = []
            for order, call in enumerate(original):
                call_record = call if isinstance(call, dict) else {}
                function = call_record.get("function")
                if not isinstance(function, dict):
                    function = {}
                arguments = function.get("arguments")
                try:
                    proposal = (
                        json.loads(arguments) if isinstance(arguments, str) else None
                    )
                except (ValueError, TypeError, RecursionError):
                    proposal = None
                decision = (
                    proposal.get("decision") if isinstance(proposal, dict) else None
                )
                candidates.append(
                    {
                        "order": order,
                        "proposal_id": call_record.get("id"),
                        "trace_proposal_id": f"{trace.run_id}:{trace.sequence + 1}:{order}",
                        "function_name": function.get("name"),
                        "raw_arguments": arguments,
                        "proposal": proposal,
                        "action_type": decision.get("type")
                        if isinstance(decision, dict)
                        else None,
                        "tool_name": decision.get("tool_name")
                        if isinstance(decision, dict)
                        else None,
                        "arguments": decision.get("arguments")
                        if isinstance(decision, dict)
                        else None,
                        "disposition": "rejected"
                        if rejection
                        else "accepted"
                        if order == 0
                        and function.get("name") == DecisionEnvelope.__name__
                        and parsed
                        else "discarded"
                        if order
                        else "rejected",
                        "reason": rejection
                        if rejection
                        else "LATER_PROPOSAL"
                        if order
                        else "FUNCTION_NAME_MISMATCH"
                        if function.get("name") != DecisionEnvelope.__name__
                        else None,
                    }
                )
            if candidates and candidates[0]["disposition"] == "accepted":
                trace.selected_proposal_id = str(candidates[0]["trace_proposal_id"])
            trace.emit(
                "model_response",
                raw_content=raw.content if isinstance(raw, AIMessage) else None,
                candidates=candidates,
                parsed_tool_calls=parsed,
                invalid_tool_calls=raw.invalid_tool_calls
                if isinstance(raw, AIMessage)
                else [],
                finish_reason=finish_reason,
                selected_proposal_id=candidates[0]["proposal_id"]
                if candidates and candidates[0]["disposition"] == "accepted"
                else None,
                adapter_result="TRUNCATED"
                if truncated
                else "FIRST"
                if candidates and candidates[0]["disposition"] == "accepted"
                else "NONE",
                usage=usage,
                request_latency_ms=round(elapsed(started, monotonic_now()) * 1000),
            )
        if truncated:
            return TruncatedModelOutput(str(finish_reason))
        if (
            not isinstance(raw, AIMessage)
            or raw.invalid_tool_calls
            or not raw.tool_calls
        ):
            return None
        call = raw.tool_calls[0]
        # Some DeepSeek responses contain multiple calls despite parallel_tool_calls=False.
        # Only the first proposal in provider order is eligible. Discard all later
        # proposals so they cannot run against evidence or a Ledger they never observed.
        # Reject responses with malformed calls above: LangChain separates invalid
        # calls, so their original position relative to parsed calls is unavailable.
        return call["args"] if call["name"] == DecisionEnvelope.__name__ else None

    return decide
