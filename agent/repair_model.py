"""Provider adapter for the Repair Agent's structured proposal protocol."""

import json

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from agent.model import investigation_client
from agent.repair_planner import (
    PlanningDecision,
    PlanningModel,
    PlanningReply,
    PlanningTurn,
)

REPAIR_GUIDANCE = (
    "Plan a read-only repair proposal for human review. Use only registered Action IDs and "
    "the current Finding, Claim and Artifact references. Compare the preferred action "
    "with other listed actions or with holding and gathering evidence. Describe expected "
    "effects, uncertainties, verification and compensation as proposals. Treat Runtime "
    "blockers and counterevidence as authoritative. Request read-only investigation if "
    "evidence is missing. You have no execution tools. Submit exactly one planning decision."
)


def openai_repair_planner() -> PlanningModel:
    """Construct the configured provider adapter. The caller controls whether it is used."""
    client = investigation_client()
    tool = {
        "type": "function",
        "function": {
            "name": "PlanningDecision",
            "description": "Submit one structured Repair planning decision.",
            "parameters": PlanningDecision.model_json_schema(),
        },
    }

    async def plan(turn: PlanningTurn) -> PlanningReply:
        bound = client.bind_tools(
            [tool],
            tool_choice="required",
            parallel_tool_calls=False,
            strict=False,
            max_tokens=turn.max_output_tokens,
        )
        response = await bound.ainvoke(
            [
                SystemMessage(content=REPAIR_GUIDANCE),
                HumanMessage(content=json.dumps(turn.context, ensure_ascii=False)),
            ]
        )
        if not isinstance(response, AIMessage):
            return PlanningReply(None)
        truncated = response.response_metadata.get("finish_reason") in {
            "length",
            "max_tokens",
        }
        calls = response.tool_calls
        payload = (
            calls[0]["args"]
            if len(calls) == 1
            and calls[0]["name"] == "PlanningDecision"
            and not response.invalid_tool_calls
            else None
        )
        usage = response.usage_metadata
        return PlanningReply(
            payload,
            truncated=truncated,
            total_tokens=usage["total_tokens"] if usage else None,
        )

    return plan
