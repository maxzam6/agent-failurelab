"""Trusted per-execution limits, counted before external work starts."""

import math
from dataclasses import dataclass
from time import monotonic


@dataclass(frozen=True)
class ExecutionLimits:
    llm_turns: int = 20
    tool_calls: int = 8
    context_needs: int = 24
    seconds: float = 120

    def __post_init__(self) -> None:
        for count in (self.llm_turns, self.tool_calls, self.context_needs):
            if type(count) is not int or count < 1:
                raise ValueError("Execution counts must be positive integers.")
        if not math.isfinite(self.seconds) or self.seconds <= 0:
            raise ValueError("Execution time must be positive and finite.")


class ExecutionBudget:
    def __init__(self, limits: ExecutionLimits) -> None:
        self.limits = limits
        self.llm_turns = self.tool_calls = self.context_needs = 0
        self.deadline = monotonic() + limits.seconds

    def remaining_seconds(self) -> float:
        return max(0.0, self.deadline - monotonic())

    def reserve_tool(self) -> bool:
        if self.tool_calls >= self.limits.tool_calls or self.remaining_seconds() == 0:
            return False
        self.tool_calls += 1
        return True

    def remaining(self) -> dict[str, int | float]:
        return {
            "llm_turns": self.limits.llm_turns - self.llm_turns,
            "tool_calls": self.limits.tool_calls - self.tool_calls,
            "context_needs": self.limits.context_needs - self.context_needs,
            "seconds": self.remaining_seconds(),
        }
