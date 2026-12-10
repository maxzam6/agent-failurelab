"""Trusted per-execution limits, counted before external work starts."""

import math
from dataclasses import dataclass

from runtime.clock import elapsed, monotonic_now

CLOSING_TURNS = 2
CLOSING_SECONDS = 15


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
        self._start = monotonic_now()

    def remaining_seconds(self) -> float:
        return max(0.0, self.limits.seconds - elapsed(self._start, monotonic_now()))

    def reserve_tool(self) -> bool:
        if self.tool_calls >= self.limits.tool_calls or self.remaining_seconds() == 0:
            return False
        self.tool_calls += 1
        return True

    def closing(self) -> bool:
        remaining_turns = self.limits.llm_turns - self.llm_turns
        # Small test or caller-provided limits still permit an initial decision.
        reserved_turns = min(CLOSING_TURNS, self.limits.llm_turns - 1)
        return (
            remaining_turns <= reserved_turns
            or self.tool_calls >= self.limits.tool_calls
            or self.remaining_seconds() <= min(CLOSING_SECONDS, self.limits.seconds / 4)
        )

    def remaining(self) -> dict[str, int | float]:
        return {
            "llm_turns": self.limits.llm_turns - self.llm_turns,
            "tool_calls": self.limits.tool_calls - self.tool_calls,
            "context_needs": self.limits.context_needs - self.context_needs,
            "seconds": self.remaining_seconds(),
        }
