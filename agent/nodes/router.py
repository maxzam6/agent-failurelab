"""Route by decision lifecycle; domain investigation is model-directed."""

from typing import Literal


def route_next(*, stopped: bool) -> Literal["decide", "end"]:
    return "end" if stopped else "decide"
