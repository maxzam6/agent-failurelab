"""Shared semantics for planned and registered operational effects."""

from typing import Literal

EffectKind = Literal[
    "DIRECT_CHANGE", "EXPECTED_DOWNSTREAM_EFFECT", "ALLOWED_SIDE_EFFECT"
]
