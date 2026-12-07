"""Versioned local investigation guidance."""

from pathlib import Path

from pydantic import BaseModel, ConfigDict


class Skill(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    version: str
    description: str
    goal: str
    inputs: tuple[str, ...]
    method: tuple[str, ...]
    tools: tuple[str, ...]
    outputs: tuple[str, ...]
    completion: tuple[str, ...]


class SkillRegistry:
    def __init__(self, skills: tuple[Skill, ...]) -> None:
        self._skills = {skill.name: skill for skill in skills}
        if len(self._skills) != len(skills):
            raise ValueError("Duplicate Skill name.")

    @classmethod
    def local(cls) -> "SkillRegistry":
        skill = (
            Path(__file__).with_name("skills").joinpath("consumer-regression.v3.json")
        )
        return cls((Skill.model_validate_json(skill.read_text(encoding="utf-8")),))

    def get(self, name: str) -> Skill | None:
        return self._skills.get(name)

    def catalog(self) -> dict[str, str]:
        return {name: skill.description for name, skill in self._skills.items()}
