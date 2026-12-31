"""Esquemas Pydantic V2 para cadenas de filtros globales y por estrategia."""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class FilterSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    name: str
    params: dict[str, Any] = Field(default_factory=dict)


class StrategyFilterChain(BaseModel):
    """mode=replace: solo la cadena propia. mode=extend: global + propia (en ese orden)."""
    model_config = ConfigDict(frozen=True, extra="forbid")
    mode: Literal["replace", "extend"] = "replace"
    chain: list[FilterSpec] = Field(default_factory=list)


class FiltersConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    global_chain: list[FilterSpec] = Field(default_factory=list)
    per_strategy: dict[str, StrategyFilterChain] = Field(default_factory=dict)

    def resolve(self, strategy: str | None) -> list[FilterSpec]:
        """Precedencia: cadena propia (replace/extend) > global. Sin estrategia => global."""
        if strategy and strategy in self.per_strategy:
            sc = self.per_strategy[strategy]
            if sc.mode == "extend":
                return [*self.global_chain, *sc.chain]
            return list(sc.chain)
        return list(self.global_chain)