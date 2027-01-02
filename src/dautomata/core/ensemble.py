"""Orquestador multi-estrategia con agregación determinista y snapshots inmutables.

- Una instancia de Strategy por entrada; nunca se comparte entre evaluaciones concurrentes.
- snapshot_ticks() copia el buffer UNA vez; el ancla T sale del propio snapshot.
- mode=sequential (default) o parallel (ThreadPoolExecutor, resultados en orden de config).
- Empate direccional y conflicto de duración resueltos por políticas Pydantic explícitas.
"""
from __future__ import annotations

import logging
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal, Optional

import yaml
from derivpy import Tick
from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.config.risk_config import CONFIG_ROOT
from dautomata.core.models import Signal
from dautomata.filters.base import Filter
from dautomata.strategies.base import Strategy

logger = logging.getLogger(__name__)

TiePolicy = Literal["veto", "priority", "confidence", "last_known"]
DurationPolicy = Literal["winner", "min", "max", "median", "mode", "reject_spread"]


class StrategyEntry(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    name: str
    weight: float = Field(default=1.0, gt=0.0)
    duration: Optional[int] = Field(default=None, ge=1, le=10)  # override; None => default de la estrategia


class EnsembleConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    strategies: list[StrategyEntry] = Field(min_length=1)
    mode: Literal["sequential", "parallel"] = "sequential"
    max_workers: int = Field(default=4, ge=1, le=16)
    deep_copy_ticks: bool = False
    tie_policy: TiePolicy = "veto"
    duration_policy: DurationPolicy = "winner"
    max_duration_spread: int = Field(default=2, ge=0)
    confidence_key: str = "conditional_prob"

    @model_validator(mode="after")
    def _unique_names(self) -> "EnsembleConfig":
        names = [s.name for s in self.strategies]
        if len(names) != len(set(names)):
            raise ValueError("estrategias duplicadas en ensemble")
        return self


def snapshot_ticks(buffer: deque[Tick], *, retries: int = 3) -> tuple[Tick, ...]:
    """Copia inmutable del buffer. Reintenta si el producer muta durante la copia.

    El ancla T se deriva del snapshot resultante (último tick), nunca de un lock.
    """
    for _ in range(retries):
        try:
            return tuple(buffer)
        except RuntimeError:  # deque mutated during iteration
            continue
    raise RuntimeError("snapshot_ticks: buffer inestable tras reintentos")


def _confidence(sig: Signal, key: str) -> float:
    v = (sig.extras or {}).get(key)
    try:
        return float(v) if v is not None else float("-inf")
    except (TypeError, ValueError):
        return float("-inf")


def aggregate(
    picks: list[tuple[str, Signal]],
    cfg: EnsembleConfig,
    *,
    last_known: Optional[str],
    anchor_epoch: Optional[float],
) -> Signal | None:
    """Agregación pura y determinista. `picks` ya viene en orden de configuración."""
    rises = [(n, s) for n, s in picks if s.direction in ("CALL", "PUT") and s.duration_unit == "t"]
    if not rises:
        return None

    weights = {e.name: e.weight for e in cfg.strategies}
    votes = {"CALL": 0.0, "PUT": 0.0}
    for n, s in rises:
        votes[s.direction] += weights.get(n, 1.0)

    if votes["CALL"] == votes["PUT"]:
        if cfg.tie_policy == "veto":
            return None
        if cfg.tie_policy == "priority":
            direction = rises[0][1].direction
        elif cfg.tie_policy == "confidence":
            direction = max(rises, key=lambda ns: _confidence(ns[1], cfg.confidence_key))[1].direction
        else:  # last_known
            if last_known not in ("CALL", "PUT"):
                return None
            direction = last_known
    else:
        direction = "CALL" if votes["CALL"] > votes["PUT"] else "PUT"

    winners = [(n, s) for n, s in rises if s.direction == direction]
    if cfg.tie_policy == "confidence":
        rep_name, rep = max(winners, key=lambda ns: _confidence(ns[1], cfg.confidence_key))
    else:
        rep_name, rep = winners[0]

    durations = sorted(s.duration for _, s in winners)
    if cfg.duration_policy == "winner":
        duration = rep.duration
    elif cfg.duration_policy == "min":
        duration = durations[0]
    elif cfg.duration_policy == "max":
        duration = durations[-1]
    elif cfg.duration_policy == "median":
        duration = durations[(len(durations) - 1) // 2]  # mediana inferior (entera, determinista)
    elif cfg.duration_policy == "mode":
        counts: dict[int, int] = {}
        for d in durations:
            counts[d] = counts.get(d, 0) + 1
        best = max(counts.values())
        duration = min(d for d, c in counts.items() if c == best)  # empate de moda => menor
    else:  # reject_spread
        if durations[-1] - durations[0] > cfg.max_duration_spread:
            return None
        duration = rep.duration

    extras: dict[str, Any] = dict(rep.extras or {})
    extras["ensemble"] = {
        "anchor_epoch": anchor_epoch,
        "mode": cfg.mode,
        "tie_policy": cfg.tie_policy,
        "duration_policy": cfg.duration_policy,
        "votes": votes,
        "winner_strategy": rep_name,
        "picks": [{"strategy": n, "direction": s.direction, "duration": s.duration} for n, s in picks],
    }
    return Signal(direction=direction, duration=duration, duration_unit="t",
                  data=list(rep.data or []), extras=extras)


class StrategyEnsemble:
    """NO es thread-safe entre evaluaciones: el consumer la llama secuencialmente."""

    def __init__(self, cfg: EnsembleConfig,
                 members: list[tuple[StrategyEntry, Strategy, list[Filter]]]) -> None:
        self.cfg = cfg
        self._members = members
        self._last_known: Optional[str] = None
        self._pool: Optional[ThreadPoolExecutor] = (
            ThreadPoolExecutor(max_workers=cfg.max_workers, thread_name_prefix="ensemble")
            if cfg.mode == "parallel" else None
        )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True)
            self._pool = None

    @property
    def primary_strategy(self) -> Strategy:
        """Estrategia representante (primera de la config) para metadatos/duración."""
        return self._members[0][1]

    def _eval_one(self, entry: StrategyEntry, strat: Strategy, chain: list[Filter],
                  snapshot: tuple[Tick, ...], ctx: dict[str, Any], inverted: bool) -> tuple[str, Optional[Signal]]:
        data = [t.model_copy(deep=True) for t in snapshot] if self.cfg.deep_copy_ticks else list(snapshot)
        sig = strat.get_signal(
            data=data,
            duration=entry.duration if entry.duration is not None else strat.config.default_duration,
            inverted_signal=inverted,
        )
        if sig is None:
            return entry.name, None
        sig.extras["_ctx"] = dict(ctx)
        for flt in chain:
            sig = flt(sig)
            if sig is None:
                break
        return entry.name, sig

    def evaluate(self, snapshot: tuple[Tick, ...], *, ctx: dict[str, Any], inverted_signal: bool) -> Signal | None:
        anchor = float(snapshot[-1].epoch) if snapshot else None
        if self._pool is None:
            results = [self._eval_one(e, s, c, snapshot, ctx, inverted_signal)
                       for e, s, c in self._members]
        else:
            futures = [self._pool.submit(self._eval_one, e, s, c, snapshot, ctx, inverted_signal)
                       for e, s, c in self._members]
            results = [f.result() for f in futures]  # orden de config, NO de finalización

        picks = [(n, s) for n, s in results if s is not None]
        merged = aggregate(picks, self.cfg, last_known=self._last_known, anchor_epoch=anchor)
        if merged is not None:
            self._last_known = merged.direction
        return merged


def load_ensemble_config(*, profile: Optional[str] = None,
                         config_root: Path = CONFIG_ROOT) -> Optional[EnsembleConfig]:
    """Lee la sección superior `ensemble:` del perfil (o engine.yaml). None => single-strategy."""
    def _section(path: Path) -> Any:
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as f:
            return (yaml.safe_load(f) or {}).get("ensemble")

    raw = _section(config_root / "engine.yaml")
    if profile:
        overlay = _section(config_root / "profiles" / f"{profile}.yaml")
        if overlay is not None:
            raw = overlay
    return EnsembleConfig.model_validate(raw) if raw is not None else None


def build_ensemble(cfg: EnsembleConfig, *, profile: Optional[str] = None) -> StrategyEnsemble:
    from dautomata.config.strategies_config import load_strategy
    from dautomata.filters.factory import load_filters
    members = []
    for entry in cfg.strategies:
        strat = load_strategy(entry.name, profile=profile)
        chain = load_filters(profile=profile, strategy=entry.name)
        members.append((entry, strat, chain))
    return StrategyEnsemble(cfg, members)