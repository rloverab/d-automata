"""Fábrica de filtros por configuración (fuente única vivo/backtest).

YAML (nivel superior, NO bajo risk:):
    filters:            # cadena global (fallback, comportamiento actual)
      - name: trend_regime
        params: {...}
    strategy_filters:   # NUEVO: cadenas independientes por estrategia
      shannon_entropy:
        mode: replace
        chain: [{name: saturated_prob_gate, params: {max_prob: 0.95}}]
      z_score_reversion:
        mode: extend    # global primero, luego la propia
        chain: [{name: momentum_confirmation_gate, params: {min_run: 3}}]

Precedencia: inyección explícita (tests) > cadena propia (replace/extend) > global > [].
Gobernanza: fail-fast ante nombres/params/estrategias desconocidos.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Callable, Optional

import yaml

from dautomata.config.risk_config import CONFIG_ROOT
from dautomata.filters.base import Filter
from dautomata.filters.config import FilterSpec, FiltersConfig, StrategyFilterChain

logger = logging.getLogger(__name__)


def _build_volatility(params: dict) -> Filter:
    from dautomata.config.filters_config import VolatilityParams
    from dautomata.filters.volatility_filter import VolatilityFilter
    return VolatilityFilter(VolatilityParams(**params))

def _build_spread_trend(params: dict) -> Filter:
    from dautomata.filters.spread_trend_filter import SpreadTrendFilter
    return SpreadTrendFilter(**params)

def _build_volatility_regime(params: dict) -> Filter:
    from dautomata.filters.volatility_regime_filter import VolatilityRegimeFilter
    return VolatilityRegimeFilter(**params)

def _build_volatility_regime_v2(params: dict) -> Filter:
    from dautomata.filters.volatility_regime_spike import VolatilityRegimeSpikeFilter
    return VolatilityRegimeSpikeFilter(**params)

def _build_calibrated_prob(params: dict) -> Filter:
    from dautomata.filters.calibrated_prob_gate import CalibratedProbGate
    return CalibratedProbGate(**params)

def _build_entropy_tier(params: dict) -> Filter:
    from dautomata.filters.entropy_tier_gate import EntropyTierGate
    return EntropyTierGate(**params)

def _build_circuit_breaker(params: dict) -> Filter:
    from dautomata.filters.round_circuit_breaker import RoundCircuitBreaker
    return RoundCircuitBreaker(**params)

def _build_session_guard(params: dict) -> Filter:
    from dautomata.filters.session_guard import SessionGuard
    return SessionGuard(**params)

def _build_saturated_prob(params: dict) -> Filter:
    from dautomata.filters.saturated_prob_gate import SaturatedProbGate
    return SaturatedProbGate(**params)

def _build_momentum_confirmation(params: dict) -> Filter:
    from dautomata.filters.momentum_confirmation_gate import MomentumConfirmationGate
    p = dict(params)
    if "directions" in p:
        p["directions"] = tuple(p["directions"])
    return MomentumConfirmationGate(**p)

def _build_trend_regime(params: dict) -> Filter:
    from dautomata.filters.trend_regime_filter import TrendRegimeFilter
    return TrendRegimeFilter(**params)

def _build_session_equity(params: dict) -> Filter:
    from dautomata.filters.session_equity_guard import SessionEquityGuard
    return SessionEquityGuard(**params)

REGISTRY: dict[str, Callable[[dict], Filter]] = {
    "volatility": _build_volatility,
    "spread_trend": _build_spread_trend,
    "volatility_regime": _build_volatility_regime,
    "volatility_regime_spike": _build_volatility_regime_v2,
    "volatility_regime_v2": _build_volatility_regime_v2,  # alias histórico
    "calibrated_prob_gate": _build_calibrated_prob,
    "entropy_tier_gate": _build_entropy_tier,
    "round_circuit_breaker": _build_circuit_breaker,
    "session_guard": _build_session_guard,
    "saturated_prob_gate": _build_saturated_prob,
    "momentum_confirmation_gate": _build_momentum_confirmation,
    "trend_regime": _build_trend_regime,
    "session_equity_guard": _build_session_equity,
}


def build_filters(specs: Optional[list[dict[str, Any]]]) -> list[Filter]:
    """Construye la cadena desde specs YAML (dict o FilterSpec). Fail-fast."""
    filters: list[Filter] = []
    for spec in specs or []:
        if isinstance(spec, FilterSpec):
            spec = spec.model_dump()
        name = spec.get("name")
        params = spec.get("params") or {}
        if name not in REGISTRY:
            raise RuntimeError(f"Filtro desconocido: '{name}'. Disponibles: {sorted(REGISTRY)}")
        try:
            filters.append(REGISTRY[name](params))
        except (TypeError, ValueError) as e:
            raise RuntimeError(f"Parámetros inválidos para filtro '{name}': {e}") from e
    return filters


def _read_section(path: Path, key: str) -> Any:
    if not path.exists():
        return None
    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    return raw.get(key)


def load_filters_config(
    *, profile: Optional[str] = None, config_root: Path = CONFIG_ROOT
) -> FiltersConfig:
    """engine.yaml (filters/strategy_filters) + overlay de perfil (reemplaza por clave)."""
    global_specs = _read_section(config_root / "engine.yaml", "filters") or []
    per_strategy_raw = _read_section(config_root / "engine.yaml", "strategy_filters") or {}
    if profile:
        ppath = config_root / "profiles" / f"{profile}.yaml"
        overlay = _read_section(ppath, "filters")
        if overlay is not None:
            global_specs = overlay
        overlay_ps = _read_section(ppath, "strategy_filters")
        if overlay_ps is not None:
            per_strategy_raw = overlay_ps

    cfg = FiltersConfig(
        global_chain=[FilterSpec.model_validate(s) for s in global_specs],
        per_strategy={k: StrategyFilterChain.model_validate(v) for k, v in per_strategy_raw.items()},
    )

    # Fail-fast: claves de estrategia deben existir en el registro (import perezoso anti-ciclo).
    from dautomata.strategies import STRATEGY_REGISTRY
    unknown = set(cfg.per_strategy) - set(STRATEGY_REGISTRY)
    if unknown:
        raise RuntimeError(f"strategy_filters con estrategias desconocidas: {sorted(unknown)}")
    return cfg


def load_filters(
    *,
    profile: Optional[str] = None,
    strategy: Optional[str] = None,
    config_root: Path = CONFIG_ROOT,
) -> list[Filter]:
    """Retrocompatible: sin `strategy` devuelve la cadena global exacta de hoy."""
    cfg = load_filters_config(profile=profile, config_root=config_root)
    specs = cfg.resolve(strategy)
    if specs:
        logger.info("Filtros activos (%s/%s): %s",
                    profile or "base", strategy or "global", [s.name for s in specs])
    return build_filters([s.model_dump() for s in specs])