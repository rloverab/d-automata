"""Fábrica de filtros por configuración (fuente única vivo/backtest).

Formato YAML (lista ordenada; el orden de aplicación importa):
    filters:
      - name: volatility_regime_v2
        params: {window: 20, min_efficiency: 0.15, spike_multiplier: 4.0, warmup_ticks: 50}

Gobernanza: fail-fast ante nombres o parámetros inválidos (el bot NO arranca
con un filtro mal configurado). Default `filters: []` = sin cambio de conducta.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Callable, Optional

import yaml

from dautomata.config.risk_config import CONFIG_ROOT
from dautomata.filters.base import Filter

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

def _build_calibrated_prob(params): 
    from dautomata.filters.calibrated_prob_gate import CalibratedProbGate
    return CalibratedProbGate(**params)

def _build_entropy_tier(params):
    from dautomata.filters.entropy_tier_gate import EntropyTierGate
    return EntropyTierGate(**params)

def _build_circuit_breaker(params):
    from dautomata.filters.round_circuit_breaker import RoundCircuitBreaker
    return RoundCircuitBreaker(**params)

def _build_session_guard(params):
    from dautomata.filters.session_guard import SessionGuard
    return SessionGuard(**params)

def _build_saturated_prob(params: dict) -> Filter:
    from dautomata.filters.saturated_prob_gate import SaturatedProbGate
    return SaturatedProbGate(**params)

def _build_momentum_confirmation(params: dict) -> Filter:
    from dautomata.filters.momentum_confirmation_gate import MomentumConfirmationGate
    p = dict(params)
    if "directions" in p: p["directions"] = tuple(p["directions"])
    return MomentumConfirmationGate(**p)

def _build_trend_regime(params: dict) -> Filter:
    from dautomata.filters.trend_regime_filter import TrendRegimeFilter
    return TrendRegimeFilter(**params)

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
}


def build_filters(specs: Optional[list[dict[str, Any]]]) -> list[Filter]:
    """Construye la cadena de filtros desde specs YAML. Validación fail-fast."""
    filters: list[Filter] = []
    for spec in specs or []:
        name = spec.get("name")
        params = spec.get("params") or {}
        if name not in REGISTRY:
            raise RuntimeError(f"Filtro desconocido: '{name}'. Disponibles: {sorted(REGISTRY)}")
        try:
            filters.append(REGISTRY[name](params))
        except (TypeError, ValueError) as e:
            raise RuntimeError(f"Parámetros inválidos para filtro '{name}': {e}") from e
    return filters


def load_filters(*, profile: Optional[str] = None, config_root: Path = CONFIG_ROOT) -> list[Filter]:
    """Carga config/engine.yaml (sección filters) + overlay de perfil."""
    def _section(path: Path) -> Optional[list]:
        if not path.exists():
            return None
        with path.open("r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}
        return raw.get("filters")

    specs = _section(config_root / "engine.yaml") or []
    if profile:
        overlay = _section(config_root / "profiles" / f"{profile}.yaml")
        if overlay is not None:
            specs = overlay
    if specs:
        logger.info("Filtros activos (%s): %s", profile or "base", [s.get("name") for s in specs])
    return build_filters(specs)