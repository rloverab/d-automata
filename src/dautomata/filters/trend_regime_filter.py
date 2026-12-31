"""Filtro de régimen de tendencia con política (régimen × dirección) configurable.

Clasifica UP / DOWN / RANGE sobre los últimos `window` ticks DISPONIBLES en
signal.data (sin look-ahead) y aplica una matriz de decisión YAML:

    PASS   -> deja pasar la señal tal cual
    REJECT -> devuelve None (bloquea)
    INVERT -> devuelve copia de la señal con CALL <-> PUT

Auditoría: escribe signal.extras["trend_regime"] con régimen, acción y métricas,
que viaja a CouchDB vía _save_trade_to_db (solo se descarta "_ctx").
"""
from __future__ import annotations

import logging
import math
from typing import Final, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.core.models import Signal
from dautomata.filters.base import Filter

logger = logging.getLogger(__name__)

Regime = Literal["UP", "DOWN", "RANGE"]
Action = Literal["PASS", "REJECT", "INVERT"]
Direction = Literal["CALL", "PUT"]

_FLIP: Final[dict[str, str]] = {"CALL": "PUT", "PUT": "CALL"}


class RegimeRule(BaseModel):
    """Acción por dirección de señal dentro de un régimen."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    CALL: Action = "PASS"
    PUT: Action = "PASS"


class TrendPolicy(BaseModel):
    """Matriz completa régimen -> (CALL, PUT) -> acción."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    UP: RegimeRule = RegimeRule(CALL="PASS", PUT="REJECT")
    DOWN: RegimeRule = RegimeRule(CALL="REJECT", PUT="PASS")
    RANGE: RegimeRule = RegimeRule(CALL="PASS", PUT="PASS")

    def action_for(self, regime: Regime, direction: str) -> Action:
        rule: RegimeRule = getattr(self, regime)
        action: Action = getattr(rule, direction)
        return action


class TrendRegimeParams(BaseModel):
    """Parámetros del filtro (espejo 1:1 del bloque `params` en YAML)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    window: int = Field(default=20, ge=3, le=1000)
    min_efficiency: float = Field(default=0.30, gt=0.0, le=1.0)
    min_net_move_ratio: float = Field(default=2.0, ge=0.0)
    require_slope_agreement: bool = True
    entry_only: bool = True
    on_insufficient_data: Literal["PASS", "REJECT"] = "PASS"
    policy: TrendPolicy = Field(default_factory=TrendPolicy)

    @model_validator(mode="after")
    def _sanity(self) -> TrendRegimeParams:
        if self.min_efficiency <= 0.0:
            raise ValueError("min_efficiency debe ser > 0 (0 clasificaría todo como tendencia)")
        return self


class RegimeMetrics(BaseModel):
    """Métricas expuestas para auditoría/tests."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    regime: Regime
    efficiency: float
    net: float
    slope: float
    mean_abs_delta: float
    n: int


def _slope(prices: list[float]) -> float:
    """Pendiente MCO con x = 0..n-1 (cerrada, sin dependencias externas)."""
    n = len(prices)
    if n < 2:
        return 0.0
    mean_x = (n - 1) / 2.0
    mean_y = math.fsum(prices) / n
    sxx = n * (n * n - 1) / 12.0
    if sxx <= 0.0:
        return 0.0
    sxy = math.fsum((i - mean_x) * (p - mean_y) for i, p in enumerate(prices))
    return sxy / sxx


def classify_regime(prices: list[float], params: TrendRegimeParams) -> RegimeMetrics:
    """Clasificación pura y determinista. Requiere len(prices) >= 2."""
    n = len(prices)
    if n < 2:
        return RegimeMetrics(regime="RANGE", efficiency=0.0, net=0.0,
                             slope=0.0, mean_abs_delta=0.0, n=n)

    net = prices[-1] - prices[0]
    path = math.fsum(abs(prices[i] - prices[i - 1]) for i in range(1, n))
    mean_abs = path / (n - 1)
    slope = _slope(prices)

    if path <= 0.0 or mean_abs <= 0.0:
        return RegimeMetrics(regime="RANGE", efficiency=0.0, net=net,
                             slope=slope, mean_abs_delta=mean_abs, n=n)

    efficiency = abs(net) / path
    is_trend = (
        efficiency >= params.min_efficiency
        and abs(net) >= params.min_net_move_ratio * mean_abs
    )
    if is_trend and params.require_slope_agreement:
        is_trend = slope != 0.0 and (slope > 0.0) == (net > 0.0)

    regime: Regime = "RANGE"
    if is_trend:
        regime = "UP" if net > 0.0 else "DOWN"
    return RegimeMetrics(regime=regime, efficiency=efficiency, net=net,
                         slope=slope, mean_abs_delta=mean_abs, n=n)


class TrendRegimeFilter(Filter):
    """Aplica la matriz de política al régimen detectado y la dirección de la señal."""

    def __init__(self, **params: object) -> None:
        self.params = TrendRegimeParams(**params)  # type: ignore[arg-type]

    def __call__(self, signal: Signal) -> Signal | None:
        p = self.params

        # No interrumpir la secuencia de recuperación (convención de los gates existentes).
        ctx = (signal.extras or {}).get("_ctx") or {}
        if p.entry_only and int(ctx.get("round_step", 0)) > 0:
            return signal

        # Direcciones fuera de alcance rise/fall: no se tocan.
        if signal.direction not in _FLIP:
            return signal

        quotes = [
            float(q) for t in (signal.data or [])
            if (q := getattr(t, "quote", None)) is not None
        ]
        if len(quotes) < p.window:
            return signal if p.on_insufficient_data == "PASS" else None

        m = classify_regime(quotes[-p.window:], p)
        action = p.policy.action_for(m.regime, signal.direction)

        audit = {
            "regime": m.regime,
            "action": action,
            "efficiency": round(m.efficiency, 6),
            "net": round(m.net, 8),
            "slope": round(m.slope, 10),
            "mean_abs_delta": round(m.mean_abs_delta, 8),
            "window": m.n,
            "original_direction": signal.direction,
        }
        extras = dict(signal.extras or {})
        extras["trend_regime"] = audit

        if action == "REJECT":
            logger.debug("🚫 trend_regime: %s + %s -> REJECT (eff=%.3f)",
                         m.regime, signal.direction, m.efficiency)
            return None

        if action == "INVERT":
            flipped = _FLIP[signal.direction]
            logger.info("🔀 trend_regime: %s + %s -> INVERT a %s (eff=%.3f)",
                        m.regime, signal.direction, flipped, m.efficiency)
            return signal.model_copy(update={"direction": flipped, "extras": extras})

        return signal.model_copy(update={"extras": extras})