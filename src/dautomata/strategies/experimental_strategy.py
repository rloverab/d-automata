"""Estrategia experimental de pullback con confirmación de tendencia.

Laboratorio: patrón de N ticks en una dirección + 1 tick contrario.
La dirección final depende de si el impulso previo domina al pullback.
No destinada a producción sin validación walk-forward previa.
"""
from typing import Any, Literal

import numpy as np
from derivpy import Candle, Tick
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class ExperimentalConfig(BaseModel):
    """Parámetros de ExperimentalStrategy."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    momentum_ticks: int = Field(
        default=5, ge=2, le=10,
        description="Ticks consecutivos en la misma dirección antes del pullback",
    )
    default_duration: int = Field(default=10, ge=1, le=10)


class ExperimentalStrategy(Strategy):
    """Pullback de N+1 ticks con sesgo según fuerza relativa del impulso.

    Patrón: N ticks alcistas + 1 bajista (o espejo). Si el desplazamiento
    |p[-4] - p[-2]| supera al último tick |p[-2] - p[-1]|, opera continuación;
    en caso contrario, reversión. Señal pensada para entrada en T+1.
    """

    def __init__(self, config: ExperimentalConfig | None = None) -> None:
        self.config = config or ExperimentalConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 10,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Devuelve Signal si el patrón se cumple; None en cualquier otro caso."""
        if duration_unit != "t":
            return None

        window = self.config.momentum_ticks + 2
        if len(data) < window or not isinstance(data[-1], Tick):
            return None

        ticks = data[-window:]
        prices = np.array([t.quote for t in ticks], dtype=np.float64)
        directions = np.sign(np.diff(prices)).astype(int)
        n = self.config.momentum_ticks

        trend = abs(prices[-4] - prices[-2]) > abs(prices[-2] - prices[-1])

        direction: Literal["CALL", "PUT"] | None = None
        if np.all(directions[:n] == 1) and directions[-1] == -1:
            direction = "CALL" if trend else "PUT"
        elif np.all(directions[:n] == -1) and directions[-1] == 1:
            direction = "PUT" if trend else "CALL"

        if direction is None:
            return None
        if inverted_signal:
            direction = "PUT" if direction == "CALL" else "CALL"

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration
        return Signal(
            data=ticks, direction=direction, duration=target_duration, duration_unit="t",
            extras={"strategy": "Experimental", "trend_continuation": bool(trend)},
        )