"""Continuación tras pullback de 1 tick (patrón N+1)."""
from typing import Any, Literal

import numpy as np
from derivpy import Candle, Tick
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class MomentumPullbackFiveConfig(BaseModel):
    """Parámetros de MomentumPullbackFiveStrategy."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    momentum_ticks: int = Field(
        default=5, ge=2, le=10,
        description="Ticks consecutivos del impulso; el patrón usa momentum_ticks + 2 precios",
    )
    default_duration: int = Field(default=1, ge=1, le=10)


class MomentumPullbackFiveStrategy(Strategy):
    """N ticks alcistas + 1 bajista → CALL; N bajistas + 1 alcista → PUT.

    Continuación pura (sin decisión adaptativa). Señal en el tick de cierre
    del patrón; el motor ejecuta con su desfase habitual (T+1).
    """

    def __init__(self, config: MomentumPullbackFiveConfig | None = None) -> None:
        self.config = config or MomentumPullbackFiveConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 1,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Devuelve Signal si hay patrón de continuación válido; None si no."""
        if duration_unit != "t":
            return None

        n = self.config.momentum_ticks
        window = n + 2
        if len(data) < window or not isinstance(data[-1], Tick):
            return None

        ticks = data[-window:]
        prices = np.array([t.quote for t in ticks], dtype=np.float64)
        directions = np.sign(np.diff(prices)).astype(int)

        direction: Literal["CALL", "PUT"] | None = None
        pattern = ""
        if np.all(directions[:n] == 1) and directions[-1] == -1:
            direction, pattern = "CALL", "bullish_pullback"
        elif np.all(directions[:n] == -1) and directions[-1] == 1:
            direction, pattern = "PUT", "bearish_pullback"

        if direction is None:
            return None
        if inverted_signal:
            direction = "PUT" if direction == "CALL" else "CALL"

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration
        return Signal(
            data=ticks, direction=direction, duration=target_duration, duration_unit="t",
            extras={
                "strategy": "MomentumPullbackFive",
                "pattern": pattern,
                "signal_epoch": ticks[-1].epoch,
            },
        )


# Alias de compatibilidad (deprecado): el nombre canónico lleva sufijo Strategy.
MomentumPullbackFive = MomentumPullbackFiveStrategy