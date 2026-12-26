"""Reversión por agotamiento de racha: Z-score del impulso + desaceleración."""

from typing import Any, Literal

from derivpy import Candle, Tick
import numpy as np
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class VolatilitySqueezeConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    short_atr_window: int = Field(default=5, ge=3)
    long_atr_window: int = Field(default=30, ge=15)
    compression_ratio: float = Field(default=0.5, gt=0.1, lt=1.0)
    squeeze_ticks: int = Field(default=4, ge=3, description="Ticks consecutivos en compresión")
    breakout_multiplier: float = Field(
        default=2.2,
        gt=1.0,
        description="Multiplicador de ATR largo para confirmar ignición antes de T+1",
    )
    default_duration: int = Field(default=7, ge=1, le=10)


class VolatilitySqueezeStrategy(Strategy):
    """Opera contra el impulso acumulado cuando su Z-score (normalizado por la
    volatilidad larga) excede el umbral y el último tick desacelera.
    """
    def __init__(self, config: VolatilitySqueezeConfig | None = None) -> None:
        self.config = config or VolatilitySqueezeConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 7,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Signal si |z| > z_threshold y (opcional) el último delta es menor al previo."""
        if duration_unit != "t":
            return None

        min_required = self.config.long_atr_window + self.config.squeeze_ticks + 2
        if len(data) < min_required or not isinstance(data[-1], Tick):
            return None

        quotes = np.array([t.quote for t in data[-min_required:]], dtype=np.float64)
        abs_deltas = np.abs(np.diff(quotes))

        # Evaluar estado previo al tick actual (hasta t-1)
        prev_abs_deltas = abs_deltas[:-1]
        atr_long = np.mean(prev_abs_deltas[-self.config.long_atr_window :])

        if atr_long == 0:
            return None

        # Verificar que los últimos `squeeze_ticks` anteriores tuvieron baja volatilidad
        recent_atr_short = np.mean(prev_abs_deltas[-self.config.squeeze_ticks :])
        if (recent_atr_short / atr_long) >= self.config.compression_ratio:
            return None

        # Caja de consolidación de los últimos N ticks antes de la ruptura
        box_quotes = quotes[-(self.config.squeeze_ticks + 1) : -1]
        box_high = np.max(box_quotes)
        box_low = np.min(box_quotes)

        current_quote = quotes[-1]
        current_delta = quotes[-1] - quotes[-2]

        direction: Literal["CALL", "PUT"] | None = None
        if current_quote > box_high and current_delta > (self.config.breakout_multiplier * atr_long):
            direction = "CALL" if not inverted_signal else "PUT"
        elif current_quote < box_low and current_delta < -(self.config.breakout_multiplier * atr_long):
            direction = "PUT" if not inverted_signal else "CALL"

        if not direction:
            return None

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration

        return Signal(
            data=data[-min_required:],
            direction=direction,
            duration=target_duration,
            duration_unit="t",
            extras={
                "strategy": "VolatilitySqueeze",
                "compression_ratio": round(float(recent_atr_short / atr_long), 4),
                "breakout_strength": round(float(abs(current_delta) / atr_long), 4),
                "box_high": float(box_high),
                "box_low": float(box_low),
            },
        )