"""Asimetría de micro-velas: absorción de ticks débiles con baja eficiencia."""
from typing import Any, Literal

from derivpy import Candle, Tick
import numpy as np
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class TickImbalanceConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    window: int = Field(default=10, ge=5, le=30)
    imbalance_threshold: float = Field(default=0.8, ge=0.6, le=1.0)
    max_efficiency_ratio: float = Field(default=0.4, gt=0.05, lt=0.8)
    default_duration: int = Field(default=2, ge=1, le=5)


class TickImbalanceStrategy(Strategy):
    """Opera contra la mayoría de ticks cuando el desplazamiento neto es bajo
    (absorción) y el último tick confirma la dirección contraria.

    Nota: con window=10 y threshold=0.8 solo califica (9↑,1↓) o espejo;
    la granularidad del umbral depende de la paridad de la ventana.
    """
    def __init__(self, config: TickImbalanceConfig | None = None) -> None:
        self.config = config or TickImbalanceConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 2,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Signal si |imbalance| >= umbral, ER < máximo y el tick de disparo confirma."""
        if duration_unit != "t":
            return None

        min_required = self.config.window + 1
        if len(data) < min_required or not isinstance(data[-1], Tick):
            return None

        quotes = np.array([t.quote for t in data[-min_required:]], dtype=np.float64)
        deltas = np.diff(quotes)

        up_ticks = np.sum(deltas > 0)
        down_ticks = np.sum(deltas < 0)

        imbalance = float((up_ticks - down_ticks) / self.config.window)
        total_path = float(np.sum(np.abs(deltas)))

        if total_path == 0:
            return None

        net_displacement = abs(float(quotes[-1] - quotes[0]))
        efficiency_ratio = net_displacement / total_path

        # Confirmación para entrada en T+1: el último tick debe ser el que generó la absorción
        # (es decir, ir en contra de la mayoría de ticks débiles)
        direction: Literal["CALL", "PUT"] | None = None
        if imbalance >= self.config.imbalance_threshold and efficiency_ratio < self.config.max_efficiency_ratio:
            if deltas[-1] < 0:  # Absorción bajista confirmada en el tick de disparo
                direction = "PUT"
        elif imbalance <= -self.config.imbalance_threshold and efficiency_ratio < self.config.max_efficiency_ratio:
            if deltas[-1] > 0:  # Absorción alcista confirmada en el tick de disparo
                direction = "CALL"

        if not direction:
            return None

        if inverted_signal:
            direction = "PUT" if direction == "CALL" else "CALL"

        target_duration = duration if 1 <= duration <= 5 else self.config.default_duration

        return Signal(
            data=data[-min_required:],
            direction=direction,
            duration=target_duration,
            duration_unit="t",
            extras={
                "strategy": "TickImbalance",
                "imbalance": round(imbalance, 4),
                "efficiency_ratio": round(efficiency_ratio, 4),
            },
        )