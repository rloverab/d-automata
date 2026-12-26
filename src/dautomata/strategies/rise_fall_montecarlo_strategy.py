"""Rise/Fall por Montecarlo empírico sobre la distribución de diffs recientes."""
from collections import deque
import logging
from typing import Any, Literal

import numpy as np
from derivpy import Candle, Tick
from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy

logger = logging.getLogger(__name__)


class RiseFallMontecarloConfig(BaseModel):
    """Parámetros de RiseFallMontecarloStrategy.

    Attributes:
        rng_seed: Semilla del generador. Fíjala en backtest para reproducibilidad;
            None en vivo para estocasticidad real. Es el ÚNICO parámetro que
            debería diferir sistemáticamente entre entornos.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    window_size: int = Field(default=2000, ge=50, description="Ticks usados para la distribución empírica")
    simulations: int = Field(default=10000, ge=100, le=100000, description="Caminos simulados por evaluación")
    threshold: float = Field(default=0.51, gt=0.5, lt=1.0, description="Probabilidad direccional mínima")
    min_data_points: int = Field(default=100, ge=10)
    default_duration: int = Field(default=5, ge=1, le=10)
    rng_seed: int | None = Field(default=None, description="Semilla reproducible (backtest); None en vivo")

    @model_validator(mode="after")
    def _validate_sizes(self) -> "RiseFallMontecarloConfig":
        if self.min_data_points > self.window_size:
            raise ValueError("min_data_points no puede exceder window_size")
        return self


class RiseFallMontecarloStrategy(Strategy):
    """Modela la suma de los próximos `duration` diffs remuestreando los diffs
    observados (bootstrap i.i.d.) y opera si P(rise) o P(fall) supera el umbral.

    Advertencia cuantitativa: el remuestreo i.i.d. asume diffs independientes;
    con N caminos, el error estándar de la probabilidad es ~sqrt(p(1-p)/N)
    (≈0.005 con 10k). Umbrales cercanos a 0.5 operan mayormente ruido.
    """

    def __init__(self, config: RiseFallMontecarloConfig | None = None) -> None:
        self.config = config or RiseFallMontecarloConfig()
        self._rng = np.random.default_rng(self.config.rng_seed)

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 5,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Signal si la probabilidad direccional simulada supera el umbral."""
        if duration_unit != "t":
            return None
        if len(data) < self.config.min_data_points or not isinstance(data[-1], Tick):
            return None

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration
        window_data = list(deque(data, maxlen=self.config.window_size))
        ticks = [d for d in window_data if isinstance(d, Tick)]
        if len(ticks) < self.config.min_data_points:
            return None

        prices = np.array([t.quote for t in ticks], dtype=np.float64)
        diffs = np.diff(prices)
        if np.std(diffs) == 0:
            return None

        samples = self._rng.choice(diffs, size=(self.config.simulations, target_duration), replace=True)
        future_paths = np.sum(samples, axis=1)
        prob_rise = float(np.mean(future_paths > 0))
        prob_fall = float(np.mean(future_paths < 0))

        direction: Literal["CALL", "PUT"] | None = None
        if prob_rise >= self.config.threshold:
            direction = "CALL"
        elif prob_fall >= self.config.threshold:
            direction = "PUT"

        if direction is None:
            return None
        if inverted_signal:
            direction = "PUT" if direction == "CALL" else "CALL"

        return Signal(
            data=window_data, direction=direction, duration=target_duration, duration_unit="t",
            extras={
                "strategy": "RiseFallMontecarlo",
                "prob_rise": prob_rise,
                "prob_fall": prob_fall,
                "window_size": len(ticks),
                "rng_seed": self.config.rng_seed,
            },
        )