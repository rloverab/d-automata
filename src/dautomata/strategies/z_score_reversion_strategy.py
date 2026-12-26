# =====================================================================
# REVERSIÓN POR AGOTAMIENTO DE RACHA (Z-Score + Desaceleración)
# =====================================================================

from typing import Any, Literal

from derivpy import Candle, Tick
import numpy as np
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class ZScoreReversionConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    short_window: int = Field(default=5, ge=3, description="Ventana de impulso reciente")
    long_window: int = Field(default=50, ge=20, description="Ventana base de volatilidad")
    z_threshold: float = Field(default=2.5, gt=1.0, description="Umbral de desviación estándar")
    require_deceleration: bool = Field(
        default=True,
        description="Exige que el último tick sea menor al penúltimo (vital para entrada en T+1)",
    )
    default_duration: int = Field(default=4, ge=1, le=10)


class ZScoreReversionStrategy(Strategy):
    def __init__(self, config: ZScoreReversionConfig | None = None) -> None:
        self.config = config or ZScoreReversionConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 4,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        if duration_unit != "t":
            return None

        min_required = self.config.long_window + 1
        if len(data) < min_required or not isinstance(data[-1], Tick):
            return None

        # Extraer cotizaciones recientes necesarias
        quotes = np.array([t.quote for t in data[-min_required:]], dtype=np.float64)
        deltas = np.diff(quotes)

        # Retorno acumulado ventana corta y volatilidad ventana larga
        short_deltas = deltas[-self.config.short_window :]
        r_short = np.sum(short_deltas)
        sigma_long = np.std(deltas, ddof=1)

        if sigma_long == 0:
            return None

        z_score = float(r_short / (sigma_long * np.sqrt(self.config.short_window)))

        # Filtro de desaceleración para proteger la entrada en T+1
        if self.config.require_deceleration:
            if abs(deltas[-1]) >= abs(deltas[-2]):
                return None

        direction: Literal["CALL", "PUT"] | None = None
        if z_score > self.config.z_threshold:
            direction = "PUT" if not inverted_signal else "CALL"
        elif z_score < -self.config.z_threshold:
            direction = "CALL" if not inverted_signal else "PUT"

        if not direction:
            return None

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration

        return Signal(
            data=data[-min_required:],
            direction=direction,
            duration=target_duration,
            duration_unit="t",
            extras={
                "strategy": "ZScoreReversion",
                "z_score": round(z_score, 4),
                "sigma_long": round(float(sigma_long), 6),
                "last_delta": round(float(deltas[-1]), 6),
                "inverted_signal": inverted_signal
            },
        )