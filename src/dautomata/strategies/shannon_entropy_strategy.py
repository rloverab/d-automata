"""Entropía de Shannon sobre palabras binarias de ticks.

Hipótesis: cuando la entropía de las palabras de longitud k cae por debajo
del umbral, el flujo exhibe estructura local; la probabilidad condicional
del prefijo actual predice el siguiente bit para entrada en T+1.
"""

from collections import Counter
from typing import Any, Literal

from derivpy import Candle, Tick
import numpy as np
from pydantic import BaseModel, ConfigDict, Field

from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class ShannonEntropyConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    window: int = Field(default=24, ge=15, le=60, description="Ventana de ticks para calcular frecuencias")
    word_length: int = Field(default=3, ge=2, le=4, description="Longitud del patrón binario")
    entropy_threshold: float = Field(
        default=2.2,
        gt=0.5,
        description="Entropía máxima permitida (para k=3 el máximo teórico es 3.0 bits)",
    )
    min_conditional_prob: float = Field(
        default=0.70,
        ge=0.55,
        le=1.0,
        description="Probabilidad mínima del siguiente bit dado el prefijo actual",
    )
    default_duration: int = Field(default=3, ge=1, le=10)
    min_prefix_samples: int = Field(default=8, ge=2, le=50, description="Muestra mínima del prefijo para estimar la probabilidad condicional")


class ShannonEntropyStrategy(Strategy):
    """CALL/PUT si H < entropy_threshold y P(bit|prefijo) >= min_conditional_prob.

    Advertencia: con ~window ticks, la entropía está sesgada a la baja y las
    probabilidades condicionales tienen alta varianza (ver min_prefix_samples).
    """
    def __init__(self, config: ShannonEntropyConfig | None = None) -> None:
        self.config = config or ShannonEntropyConfig()

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 3,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Signal si baja entropía + prob. condicional direccional con soporte suficiente."""
        if duration_unit != "t":
            return None

        min_required = self.config.window + 1
        if len(data) < min_required or not isinstance(data[-1], Tick):
            return None

        quotes = np.array([t.quote for t in data[-min_required:]], dtype=np.float64)
        deltas = np.diff(quotes)

        # Ignorar ticks sin cambio de precio (0) para mantener alfabeto binario puro {0, 1}
        non_zero_deltas = deltas[deltas != 0]
        k = self.config.word_length

        if len(non_zero_deltas) < (k + 8):
            return None

        bits = "".join("1" if d > 0 else "0" for d in non_zero_deltas)

        # Extraer palabras superpuestas de longitud k
        words = [bits[i : i + k] for i in range(len(bits) - k + 1)]
        total_words = len(words)
        counts = Counter(words)

        # Cálculo de Entropía de Shannon: H = -sum(p_i * log2(p_i))
        probs = np.array([count / total_words for count in counts.values()], dtype=np.float64)
        entropy = float(-np.sum(probs * np.log2(probs)))

        if entropy >= self.config.entropy_threshold:
            return None

        # Evaluar el prefijo actual de longitud (k - 1) para predecir el bit en T+1
        prefix = bits[-(k - 1) :]
        count_up = counts.get(prefix + "1", 0)
        count_down = counts.get(prefix + "0", 0)
        total_prefix = count_up + count_down

        if total_prefix < self.config.min_prefix_samples:  # Muestra mínima para evitar sobreajuste
            return None

        prob_up = count_up / total_prefix
        prob_down = count_down / total_prefix

        direction: Literal["CALL", "PUT"] | None = None
        win_prob = 0.0

        if prob_up >= self.config.min_conditional_prob:
            direction = "CALL" if not inverted_signal else "PUT"
            win_prob = prob_up
        elif prob_down >= self.config.min_conditional_prob:
            direction = "PUT" if not inverted_signal else "CALL"
            win_prob = prob_down

        if not direction:
            return None

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration

        return Signal(
            data=data[-min_required:],
            direction=direction,
            duration=target_duration,
            duration_unit="t",
            extras={
                "strategy": "ShannonEntropy",
                "entropy_bits": round(entropy, 4),
                "matched_prefix": prefix,
                "conditional_prob": round(win_prob, 4),
            },
        )