"""Cadena de Markov de 9 estados (dirección × volatilidad) sobre ticks."""
import logging
from typing import Any, Literal

import numpy as np
from derivpy import Candle, Tick
from pydantic import BaseModel, ConfigDict, Field, model_validator

from core.models import Signal
from strategies.base import Strategy

logger = logging.getLogger(__name__)


class MarkovTickConfig(BaseModel):
    """Parámetros de MarkovTickStrategy."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    estimated_window: int = Field(default=2000, ge=100, description="Buffer mínimo antes de emitir señales")
    feature_window: int = Field(default=15, ge=5, le=200, description="Ventana para clasificar el estado actual")
    reestimate_every_ticks: int = Field(default=200, ge=1, description="Reestimación de P cada N ticks nuevos")
    prob_threshold: float = Field(default=0.53, gt=0.11, lt=1.0, description="Prob. mínima del estado siguiente (uniforme = 1/9)")
    min_fit_ticks: int = Field(default=500, ge=50, description="Mínimo de ticks para estimar P")
    low_vol_threshold: float = Field(default=0.00015, gt=0, description="Corte LOW/MED de volatilidad de retornos")
    med_vol_threshold: float = Field(default=0.0004, gt=0, description="Corte MED/HIGH de volatilidad de retornos")
    default_duration: int = Field(default=10, ge=1, le=10)

    @model_validator(mode="after")
    def _validate_thresholds(self) -> "MarkovTickConfig":
        if self.med_vol_threshold <= self.low_vol_threshold:
            raise ValueError("med_vol_threshold debe ser > low_vol_threshold")
        return self


class MarkovTickStrategy(Strategy):
    """Predice el estado más probable a T+1 según la fila actual de P.

    Opera CALL/PUT solo si el estado siguiente supera prob_threshold y el
    momentum de la ventana acompaña la dirección. P se reestima cada
    `reestimate_every_ticks` ticks nuevos (determinista, sin reloj de pared).
    """

    ESTADOS = [
        "UP_LOW", "UP_MED", "UP_HIGH",
        "FLAT_LOW", "FLAT_MED", "FLAT_HIGH",
        "DOWN_LOW", "DOWN_MED", "DOWN_HIGH",
    ]

    def __init__(self, config: MarkovTickConfig | None = None) -> None:
        self.config = config or MarkovTickConfig()
        self.estimated_window = self.config.estimated_window
        self.ventana_caracteristicas = self.config.feature_window
        self.UMBRAL_PROB = self.config.prob_threshold
        self._mapa_estados = {s: i for i, s in enumerate(self.ESTADOS)}
        self.P = np.ones((9, 9)) / 9
        self._fitted = False
        self.ticks_desde_ultima_estimacion = 0
        self._last_seen_epoch: int | None = None

    def get_signal(
        self,
        data: list[Candle | Tick],
        duration: int = 10,
        duration_unit: Literal["d", "m", "s", "h", "t"] = "t",
        inverted_signal: bool = False,
        **kwargs: Any,
    ) -> Signal | None:
        """Signal si el estado siguiente más probable supera el umbral."""
        if duration_unit != "t":
            return None
        ticks_buffer = list(data)
        if len(ticks_buffer) < self.estimated_window or not isinstance(ticks_buffer[-1], Tick):
            return None

        # Conteo de ticks nuevos por epoch (determinista; sin time.time()).
        last_epoch = ticks_buffer[-1].epoch
        if self._last_seen_epoch is None:
            self.ticks_desde_ultima_estimacion += len(ticks_buffer)
        else:
            self.ticks_desde_ultima_estimacion += sum(
                1 for t in reversed(ticks_buffer) if t.epoch > self._last_seen_epoch
            )
        self._last_seen_epoch = last_epoch

        if not self._fitted or self.ticks_desde_ultima_estimacion >= self.config.reestimate_every_ticks:
            self.actualizar_matriz(ticks_buffer)
            if not self._fitted:
                return None

        estado_actual, momentum = self.calcular_caracteristicas(ticks_buffer[-self.ventana_caracteristicas:])
        probs = self.P[self._mapa_estados[estado_actual]]
        j_max = int(np.argmax(probs))
        if probs[j_max] < self.UMBRAL_PROB:
            return None

        estado_siguiente = self.ESTADOS[j_max]
        direction: Literal["CALL", "PUT"] | None = None
        if estado_siguiente.startswith("UP") and momentum > 0:
            direction = "CALL"
        elif estado_siguiente.startswith("DOWN") and momentum < 0:
            direction = "PUT"

        if direction is None:
            return None
        if inverted_signal:
            direction = "PUT" if direction == "CALL" else "CALL"

        target_duration = duration if 1 <= duration <= 10 else self.config.default_duration
        return Signal(
            data=ticks_buffer[-self.ventana_caracteristicas:],
            direction=direction, duration=target_duration, duration_unit="t",
            extras={"strategy": "MarkovTick", "estado": estado_siguiente,
                    "prob": float(probs[j_max]), "momentum": float(momentum)},
        )

    def calcular_caracteristicas(self, ticks_recientes: list[Tick], ventana=None):
        """
        Calcula estado de régimen basado en dirección y volatilidad.
        """
        if ventana is None:
            ventana = self.ventana_caracteristicas
        
        precios = np.array([t.quote for t in ticks_recientes[-ventana:]])
        
        if len(precios) < ventana:
            return 'FLAT_LOW', 0.0
        
        # 1. Dirección: comparación con media móvil
        media = np.mean(precios)
        precio_actual = precios[-1]
        
        # Umbrales dinámicos basados en volatilidad
        vol_base = np.std(np.diff(precios) / precios[:-1])
        umbral_dir = max(vol_base * 2, 0.00005)  # al menos 0.5 pips
        
        if precio_actual > media * (1 + umbral_dir):
            direccion = 'UP'
        elif precio_actual < media * (1 - umbral_dir):
            direccion = 'DOWN'
        else:
            direccion = 'FLAT'
        
        # 2. Volatilidad: desviación estándar de retornos
        retornos = np.diff(precios) / precios[:-1]
        vol = np.std(retornos)
        
        # Umbrales dinámicos basados en percentiles históricos
        # (idealmente calcular sobre ventana más larga)
        if vol < self.config.low_vol_threshold:
            volatilidad = 'LOW'
        elif vol < self.config.med_vol_threshold:
            volatilidad = 'MED'
        else:
            volatilidad = 'HIGH'
        
        # 3. Momentum: pendiente de regresión lineal
        x = np.arange(len(precios))
        slope = np.polyfit(x, precios, 1)[0]
        
        return f"{direccion}_{volatilidad}", slope

    def actualizar_matriz(self, ticks_buffer: list[Tick], verbose: bool = False):
        """Reestima P usando toda la ventana de ticks disponible."""
        if len(ticks_buffer) < self.config.min_fit_ticks:
            return  # no hay suficientes datos
        
        # Calcular secuencia de estados
        estados_secuencia = []
        ticks_list = list(ticks_buffer)
        
        for i in range(len(ticks_list) - self.ventana_caracteristicas):
            ticks_ventana = ticks_list[i:i + self.ventana_caracteristicas]
            estado, _ = self.calcular_caracteristicas(ticks_ventana)
            estados_secuencia.append(estado)
        
        # Construir matriz de conteos
        conteos = np.zeros((9, 9))
        for t in range(len(estados_secuencia) - 1):
            i = self._mapa_estados[estados_secuencia[t]]
            j = self._mapa_estados[estados_secuencia[t + 1]]
            conteos[i, j] += 1
        
        # Normalizar con suavizado Laplace
        self.P = (conteos + 1) / (conteos.sum(axis=1, keepdims=True) + 9)
        self._fitted = True
        
        # Resetear contadores
        self.ticks_desde_ultima_estimacion = 0

        if verbose:
            logger.debug(f"🔄 Matriz P reestimada con {len(estados_secuencia)} transiciones")

    def get_signal(self, data, duration = 10, duration_unit = "t", **kwargs):
        """Genera señal CALL/PUT/HOLD basada en estado actual."""
        ticks_buffer: list[Tick] = data
        if len(ticks_buffer) < self.estimated_window:
            return None

        # Calcular estado actual
        ticks_ventana = list(ticks_buffer)[-self.ventana_caracteristicas:]
        estado_actual, momentum = self.calcular_caracteristicas(ticks_ventana)

        i = self._mapa_estados[estado_actual]
        probs = self.P[i]

        # Buscar estado siguiente más probable
        j_max = np.argmax(probs)
        estado_siguiente = self.ESTADOS[j_max]
        prob_max = probs[j_max]

        # Lógica de decisión
        if prob_max < self.UMBRAL_PROB:
            return None

        # Extraer dirección del estado siguiente
        if estado_siguiente.startswith('UP'):
            if momentum > 0:
                return Signal(direction='CALL', data=ticks_buffer, duration=duration, duration_unit=duration_unit, extras={"momentum": momentum, "estado": estado_siguiente})
        elif estado_siguiente.startswith('DOWN'):
            if momentum < 0:
                return Signal(direction='PUT', data=ticks_buffer, duration=duration, duration_unit=duration_unit, extras={"momentum": momentum, "estado": estado_siguiente})
        else:
            return None
