"""Pausa la APERTURA de nuevas rondas por resultado acumulado de la sesión.

No interrumpe recuperaciones en curso (entry_only): dejar una ronda abierta a
medias es peor que terminarla. Congela la operativa hasta reinicio manual,
que es exactamente el comportamiento deseado tras alcanzar el límite diario.
"""
from __future__ import annotations

import logging

from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.core.models import Signal
from dautomata.filters.base import Filter

logger = logging.getLogger(__name__)


class SessionEquityParams(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    max_session_loss: float = Field(gt=0.0)          # pérdida absoluta tolerada (USD)
    take_session_profit: float | None = Field(default=None, gt=0.0)
    entry_only: bool = True

    @model_validator(mode="after")
    def _sanity(self) -> "SessionEquityParams":
        if self.take_session_profit is not None and self.take_session_profit <= 0:
            raise ValueError("take_session_profit debe ser > 0")
        return self


class SessionEquityGuard(Filter):
    def __init__(self, **params: object) -> None:
        self.params = SessionEquityParams(**params)  # type: ignore[arg-type]
        self._frozen = False

    def __call__(self, signal: Signal) -> Signal | None:
        p = self.params
        ctx = (signal.extras or {}).get("_ctx") or {}
        if p.entry_only and int(ctx.get("round_step", 0)) > 0:
            return signal                      # nunca cortar una recuperación

        pnl = float(ctx.get("session_pnl", 0.0))
        if not self._frozen:
            if pnl <= -p.max_session_loss:
                self._frozen = True
                logger.critical(
                    "🛑 SESSION GUARD: pérdida de sesión %.2f <= -%.2f. "
                    "Nuevas rondas congeladas hasta reinicio manual.", pnl, p.max_session_loss
                )
            elif p.take_session_profit is not None and pnl >= p.take_session_profit:
                self._frozen = True
                logger.info(
                    "🎯 SESSION GUARD: objetivo de sesión %.2f alcanzado (%.2f). "
                    "Nuevas rondas congeladas.", p.take_session_profit, pnl
                )
        return None if self._frozen else signal