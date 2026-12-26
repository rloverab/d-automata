"""Límites globales de SL/TP con desplazamiento dinámico (Trailing Global Limits).

Fuente única de verdad compartida por TradingEngine (vivo) y BacktestEngine.
Pura y síncrona: sin asyncio, sin broker, sin DB -> testeable en aislamiento.
La concurrencia en vivo la serializa el caller (asyncio.Lock).

Contrato:
- evaluate(balance) desplaza primero los límites (si trailing activo) y luego
  clasifica el balance contra los límites VIGENTES.
- El desplazamiento es multi-paso (cubre overshoots) e idempotente por nivel.
- TP y SL se desplazan en paralelo: la distancia TP-SL es invariante.
"""
from __future__ import annotations

import logging
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict

logger = logging.getLogger(__name__)


class LimitsAction(str, Enum):
    CONTINUE = "CONTINUE"
    GLOBAL_TAKE_PROFIT = "GLOBAL_TAKE_PROFIT"
    GLOBAL_STOP_LOSS = "GLOBAL_STOP_LOSS"
    GLOBAL_MIN_BALANCE = "GLOBAL_MIN_BALANCE"


class LimitsDecision(BaseModel):
    model_config = ConfigDict(frozen=True)
    
    action: LimitsAction
    balance: float
    take_profit: Optional[float]
    stop_loss: Optional[float]
    shifted: bool = False

    @property
    def should_stop(self) -> bool:
        return self.action is not LimitsAction.CONTINUE

    @property
    def reason(self) -> str:
        """Compatible con TradingEngine._halt(reason) y BacktestEngine._stop_reason."""
        return self.action.value


class GlobalLimitsGuard:
    """Dueño del estado mutable de límites en runtime (no del RiskConfig frozen).

    No es thread-safe por diseño: en vivo se invoca bajo asyncio.Lock; en
    backtest el loop es single-thread.
    """

    def __init__(self, *, take_profit, stop_loss, min_bet, round_allocation,
                 use_trailing_global_limits=False, trailing_global_step=None):
        if min_bet <= 0:
            raise ValueError(f"min_bet debe ser > 0 (recibido {min_bet})")
        if round_allocation <= 0:
            raise ValueError(f"round_allocation debe ser > 0 (recibido {round_allocation})")
        if trailing_global_step is not None and trailing_global_step < 0:
            raise ValueError(f"trailing_global_step no puede ser negativo (recibido {trailing_global_step})")
        if take_profit is not None and stop_loss is not None and stop_loss >= take_profit:
            raise ValueError(f"stop_loss ({stop_loss}) debe ser < take_profit ({take_profit})")
        self._tp = take_profit
        self._sl = stop_loss
        self._min_bet = min_bet
        # 0/None -> fallback a round_allocation (evita bucle infinito con step=0)
        self._step = trailing_global_step or round_allocation
        self._trailing = use_trailing_global_limits
        self._level = 0  # escalones desplazados desde los límites base

    @property
    def take_profit(self): return self._tp

    @property
    def stop_loss(self): return self._sl

    @property
    def level(self): return self._level

    def evaluate(self, balance: float, context: str = "") -> LimitsDecision:
        shifted = self._shift(balance, context)
        if self._tp is not None and balance >= self._tp:
            action = LimitsAction.GLOBAL_TAKE_PROFIT
        elif self._sl is not None and balance <= self._sl:
            action = LimitsAction.GLOBAL_STOP_LOSS
        elif balance < self._min_bet:
            action = LimitsAction.GLOBAL_MIN_BALANCE
        else:
            action = LimitsAction.CONTINUE
        return LimitsDecision(action=action, balance=balance,
                              take_profit=self._tp, stop_loss=self._sl, shifted=shifted)

    def _shift(self, balance: float, context: str) -> bool:
        """Trailing multi-paso e idempotente. Única implementación en el proyecto."""
        if not (self._trailing and self._tp is not None and self._step > 0):
            return False
        old_tp, old_sl = self._tp, self._sl
        new_tp, new_sl = old_tp, old_sl
        steps = 0
        while balance >= new_tp:
            new_tp += self._step
            if new_sl is not None:
                new_sl += self._step
            steps += 1
        if steps == 0:
            return False
        self._tp, self._sl = new_tp, new_sl
        self._level += steps
        logger.info(
            "📈 TRAILING GLOBAL LIMITS (%s): Balance %.2f >= TP %.2f. "
            "Nuevos límites: SL=%s → %s | TP=%.2f → %.2f (step=%.2f, level=%d)",
            context, balance, old_tp,
            f"{old_sl:.2f}" if old_sl is not None else "None",
            f"{new_sl:.2f}" if new_sl is not None else "None",
            old_tp, new_tp, self._step, self._level,
        )
        return True

    def snapshot(self) -> dict:
        """Estado serializable para persistencia opcional en CouchDB (ratchet entre reinicios)."""
        return {"take_profit": self._tp, "stop_loss": self._sl,
                "level": self._level, "step": self._step, "trailing": self._trailing}

    def restore(self, *, take_profit, stop_loss, level: int = 0) -> None:
        """Restaura límites desplazados (p.ej. desde CouchDB) al arrancar."""
        if take_profit is not None and stop_loss is not None and stop_loss >= take_profit:
            raise ValueError("restore: stop_loss debe ser < take_profit")
        if level < 0:
            raise ValueError("restore: level no puede ser negativo")
        self._tp, self._sl, self._level = take_profit, stop_loss, level