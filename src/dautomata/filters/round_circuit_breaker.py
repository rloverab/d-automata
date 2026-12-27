# src/dautomata/filters/round_circuit_breaker.py   (PRIORIDAD 3)
import logging
from dautomata.core.models import Signal
from dautomata.filters.base import Filter
logger = logging.getLogger(__name__)

class RoundCircuitBreaker(Filter):
    """Pausa la ENTRADA de las próximas `pause_entries` rondas tras `trigger_losses`
    rondas perdidas consecutivas. Nunca bloquea recuperación (round_step>0).
    Lee signal.extras['_ctx'] inyectado por el motor; sin ctx => pasa (inactivo)."""
    def __init__(self, trigger_losses=2, pause_entries=1):
        if trigger_losses < 1 or pause_entries < 1: raise ValueError("trigger/pause >=1")
        self.trig, self.pause = trigger_losses, pause_entries
        self._armed, self._used, self._warned = True, 0, False

    def __call__(self, signal: Signal) -> Signal | None:
        ctx = (signal.extras or {}).get("_ctx")
        if ctx is None:
            if not self._warned:
                logger.warning("round_circuit_breaker sin _ctx: inactivo"); self._warned = True
            return signal
        if ctx.get("in_cooldown"): return signal      # el motor ya omitirá; no consumir pausa
        streak = int(ctx.get("consecutive_lost_rounds", 0))
        if streak == 0: self._armed, self._used = True, 0
        if int(ctx.get("round_step", 0)) > 0: return signal   # no romper martingala
        if self._armed and streak >= self.trig and self._used < self.pause:
            self._used += 1
            if self._used >= self.pause: self._armed = False
            logger.info("circuit_breaker: entrada omitida racha=%d (%d/%d)", streak, self._used, self.pause)
            return None
        return signal