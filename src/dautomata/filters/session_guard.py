# src/dautomata/filters/session_guard.py   (PRIORIDAD 4)
from dautomata.core.models import Signal
from dautomata.filters.base import Filter

class SessionGuard(Filter):
    """Invalida ventanas incompletas o con gaps internos (buffer 'cosido' tras reconexión).
    Stateless sobre epochs de signal.data => idéntico en demo y backtest."""
    def __init__(self, max_gap_seconds=3.0, min_ticks=33):
        if max_gap_seconds <= 0 or min_ticks < 2: raise ValueError("params inválidos")
        self.gap, self.min = max_gap_seconds, min_ticks

    def __call__(self, signal: Signal) -> Signal | None:
        d = signal.data
        if not d or len(d) < self.min: return None
        ep = [t.epoch for t in d]
        if any(b <= a or b - a > self.gap for a, b in zip(ep, ep[1:])): return None
        return signal