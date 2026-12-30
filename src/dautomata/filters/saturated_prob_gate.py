from dautomata.core.models import Signal
from dautomata.filters.base import Filter


class SaturatedProbGate(Filter):
    """Rechaza si conditional_prob >= max_prob. entry_only: nunca bloquea recuperación."""
    def __init__(self, max_prob: float = 0.90, entry_only: bool = True) -> None:
        if not 0.5 < max_prob <= 1.0: raise ValueError("max_prob en (0.5, 1.0]")
        self.max_prob, self.entry_only = max_prob, entry_only
    def __call__(self, signal: Signal) -> Signal | None:
        ex = signal.extras or {}
        p = ex.get("conditional_prob")
        if p is None: return signal                       # no-Shannon: fail-open
        if self.entry_only and int((ex.get("_ctx") or {}).get("round_step", 0)) > 0:
            return signal
        return None if float(p) >= self.max_prob else signal