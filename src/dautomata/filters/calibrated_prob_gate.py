# src/dautomata/filters/calibrated_prob_gate.py   (PRIORIDAD 1)
import logging
from dautomata.core.models import Signal
from dautomata.filters.base import Filter
from dautomata.filters._stats import prefix_counts, wilson_lower_bound
logger = logging.getLogger(__name__)

class CalibratedProbGate(Filter):
    """Rechaza si la cota inferior de P(bit|prefijo) < lower_bound_min.
    n = extras['prefix_samples'] si existe; si no, se recomputa de signal.data."""
    def __init__(self, lower_bound_min=0.55, z=1.64, prior_alpha=0.5, word_length=3):
        if not 0.5 <= lower_bound_min < 1: raise ValueError("lower_bound_min en [0.5,1)")
        if not 0.5 < z <= 3: raise ValueError("z en (0.5,3]")
        if not 0 <= prior_alpha <= 2: raise ValueError("prior_alpha en [0,2]")
        if word_length not in (2, 3, 4): raise ValueError("word_length en {2,3,4}")
        self.lb, self.z, self.a, self.k = lower_bound_min, z, prior_alpha, word_length

    def __call__(self, signal: Signal) -> Signal | None:
        ex = signal.extras or {}
        p = ex.get("conditional_prob")
        if p is None:                      # estrategia no-Shannon: no aplica
            return signal
        n = ex.get("prefix_samples")
        if n is None and signal.data:
            c = prefix_counts(signal.data, self.k)
            if c is None: return signal
            n = c[0] + c[1]
        if not n: return signal
        lb = wilson_lower_bound(round(float(p) * int(n)), int(n), self.z, self.a)
        if lb < self.lb:
            logger.debug("calibrated_prob_gate lb=%.3f<%.3f p=%.3f n=%s", lb, self.lb, p, n)
            return None
        ex["calibrated_lb"] = round(lb, 4)
        return signal