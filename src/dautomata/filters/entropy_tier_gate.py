# src/dautomata/filters/entropy_tier_gate.py   (PRIORIDAD 2)
from dautomata.core.models import Signal
from dautomata.filters.base import Filter
from dautomata.filters.calibrated_prob_gate import CalibratedProbGate

class EntropyTierGate(Filter):
    """H<strong_max: pasa. strong_max<=H<weak_max: exige cota >= weak_lower_bound_min.
    H>=weak_max: rechaza. (Variante 'reducir stake' requiere RoundManager; NO implementada.)"""
    def __init__(self, strong_max=2.2, weak_max=2.6, weak_lower_bound_min=0.58,
                 z=1.64, prior_alpha=0.5, word_length=3):
        if not 0 < strong_max < weak_max <= 3: raise ValueError("0<strong_max<weak_max<=3")
        self.strong, self.weak = strong_max, weak_max
        self._gate = CalibratedProbGate(weak_lower_bound_min, z, prior_alpha, word_length)

    def __call__(self, signal: Signal) -> Signal | None:
        h = (signal.extras or {}).get("entropy_bits")
        if h is None: return signal
        if h < self.strong: return signal
        if h >= self.weak: return None
        return self._gate(signal)