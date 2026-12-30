from dautomata.core.models import Signal
from dautomata.filters.base import Filter


class MomentumConfirmationGate(Filter):
    """Exige racha alineada >= min_run en los deltas no-cero de signal.data."""
    def __init__(self, min_run: int = 3, directions: tuple[str, ...] = ("CALL",),
                 entry_only: bool = True) -> None:
        if min_run < 1: raise ValueError("min_run >= 1")
        if not directions or any(d not in ("CALL","PUT") for d in directions):
            raise ValueError("directions ⊆ {CALL, PUT}")
        self.min_run, self.directions, self.entry_only = min_run, tuple(directions), entry_only
    def __call__(self, signal: Signal) -> Signal | None:
        if signal.direction not in self.directions: return signal
        ex = signal.extras or {}
        if self.entry_only and int((ex.get("_ctx") or {}).get("round_step", 0)) > 0:
            return signal
        data = signal.data
        if not data or len(data) < self.min_run + 1: return signal   # fail-open
        q = [t.quote for t in data]
        nz = [b-a for a,b in zip(q,q[1:]) if b != a]
        if not nz: return None
        sign = 1 if nz[-1] > 0 else -1
        run = 0
        for d in reversed(nz):
            if (1 if d > 0 else -1) == sign: run += 1
            else: break
        aligned = (sign > 0 and signal.direction=="CALL") or (sign < 0 and signal.direction=="PUT")
        return signal if (aligned and run >= self.min_run) else None