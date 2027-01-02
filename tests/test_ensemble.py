from collections import deque
from types import SimpleNamespace   # ← añadir

import pytest
from derivpy import Tick

from dautomata.core.ensemble import (
    EnsembleConfig, StrategyEntry, StrategyEnsemble, aggregate, snapshot_ticks,
)
from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy

E0 = 1_700_000_000


def ticks(n=30):
    return [Tick(symbol="1HZ100V", epoch=E0 + i, quote=100.0 + i * 0.01) for i in range(n)]


class Fixed(Strategy):
    def __init__(self, direction, duration, prob=None, mutate=False):
        self.direction, self.duration, self.prob, self.mutate = direction, duration, prob, mutate
        self.seen_anchor = None
        # Contrato real de Strategy: el ensemble lee config.default_duration
        # cuando StrategyEntry.duration es None (como en estos tests).
        self.config = SimpleNamespace(default_duration=duration)

    def get_signal(self, data, duration=10, duration_unit="t", inverted_signal=False, **kw):
        self.seen_anchor = data[-1].epoch if data else None
        if self.mutate and data:
            data.append(data[-1])  # intenta mutar SU copia; no debe afectar a otros
        extras = {} if self.prob is None else {"conditional_prob": self.prob}
        return Signal(direction=self.direction, duration=self.duration, duration_unit="t",
                      data=data, extras=extras)


def cfg(**kw):
    base = dict(strategies=[StrategyEntry(name="a"), StrategyEntry(name="b")])
    base.update(kw)
    return EnsembleConfig(**base)


def picks(*sigs):
    return [(f"s{i}", s) for i, s in enumerate(sigs)]


def sig(d, du, prob=None):
    return Signal(direction=d, duration=du, duration_unit="t",
                  extras={} if prob is None else {"conditional_prob": prob})


# ---- empate direccional 50/50 ----

def test_empate_veto():
    c = cfg(tie_policy="veto")
    assert aggregate(picks(sig("CALL", 3), sig("PUT", 3)), c, last_known=None, anchor_epoch=E0) is None


def test_empate_priority_gana_primera():
    c = cfg(tie_policy="priority")
    out = aggregate(picks(sig("PUT", 3), sig("CALL", 3)), c, last_known=None, anchor_epoch=E0)
    assert out.direction == "PUT"


def test_empate_confidence():
    c = cfg(tie_policy="confidence")
    out = aggregate(picks(sig("CALL", 3, 0.6), sig("PUT", 3, 0.9)), c, last_known=None, anchor_epoch=E0)
    assert out.direction == "PUT"


def test_empate_last_known_sin_historial_veta():
    c = cfg(tie_policy="last_known")
    assert aggregate(picks(sig("CALL", 3), sig("PUT", 3)), c, last_known=None, anchor_epoch=E0) is None
    out = aggregate(picks(sig("CALL", 3), sig("PUT", 3)), c, last_known="CALL", anchor_epoch=E0)
    assert out.direction == "CALL"


# ---- conflicto de duración ----

@pytest.mark.parametrize("pol,expected", [("min", 2), ("max", 5), ("median", 3), ("winner", 2)])
def test_duracion_politicas(pol, expected):
    c = cfg(duration_policy=pol)
    out = aggregate(picks(sig("CALL", 2), sig("CALL", 3), sig("CALL", 5)), c, last_known=None, anchor_epoch=E0)
    assert out.duration == expected


def test_duracion_reject_spread():
    c = cfg(duration_policy="reject_spread", max_duration_spread=2)
    assert aggregate(picks(sig("CALL", 2), sig("CALL", 5)), c, last_known=None, anchor_epoch=E0) is None
    out = aggregate(picks(sig("CALL", 2), sig("CALL", 4)), c, last_known=None, anchor_epoch=E0)
    assert out is not None


def test_duracion_mode_empate_menor():
    c = cfg(duration_policy="mode")
    out = aggregate(picks(sig("CALL", 2), sig("CALL", 2), sig("CALL", 5), sig("CALL", 5)),
                    c, last_known=None, anchor_epoch=E0)
    assert out.duration == 2


# ---- snapshots inmutables / ancla T / determinismo ----

def _members(mutate_first=False):
    return [
        (StrategyEntry(name="a"), Fixed("CALL", 3, mutate=mutate_first), []),
        (StrategyEntry(name="b"), Fixed("CALL", 4), []),
    ]


def test_snapshot_no_comparte_lista_entre_workers():
    buf = deque(ticks(), maxlen=3600)
    snap = snapshot_ticks(buf)
    ens = StrategyEnsemble(cfg(mode="parallel"), _members(mutate_first=True))
    out = ens.evaluate(snap, ctx={}, inverted_signal=False)
    ens.close()
    assert out is not None
    assert len(buf) == 30                      # buffer original intacto
    assert len(snap) == 30                     # snapshot intacto


def test_ancla_T_identica_en_todos_los_workers():
    snap = snapshot_ticks(deque(ticks(), maxlen=3600))
    members = _members()
    ens = StrategyEnsemble(cfg(mode="parallel"), members)
    ens.evaluate(snap, ctx={}, inverted_signal=False)
    ens.close()
    anchors = [m[1].seen_anchor for m in members]
    assert anchors[0] == anchors[1] == snap[-1].epoch


def test_determinismo_secuencial_vs_paralelo():
    snap = snapshot_ticks(deque(ticks(), maxlen=3600))
    seq = StrategyEnsemble(cfg(mode="sequential"), _members())
    par = StrategyEnsemble(cfg(mode="parallel"), _members())
    a = seq.evaluate(snap, ctx={}, inverted_signal=False)
    b = par.evaluate(snap, ctx={}, inverted_signal=False)
    par.close()
    assert (a.direction, a.duration) == (b.direction, b.duration)
    assert a.extras["ensemble"]["votes"] == b.extras["ensemble"]["votes"]


def test_nombres_duplicados_fail_fast():
    with pytest.raises(ValueError):
        EnsembleConfig(strategies=[StrategyEntry(name="a"), StrategyEntry(name="a")])