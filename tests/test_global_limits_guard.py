import pytest
from dautomata.risk.global_limits import GlobalLimitsGuard, LimitsAction

BASE = dict(take_profit=10040.0, stop_loss=9960.0, min_bet=0.35, round_allocation=40.0)

def g(**kw):
    return GlobalLimitsGuard(**{**BASE, **kw})

def test_sin_trailing_tp_detiene():
    d = g().evaluate(10040.30)
    assert d.action is LimitsAction.GLOBAL_TAKE_PROFIT and not d.shifted
    assert d.reason == "GLOBAL_TAKE_PROFIT"

def test_trailing_desplaza_y_continua():
    guard = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    d = guard.evaluate(10040.30, "new-round")
    assert d.action is LimitsAction.CONTINUE and d.shifted
    assert (guard.take_profit, guard.stop_loss, guard.level) == (10080.0, 10000.0, 1)

def test_idempotente_mismo_balance():
    guard = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    guard.evaluate(10040.30)
    assert not guard.evaluate(10040.30).shifted and guard.level == 1

def test_overshoot_multi_paso():
    guard = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    guard.evaluate(10085.0)
    assert (guard.take_profit, guard.stop_loss, guard.level) == (10120.0, 10040.0, 2)

@pytest.mark.parametrize("step", [None, 0])
def test_step_fallback_round_allocation(step):
    guard = g(use_trailing_global_limits=True, trailing_global_step=step)
    guard.evaluate(10040.30)
    assert guard.take_profit == 10080.0

def test_ratchet_no_baja_y_sl_desplazado_detiene():
    guard = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    guard.evaluate(10085.0)                       # TP 10120 / SL 10040
    assert guard.evaluate(10050.0).action is LimitsAction.CONTINUE
    assert guard.take_profit == 10120.0           # no retrocede
    assert guard.evaluate(10039.0).action is LimitsAction.GLOBAL_STOP_LOSS

def test_snapshot_restore_idempotente():
    guard = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    guard.evaluate(10085.0)
    s = guard.snapshot()
    g2 = g(use_trailing_global_limits=True, trailing_global_step=40.0)
    g2.restore(take_profit=s["take_profit"], stop_loss=s["stop_loss"], level=s["level"])
    assert g2.take_profit == 10120.0 and not g2.evaluate(10085.0).shifted

@pytest.mark.parametrize("kw", [{"stop_loss": 10040.0}, {"min_bet": 0}, {"trailing_global_step": -1}])
def test_validaciones_constructor(kw):
    with pytest.raises(ValueError):
        g(**kw)