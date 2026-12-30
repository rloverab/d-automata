import pytest
from derivpy import Tick
from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy
from dautomata.backtest import BacktestConfig, BacktestEngine, run_sweep, prepare_ticks
from dautomata.backtest.data import load_ticks_jsonl

E0 = 1_700_000_000

def make_ticks(n, bumps=None):
    bumps = bumps or {}
    return [Tick(symbol="1HZ10V", epoch=E0 + i, quote=float(bumps.get(i, 100.0))) for i in range(n)]

class Scripted(Strategy):
    def __init__(self, script): self.script = script
    def get_signal(self, data, duration=10, duration_unit="t", inverted_signal=False, **kw):
        idx = len(data) - 1  # válido con n < max_buffer_size
        if idx in self.script:
            d, dur = self.script[idx]
            return Signal(direction=d, duration=dur, duration_unit="t", extras={"i": idx})
        return None

class AlwaysCall(Strategy):
    def get_signal(self, data, duration=10, duration_unit="t", inverted_signal=False, **kw):
        return Signal(direction="CALL", duration=duration, duration_unit="t")

def base_cfg(**kw):
    d = dict(symbol="1HZ10V", duration=3, initial_capital=40.0, round_allocation=10.0,
             min_bet=0.35, max_trades=2, target_wins=1, payout_pct=90.5,
             warmup_ticks=50, max_buffer_size=3600)
    d.update(kw)
    return BacktestConfig(**d)

def run(script, ticks, **kw):
    return BacktestEngine(base_cfg(**kw), Scripted(script), ticks=ticks).run()

def test_entry_delay_y_exit():
    r = run({60: ("CALL", 3)}, make_ticks(120, {64: 101.0}))
    t = r.trades[0]
    assert (t.signal_idx, t.entry_idx, t.exit_idx) == (60, 61, 64)
    assert t.result == "win" and t.stake == 3.22 and t.pnl == 2.91
    assert r.performance.final_balance == 42.91
    assert r.round_details[0].close_reason == "TARGET_WINS_REACHED"

def test_tie_loss_call_consume_paso():
    r = run({60: ("CALL", 3), 80: ("CALL", 3)}, make_ticks(120, {84: 101.0}))
    t0, t1 = r.trades
    assert t0.result == "loss" and t0.pnl == -3.22
    assert [t.stake for t in r.trades] == [3.22, 6.78]
    assert r.round_details[0].results == ["loss", "win"]

def test_recovery_all_in():
    r = run({60: ("CALL", 3), 80: ("CALL", 3)}, make_ticks(120, {64: 99.0, 84: 101.0}))
    assert [t.stake for t in r.trades] == [3.22, 6.78]
    assert r.performance.final_balance == 42.92
    assert r.round_details[0].net_pnl == 2.92

def test_dos_losses_cierra_ronda():
    r = run({60: ("CALL", 3), 80: ("CALL", 3), 100: ("CALL", 3)},
            make_ticks(140, {64: 99.0, 84: 99.0, 104: 101.0}))
    assert r.round_details[0].close_reason == "MAX_TRADES_REACHED"
    assert r.trades[2].round_id == 2 and r.performance.final_balance == 32.91

def test_cooldown_omision_ocupa_slot():
    script = {60: ("CALL", 3), 70: ("CALL", 3), 71: ("CALL", 3), 72: ("CALL", 3),
              74: ("CALL", 3), 78: ("CALL", 3)}
    r = run(script, make_ticks(120, {64: 99.0, 82: 101.0}),
            use_cooldown=True, cooldown_threshold=1, cooldown_omissions=2)
    assert r.funnel.signals_omitted_cooldown == 2
    assert r.funnel.cooldown_omissions_completed == 2
    assert r.funnel.skipped_concurrency >= 2
    assert len(r.trades) == 2 and r.trades[1].signal_idx == 78

def test_stop_loss_global():
    r = run({60: ("CALL", 3), 80: ("CALL", 3), 100: ("CALL", 3)},
            make_ticks(140, {64: 99.0, 84: 99.0, 104: 101.0}), stop_loss=33.0)
    assert r.stop_reason == "GLOBAL_STOP_LOSS" and len(r.trades) == 2

def test_take_profit_global():
    r = run({60: ("CALL", 3), 80: ("CALL", 3)}, make_ticks(120, {64: 101.0, 84: 101.0}), take_profit=42.0)
    assert r.stop_reason == "GLOBAL_TAKE_PROFIT" and len(r.trades) == 1

def test_concurrencia_sin_reserva():
    r = BacktestEngine(base_cfg(max_concurrent_trades=2), AlwaysCall(), ticks=make_ticks(120)).run()
    assert r.funnel.skipped_concurrency > 0
    assert r.trades[0].stake == r.trades[1].stake == 3.22  # paridad live: sin reserva

def test_streak_inversion():
    r = run({60: ("CALL", 3), 80: ("CALL", 3), 100: ("CALL", 3)},
            make_ticks(140, {64: 99.0, 84: 99.0, 104: 101.0}),
            use_streak_inversion=True, streak_inversion_threshold=1)
    assert r.funnel.streak_inversion_flips == 2 and r.final_inverted_signal is False

def test_determinismo():
    ticks = make_ticks(120, {64: 99.0, 84: 101.0}); script = {60: ("CALL", 3), 80: ("CALL", 3)}
    assert run(script, ticks).model_dump() == run(script, ticks).model_dump()

def test_un_solo_uso():
    e = BacktestEngine(base_cfg(), Scripted({}), ticks=make_ticks(120)); e.run()
    with pytest.raises(RuntimeError):
        e.run()

def test_trade_abierto_al_final():
    r = BacktestEngine(base_cfg(max_concurrent_trades=2), AlwaysCall(), ticks=make_ticks(55)).run()
    assert r.open_trades_at_end == 1 and r.stop_reason == "END_OF_DATA"

def test_stake_fijo():
    r = run({60: ("CALL", 3)}, make_ticks(120, {64: 101.0}), use_fixed_stake=True, fixed_stake_amount=1.0)
    assert r.trades[0].stake == 1.0 and r.capital_mode == "FIXED"

def test_early_exit():
    r = run({60: ("CALL", 3)}, make_ticks(120, {64: 101.0}), use_early_exit=True, early_exit_threshold=0.70)
    assert r.round_details[0].close_reason == "EARLY_EXIT_PROFIT_THRESHOLD"

def test_datos_insuficientes():
    r = run({}, make_ticks(10))
    assert r.error and r.stop_reason == "NOT_STARTED"

def test_jsonl_roundtrip(tmp_path):
    ticks = make_ticks(200)
    p = tmp_path / "ticks.jsonl"
    p.write_text("\n".join(t.model_dump_json() for t in ticks))
    clean, summ = prepare_ticks(load_ticks_jsonl(p), "1HZ10V")
    assert len(clean) == 200 and summ.duplicates_removed == 0 and summ.max_gap_seconds == 1.0