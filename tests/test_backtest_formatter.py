from __future__ import annotations

from derivpy import Tick

from dautomata.backtest import BacktestConfig, BacktestEngine
from dautomata.backtest.formatter import format_single_report, format_sweep_report
from dautomata.backtest.models import SweepReport, SweepRow
from dautomata.core.models import Signal
from dautomata.filters.base import Filter
from dautomata.strategies.base import Strategy

E0 = 1_700_000_000


def make_ticks(n: int) -> list[Tick]:
    return [Tick(symbol="1HZ100V", epoch=E0 + i, quote=100.0) for i in range(n)]


class AlwaysCall(Strategy):
    def get_signal(self, data, duration=10, duration_unit="t", inverted_signal=False, **kw):
        return Signal(direction="CALL", duration=3, duration_unit="t")


class RejectAll(Filter):
    def __call__(self, signal: Signal) -> Signal | None:
        return None


def cfg() -> BacktestConfig:
    return BacktestConfig(
        symbol="1HZ100V", duration=3, initial_capital=40.0, round_allocation=10.0,
        min_bet=0.35, max_trades=2, target_wins=1, payout_pct=90.5,
        warmup_ticks=50, max_buffer_size=3600,
    )


def test_cero_trades_no_revienta_y_reporta_na():
    """Regresión: profit_factor=None (gross_loss==0) no debe romper el formatter."""
    report = BacktestEngine(cfg(), AlwaysCall(), filters=[RejectAll()],
                            ticks=make_ticks(200)).run()
    assert report.performance.total_trades == 0
    assert report.performance.profit_factor is None

    out = format_single_report(report)          # no debe lanzar TypeError
    assert "N/A" in out
    assert "SIN TRADES EJECUTADOS" in out
    assert "EMBUDO DE SEÑALES" in out


def test_solo_ganancias_pf_none_no_revienta():
    """Serie estrictamente creciente => todo CALL gana (exit > entry). PF=None, sin pérdidas."""
    ticks = [Tick(symbol="1HZ100V", epoch=E0 + i, quote=100.0 + i * 0.01) for i in range(200)]
    report = BacktestEngine(cfg(), AlwaysCall(), ticks=ticks).run()
    assert report.performance.total_trades > 0
    assert report.performance.losses == 0
    assert report.performance.profit_factor is None
    out = format_single_report(report)
    assert "N/A" in out and "no hubo pérdidas" in out


def _row(pf: float | None) -> SweepRow:
    return SweepRow(duration=3, inverted_signal=False, net_pnl=1.0, final_balance=41.0,
                    total_trades=2, win_rate=1.0, profit_factor=pf,
                    max_drawdown_pct=0.0, total_rounds=1, stop_reason="END_OF_DATA")


def test_sweep_con_pf_none_no_revienta():
    sweep = SweepReport(strategy="X", symbol="1HZ100V", n_ticks=200,
                        rows=[_row(None), _row(1.5)], best_by_net_pnl=_row(None))
    out = format_sweep_report(sweep)            # filas y bloque MEJOR
    assert "N/A" in out