"""Barridos reproducibles con aislamiento de estado por corrida."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Callable, List, Optional, Sequence

from derivpy import Tick
from dautomata.filters.base import Filter
from dautomata.strategies.base import Strategy

from dautomata.backtest.config import BacktestConfig
from dautomata.backtest.engine import BacktestEngine
from dautomata.backtest.models import BacktestReport, SweepReport, SweepRow

logger = logging.getLogger(__name__)
StrategyFactory = Callable[[], Strategy]
FiltersFactory = Callable[[], List[Filter]]


def run_sweep(
    ticks: List[Tick], 
    strategy_factory: StrategyFactory, 
    base_config: BacktestConfig,
    durations: Sequence[int], 
    inverted_options: Sequence[bool] = (False,),
    filters_factory: Optional[FiltersFactory] = None,
    strategy_name: str = "unknown"
) -> SweepReport:
    """Cada corrida recibe estrategia/filtros/motor NUEVOS: sin fuga de estado entre runs."""
    rows: List[SweepRow] = []
    for duration in durations:
        for inverted in inverted_options:
            cfg = base_config.model_copy(update={"duration": duration, "inverted_signal": inverted})
            engine = BacktestEngine(
                config=cfg, strategy=strategy_factory(),
                filters=filters_factory() if filters_factory else [], ticks=ticks,
            )
            report = engine.run()
            p = report.performance
            rows.append(SweepRow(
                duration=duration, inverted_signal=inverted, net_pnl=p.net_pnl,
                final_balance=p.final_balance, total_trades=p.total_trades, win_rate=p.win_rate,
                profit_factor=p.profit_factor, max_drawdown_pct=p.max_drawdown_pct,
                total_rounds=report.rounds.total_rounds, stop_reason=report.stop_reason, error=report.error,
            ))
    valid = [r for r in rows if r.error is None]
    best = max(valid, key=lambda r: r.net_pnl) if valid else None
    return SweepReport(strategy=strategy_name, symbol=base_config.symbol,
                       n_ticks=len(ticks), rows=rows, best_by_net_pnl=best)


def export_run(report: BacktestReport, out_dir: str | Path, prefix: str) -> None:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{prefix}_report.json").write_text(report.model_dump_json(indent=2), encoding="utf-8")
    try:
        from dautomata.exporters.backtest_trades import TradeExporter
        TradeExporter.to_jsonl(report.trades, out / f"{prefix}_trades.jsonl")
        TradeExporter.to_csv(report.trades, out / f"{prefix}_trades.csv")
    except ImportError:
        with open(out / f"{prefix}_trades.jsonl", "w", encoding="utf-8") as f:
            for t in report.trades:
                f.write(t.model_dump_json() + "\n")