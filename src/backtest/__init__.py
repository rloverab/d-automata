"""Módulo de backtesting determinista v2 (paridad con TradingEngine)."""
from backtest.config import BacktestConfig
from backtest.data import fetch_ticks, load_ticks_file, prepare_ticks
from backtest.engine import BacktestEngine
from backtest.models import BacktestReport, BacktestTrade, RoundSummary, SweepReport, SweepRow
from backtest.runner import export_run, run_sweep

__all__ = ["BacktestConfig", "BacktestEngine", "BacktestReport", "BacktestTrade",
           "RoundSummary", "SweepReport", "SweepRow", "fetch_ticks", "load_ticks_file",
           "prepare_ticks", "run_sweep", "export_run"]