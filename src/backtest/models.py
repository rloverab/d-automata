"""Modelos de salida del backtest (Pydantic v2, inmutables)."""
from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

TradeOutcome = Literal["win", "loss", "draw"]
RoundOutcome = Literal["win", "loss", "flat"]


class BacktestTrade(BaseModel):
    """Compatible estructuralmente con utils.TradeExporter (model_dump)."""
    model_config = ConfigDict(frozen=True)
    entry_epoch: float
    exit_epoch: float
    direction: str
    entry_price: float
    exit_price: float
    duration_ticks: int
    result: TradeOutcome
    stake: float
    pnl: float
    balance_after: float
    round_id: int
    matrix_step: int
    signal_generation_epoch: float
    entry_idx: int
    exit_idx: int
    signal_idx: int
    metadata: Dict[str, Any] = Field(default_factory=dict)


class RoundSummary(BaseModel):
    model_config = ConfigDict(frozen=True)
    round_id: int
    start_epoch: float
    end_epoch: float
    initial_capital: float
    final_capital: float
    net_pnl: float
    max_round_pnl: float
    target_profit: float
    trades_count: int
    wins: int
    losses: int
    draws: int
    results: List[TradeOutcome]
    close_reason: str
    outcome: RoundOutcome


class SignalFunnel(BaseModel):
    model_config = ConfigDict(frozen=True)
    ticks_processed: int = 0
    signals_attempted: int = 0
    signals_generated: int = 0
    signals_passed_filter: int = 0
    signals_executed: int = 0
    signals_omitted_cooldown: int = 0
    cooldown_omissions_completed: int = 0
    skipped_capital_gate: int = 0
    skipped_concurrency: int = 0
    skipped_bet_inactive: int = 0
    skipped_stake_invalid: int = 0
    skipped_duration_unit: int = 0
    filter_efficiency: float = 0.0
    streak_inversion_flips: int = 0


class PerformanceMetrics(BaseModel):
    model_config = ConfigDict(frozen=True)
    initial_capital: float
    final_balance: float
    net_pnl: float
    roi_pct: float
    total_trades: int
    wins: int
    losses: int
    draws: int
    win_rate: float
    decisive_win_rate: float
    breakeven_win_rate: float
    gross_profit: float
    gross_loss: float
    profit_factor: Optional[float] = None  # None = sin pérdidas (evita inf en JSON)
    expectancy_per_trade: float
    total_staked: float
    max_consecutive_losses: int
    max_drawdown_abs: float
    max_drawdown_pct: float
    peak_balance: float
    min_balance: float


class RoundMetrics(BaseModel):
    model_config = ConfigDict(frozen=True)
    total_rounds: int
    rounds_won: int
    rounds_lost: int
    rounds_flat: int
    round_win_rate: float
    max_consecutive_round_losses: int
    avg_round_pnl: float
    close_reasons: Dict[str, int]


class DataSummary(BaseModel):
    model_config = ConfigDict(frozen=True)
    symbol: str
    n_ticks: int
    first_epoch: float
    last_epoch: float
    duplicates_removed: int
    max_gap_seconds: float
    gaps_over_5s: int


class BacktestReport(BaseModel):
    model_config = ConfigDict(frozen=True)
    strategy: str
    capital_mode: Literal["FIXED", "RECOVERY_MATRIX"]
    stop_reason: Literal["END_OF_DATA", "GLOBAL_STOP_LOSS", "GLOBAL_TAKE_PROFIT",
                         "GLOBAL_MIN_BALANCE", "ROUND_INIT_FAILED", "NOT_STARTED"]
    config: Dict[str, Any]
    data: DataSummary
    funnel: SignalFunnel
    performance: PerformanceMetrics
    rounds: RoundMetrics
    round_details: List[RoundSummary]
    trades: List[BacktestTrade]
    open_trades_at_end: int
    final_inverted_signal: bool
    error: Optional[str] = None


class SweepRow(BaseModel):
    model_config = ConfigDict(frozen=True)
    duration: int
    inverted_signal: bool
    net_pnl: float
    final_balance: float
    total_trades: int
    win_rate: float
    profit_factor: Optional[float] = None
    max_drawdown_pct: float
    total_rounds: int
    stop_reason: str
    error: Optional[str] = None


class SweepReport(BaseModel):
    model_config = ConfigDict(frozen=True)
    strategy: str
    symbol: str
    n_ticks: int
    rows: List[SweepRow]
    best_by_net_pnl: Optional[SweepRow] = None
    caveat: str = ("Barrido sobre la misma muestra: riesgo de sobreajuste (multiple testing). "
                   "Validar fuera de muestra y en demo antes de capital real.")