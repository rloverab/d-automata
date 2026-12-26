"""Configuración tipada del backtest (Pydantic v2). Inmutable y validada."""
from __future__ import annotations

import logging
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.config.risk_config import RiskConfig

logger = logging.getLogger(__name__)


class BacktestConfig(RiskConfig):
    """Parámetros de una corrida. Refleja los campos equivalentes de TradingEngine."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str = "1HZ10V"
    duration: int = Field(default=5, ge=1, le=10)
    entry_delay_ticks: int = Field(default=1, ge=1, le=5)
    max_concurrent_trades: int = Field(default=1, ge=1, le=10)
    payout_pct: float = Field(default=90.5, gt=0)
    warmup_ticks: int = Field(default=50, ge=0)
    max_buffer_size: int = Field(default=3600, ge=50)

    initial_balance: float = Field(default=10000.0)
    fetch_count: int = Field(default=5000)
    rng_seed: int = Field(default=42)

    initial_capital: float = Field(default=100.0, gt=0)
    round_allocation: float = Field(default=15.0, gt=0)
    take_profit: Optional[float] = None
    stop_loss: Optional[float] = Field(default=None, ge=0)
    min_bet: float = Field(default=0.35, gt=0)

    max_trades: int = Field(default=3, ge=1, le=10)
    target_wins: int = Field(default=1, ge=1)
    use_early_exit: bool = False
    early_exit_threshold: float = Field(default=0.70, gt=0, le=1)
    use_trailing_stop: bool = False
    trailing_stop_pct: float = Field(default=0.50, gt=0, le=1)
    use_min_viability: bool = False
    min_viability_pct: float = Field(default=0.10, gt=0, le=1)

    use_fixed_stake: bool = False
    fixed_stake_amount: float = Field(default=1.0, gt=0)

    invert_signal: bool = False
    inverted_signal: bool = False
    use_streak_inversion: bool = False
    streak_inversion_threshold: int = Field(default=4, ge=1)
    streak_inversion_reset_on_flip: bool = True

    use_cooldown: bool = False
    cooldown_threshold: int = Field(default=3, ge=1)
    cooldown_omissions: int = Field(default=2, ge=1)

    @model_validator(mode="after")
    def _validate_consistency(self) -> "BacktestConfig":
        if 0 < self.payout_pct < 1:
            logger.warning("payout_pct=%s decimal; normalizando x100", self.payout_pct)
            object.__setattr__(self, "payout_pct", self.payout_pct * 100)
        if self.payout_pct > 100:
            raise ValueError("payout_pct debe estar en (0, 100]")
        if self.target_wins > self.max_trades:
            raise ValueError("target_wins no puede exceder max_trades")
        if self.stop_loss is not None and self.stop_loss >= self.initial_capital:
            raise ValueError(f"stop_loss ({self.stop_loss}) debe ser estrictamente menor que initial_capital ({self.initial_capital})")
        if self.round_allocation > self.initial_capital:
            raise ValueError(f"round_allocation ({self.round_allocation}) no puede exceder initial_capital ({self.initial_capital})")
        if self.take_profit is not None and self.take_profit <= self.initial_capital:
            raise ValueError("take_profit debe ser > initial_capital")
        if self.stop_loss is not None and self.take_profit is not None and self.stop_loss >= self.take_profit:
            raise ValueError("stop_loss debe ser < take_profit")
        if self.use_fixed_stake and self.fixed_stake_amount < self.min_bet:
            raise ValueError("fixed_stake_amount debe ser >= min_bet")
        return self