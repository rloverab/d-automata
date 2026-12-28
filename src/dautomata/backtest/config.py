"""Configuración tipada del backtest (Pydantic v2). Inmutable y validada."""
from __future__ import annotations

import logging
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from dautomata.config.risk_config import RiskConfig

logger = logging.getLogger(__name__)


class BacktestConfig(RiskConfig):
    """Parámetros de una corrida de backtest. Hereda TODO el capital/riesgo de RiskConfig.

    Aquí solo se declaran campos propios del backtest. Los defaults de capital/riesgo
    viven en RiskConfig (fuente única); para calibrar el backtest usa
    config/profiles/backtest.yaml (sección risk), no redeclares campos aquí.
    """
    model_config = ConfigDict(frozen=True, extra="forbid")

    # --- Campos propios del backtest (no existen en RiskConfig) ---
    symbol: str = "1HZ10V"
    duration: int = Field(default=5, ge=1, le=10)
    entry_delay_ticks: int = Field(default=1, ge=1, le=5)
    warmup_ticks: int = Field(default=50, ge=0)
    max_buffer_size: int = Field(default=3600, ge=50)
    initial_balance: float = Field(default=10000.0)   # ⚠️ verificar uso (el motor usa initial_capital)
    fetch_count: int = Field(default=5000)            # ⚠️ verificar uso (el CLI usa args.fetch)
    rng_seed: int = Field(default=42)

    use_min_viability: bool = False
    min_viability_pct: float = Field(default=0.10, gt=0, le=1)

    use_fixed_stake: bool = False
    fixed_stake_amount: float = Field(default=1.0, gt=0)

    @model_validator(mode="after")
    def _validate_backtest_extras(self) -> "BacktestConfig":
        # RiskConfig._validate ya corrió (heredado). Aquí solo lo propio del backtest:
        if self.take_profit is not None and self.take_profit <= self.initial_capital:
            raise ValueError("take_profit debe ser > initial_capital")
        if self.stop_loss is not None and self.take_profit is not None and self.stop_loss >= self.take_profit:
            raise ValueError("stop_loss debe ser < take_profit")
        if self.use_fixed_stake and self.fixed_stake_amount < self.min_bet:
            raise ValueError("fixed_stake_amount debe ser >= min_bet")
        return self