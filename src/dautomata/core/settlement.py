"""Liquidación rise/fall por ticks: fuente única para backtest y cooldown virtual.

Política unificada tie=loss: exit == spot pierde el stake (verificada 4/4 en
logs live 1HZ100V, sesión 2026-12-28/29). En live el broker es la autoridad de
caja (trade_executor usa contract.profit); este helper gobierna toda simulación
por ticks para garantizar paridad determinista.
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

SettleResult = Literal["win", "loss"]


class Settlement(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    result: SettleResult
    profit: float


def classify_tick_outcome(direction: str, spot: float, exit_quote: float) -> SettleResult:
    """CALL gana si exit > spot; PUT si exit < spot; empate => loss (tie=loss)."""
    if direction not in ("CALL", "PUT"):
        raise ValueError(f"dirección no soportada para rise/fall: {direction!r}")
    if (direction == "CALL" and exit_quote > spot) or (direction == "PUT" and exit_quote < spot):
        return "win"
    return "loss"


def settle_tick_contract(
    direction: str, spot: float, exit_quote: float, stake: float, payout_pct: float
) -> Settlement:
    """profit win = round(stake * payout_pct / 100, 2); loss/tie = -stake."""
    if stake <= 0 or payout_pct <= 0:
        raise ValueError("stake y payout_pct deben ser > 0")
    result = classify_tick_outcome(direction, spot, exit_quote)
    profit = round(stake * payout_pct / 100.0, 2) if result == "win" else -stake
    return Settlement(result=result, profit=profit)