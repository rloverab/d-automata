from typing import Any, Literal
from pydantic import Field

from dautomata.db.base import BaseDocument


class RoundRecord(BaseDocument):
    doc_type: Literal["round"] = Field(default="round", alias="docType")

    symbol: str
    strategy: str
    duration_ticks: int
    inverted_signal: bool = False

    max_trades: int = 3
    target_wins: int = 1
    payout_pct: float = 90.0

    initial_capital: float
    final_capital: float | None = None
    round_target_profit: float = 0.0
    net_pnl: float = 0.0
    max_round_pnl: float = 0.0

    wins: int = 0
    losses: int = 0
    trades_count: int = 0
    results: list[str] = Field(default_factory=list)

    active: bool = True
    close_reason: str | None = None
    closed_at: str | None = None


class TradeRecord(BaseDocument):
    doc_type: Literal["trade"] = Field(default="trade", alias="docType")

    round_id: str | None = None
    contract_id: str | int | None = None
    symbol: str
    strategy: str = "unknown"
    direction: Literal["CALL", "PUT"]
    duration: int
    duration_unit: Literal["t", "s", "m", "h", "d"] = "t"
    inverted_signal: bool = False

    stake: float
    payout: float
    profit: float
    result: Literal["win", "loss", "draw"]
    remaining_capital: float

    entry_epoch: int | float | None = None
    exit_epoch: int | float | None = None

    strategy_class: str | None = None      # nombre de clase real del ganador
    is_cooldown: bool = False
    entry_price: float | None = None
    exit_price: float | None = None
    
    extras: dict[str, Any] = Field(default_factory=dict)