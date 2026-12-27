"""Ciclo de vida de rondas. Dueño ÚNICO del estado de ronda (Fase 2)."""
from __future__ import annotations

import asyncio
import logging
from collections import deque
from datetime import UTC, datetime
from typing import Awaitable, Callable, Optional
from uuid import uuid4

from dautomata.db.models import RoundRecord
from dautomata.risk.recovery_matrix_calculator import RecoveryMatrixCalculator, TradeResult

logger = logging.getLogger(__name__)


class RoundManager:
    def __init__(
        self,
        *,
        balance_fetcher: Callable[[], Awaitable[float]],
        limits_check: Callable[[float, str], Awaitable[bool]],
        recovery_calculator: RecoveryMatrixCalculator,
        round_allocation: float,
        max_trades: int,
        persist_rounds: bool,
        round_store=None,
        db_lock: Optional[asyncio.Lock] = None,
        metadata: Callable[[], dict],
    ):
        self._fetch_balance = balance_fetcher
        self._limits_check = limits_check
        self._calculator = recovery_calculator
        self._round_allocation = round_allocation
        self._persist = persist_rounds
        self._store = round_store
        self._db_lock = db_lock or asyncio.Lock()
        self._metadata = metadata
        
        # Estado de ronda: único dueño
        self.initial_round_capital = 0.0
        self.remaining_capital = 0.0
        self.trade_results: deque[TradeResult] = deque(maxlen=max_trades)
        self.max_round_pnl = 0.0
        self.round_target_profit = 0.0
        self.session_start_balance = 0.0
        self._current_round: Optional[RoundRecord] = None
        self._memory_round_id: Optional[str] = None

    async def prepare_startup(self) -> bool:
        if self._persist and self._store is not None:
            try:
                closed = await asyncio.to_thread(self._store.close_all_active_rounds, "ORPHAN_ON_STARTUP")
                if closed:
                    logger.warning("🧹 Cerradas %d rondas huérfanas al iniciar", closed)
            except Exception as exc:
                logger.error("❌ Error limpiando huérfanas: %s", exc)
        
        balance = await self._fetch_balance()
        if self.session_start_balance == 0.0:
            self.session_start_balance = balance
            
        if await self._limits_check(balance, "startup"):
            return False
            
        self.initial_round_capital = min(self._round_allocation, balance)
        self.remaining_capital = self.initial_round_capital
        self.trade_results.clear()
        self.max_round_pnl = 0.0
        self.round_target_profit = self._calculator.get_round_target_profit(
            initial_round_capital=self.initial_round_capital
        )
        self._current_round = None
        self._memory_round_id = None
        return True

    async def initialize_new(self) -> bool:
        try:
            balance = await self._fetch_balance()
            if self.session_start_balance == 0.0:
                self.session_start_balance = balance
                
            if await self._limits_check(balance, "new-round"):
                return False
                
            capital = min(self._round_allocation, balance)
            self.initial_round_capital = capital
            self.remaining_capital = capital
            self.trade_results.clear()
            self.max_round_pnl = 0.0
            self._memory_round_id = f"mem-round-{uuid4().hex[:8]}"
            self.round_target_profit = self._calculator.get_round_target_profit(
                initial_round_capital=self.initial_round_capital
            )
            
            if self._persist and self._store is not None:
                async with self._db_lock:
                    rec = RoundRecord(
                        **self._metadata(),
                        initial_capital=float(self.initial_round_capital),
                        round_target_profit=float(self.round_target_profit),
                        net_pnl=0.0,
                        max_round_pnl=0.0,
                        active=True,
                    )
                    self._current_round = await asyncio.to_thread(self._store.save_round, rec)
                    
            logger.debug(
                "✅ Nueva ronda [%s] | Asig: $%.2f (disp: $%.2f) | Target: $%.2f",
                self._current_round.id if self._current_round else self._memory_round_id,
                self.remaining_capital,
                balance,
                self.round_target_profit,
            )
            return True
        except Exception as e:
            logger.error("❌ Error inicializando ronda: %s", e, exc_info=True)
            return False

    async def finalize(self, reason: str) -> None:
        wins = sum(1 for r in self.trade_results if r == "win")
        losses = sum(1 for r in self.trade_results if r == "loss")
        net = float(self.remaining_capital - self.initial_round_capital)
        round_id = self._current_round.id if self._current_round else self._memory_round_id

        if self._persist and self._store is not None:
            async with self._db_lock:
                if self._current_round is not None:
                    try:
                        r = self._current_round
                        r.active = False
                        r.close_reason = reason
                        r.closed_at = datetime.now(UTC).isoformat()
                        r.final_capital = float(self.remaining_capital)
                        r.net_pnl = net
                        r.max_round_pnl = float(max(r.max_round_pnl, self.max_round_pnl))
                        r.wins = wins
                        r.losses = losses
                        r.trades_count = len(self.trade_results)
                        r.results = list(self.trade_results)
                        self._current_round = await asyncio.to_thread(self._store.save_round, r)
                    except Exception as exc:
                        logger.error("❌ Error cerrando ronda en DB: %s", exc, exc_info=True)
                    finally:
                        self._current_round = None

        self._memory_round_id = None
        logger.info("🏁 Ronda finalizada [%s]: %dW/%dL | %s | PnL: %.2f",
                    round_id, wins, losses, reason, net)

    def has_active(self) -> bool:
        return self._current_round is not None if self._persist else self._memory_round_id is not None