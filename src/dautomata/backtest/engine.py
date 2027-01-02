"""
BacktestEngine v2 — Reconstrucción determinista alineada con TradingEngine.

Contrato de paridad con live:
  1. Señal en T, entrada en T+entry_delay_ticks (default 1). Exit = entry + signal.duration.
  2. Contabilidad LIVE: el stake NO se reserva al entrar; remaining_capital += profit al liquidar.
  3. Tie (exit == spot) -> pérdida del stake (tie=loss, paridad live; core.settlement).
  4. Rotación de rondas post-trade (_evaluate_round_completion) y por tick (_ensure_active_round).
     Primera ronda con inicialización perezosa (como _has_active_round_state en el consumer).
  5. Cooldown = omisión de señales; cada omisión ocupa un slot de concurrencia hasta su
     exit virtual: end_idx = entry_idx + duration (entry_idx = i + entry_delay_ticks),
     en paridad con _execute_cooldown_for_signal (la tarea live vive hasta el tick de
     exit, no hasta entry + duration - 1). Al completarse, el resultado virtual se
     clasifica con core.settlement (tie=loss) y alimenta al LossStreakInverter igual
     que un trade real; no afecta capital, trade_results ni _consecutive_losses
     (la racha del inverter es un contador independiente).
  6. Early Exit / Trailing / Viabilidad delegados al RecoveryMatrixCalculator real.
  7. SL/TP globales por nivel absoluto de balance: post-trade y al iniciar ronda.

Divergencias defensivas documentadas (no alteran el flujo con concurrencia=1):
  - stake > balance simulado -> se omite (live recibiría rechazo de API).
  - duration_unit != "t" -> se omite (motor tick-based).
  - trades abiertos al final de datos NO se liquidan: se reportan en open_trades_at_end.
  - empates de liquidación en un tick: orden determinista (exit_idx, entry_idx).
  - quirk live replicado: Early Exit/Trailing retornan sin activar cooldown pendiente.
"""
from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
import logging
from typing import Any, Dict, List, Optional

from derivpy import Tick
from dautomata.core.models import Signal
from dautomata.core.settlement import settle_tick_contract, classify_tick_outcome
from dautomata.core.ensemble import StrategyEnsemble
from dautomata.filters.base import Filter
from dautomata.inverter.loss_streak_inverter import LossStreakInverter
from dautomata.risk.recovery_matrix_calculator import RecoveryMatrixCalculator
from dautomata.strategies.base import Strategy

from dautomata.backtest.config import BacktestConfig
from dautomata.backtest.data import prepare_ticks
from dautomata.backtest.models import (
    BacktestReport, BacktestTrade, DataSummary, PerformanceMetrics,
    RoundMetrics, RoundSummary, SignalFunnel,
)

logger = logging.getLogger(__name__)


@dataclass
class _OpenTrade:
    entry_idx: int
    exit_idx: int
    signal_idx: int
    direction: str
    entry_price: float
    stake: float
    signal_epoch: float
    duration: int
    matrix_step: int
    round_id: int
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class _CooldownTask:
    end_idx: int
    direction: str = "CALL"
    entry_idx: int = 0
    duration: int = 0


@dataclass
class _Funnel:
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


class BacktestEngine:
    """Motor de un solo uso: una instancia = una corrida reproducible."""

    def __init__(self, config: BacktestConfig, strategy: Strategy,
                 filters: Optional[List[Filter]] = None, ticks: Optional[List[Tick]] = None, ensemble: StrategyEnsemble | None = None) -> None:
        self.cfg = config
        self.strategy = strategy
        self.filters: List[Filter] = list(filters or [])
        self.ensemble = ensemble
        self._input_ticks: List[Tick] = list(ticks or [])
        self._has_run = False

        self.calculator = RecoveryMatrixCalculator(
            payout_pct=config.payout_pct, max_trades=config.max_trades,
            target_wins=config.target_wins, min_bet=config.min_bet,
            use_early_exit=config.use_early_exit, early_exit_threshold=config.early_exit_threshold,
            use_trailing_stop=config.use_trailing_stop, trailing_stop_pct=config.trailing_stop_pct,
            use_min_viability=config.use_min_viability, min_viability_pct=config.min_viability_pct,
        )
        self.streak_inverter = LossStreakInverter(
            enabled=config.use_streak_inversion, loss_threshold=config.streak_inversion_threshold,
            reset_on_flip=config.streak_inversion_reset_on_flip,
        )

        self.balance: float = config.initial_capital
        self.remaining_capital: float = 0.0
        self.initial_round_capital: float = 0.0
        self.round_target_profit: float = 0.0
        self.max_round_pnl: float = 0.0
        self.round_start_epoch: float = 0.0
        self.trade_results: deque[str] = deque(maxlen=config.max_trades)
        self._round_id: Optional[int] = None
        self._round_counter: int = 0

        self._inverted_signal: bool = config.inverted_signal
        self._in_cooldown: bool = False
        self._cooldown_omitted: int = 0
        self._consecutive_losses: int = 0
        self._consecutive_lost_rounds: int = 0

        self._open_trades: List[_OpenTrade] = []
        self._cooldown_tasks: List[_CooldownTask] = []
        self._completed: List[BacktestTrade] = []
        self._rounds: List[RoundSummary] = []
        self._equity: List[float] = [config.initial_capital]

        self._f = _Funnel()
        self._stop_reason: str = "END_OF_DATA"
        self._stopped: bool = False
        self._data_summary: Optional[DataSummary] = None
        self._ticks: List[Tick] = []

    # ----------------------------- API ----------------------------- #
    def run(self) -> BacktestReport:
        if self._has_run:
            raise RuntimeError("BacktestEngine es de un solo uso; crea una instancia nueva")
        self._has_run = True

        self._ticks, self._data_summary = prepare_ticks(self._input_ticks, symbol=self.cfg.symbol)
        n = len(self._ticks)
        min_needed = self.cfg.warmup_ticks + self.cfg.entry_delay_ticks + self.cfg.duration + 1
        if n < min_needed:
            return self._build_report(error=f"Datos insuficientes: {n} ticks < {min_needed} requeridos")

        # Espejo de _prepare_startup_round: capital asignado, ronda aún no creada (perezosa)
        if not self._check_global_limits(context="startup"):
            return self._build_report(error="Capital inicial fuera de límites globales")
        self.initial_round_capital = min(self.cfg.round_allocation, self.balance)
        self.remaining_capital = self.initial_round_capital
        self.round_target_profit = self.calculator.get_round_target_profit(self.initial_round_capital)

        window: deque[Tick] = deque(maxlen=self.cfg.max_buffer_size)
        for i, tick in enumerate(self._ticks):
            window.append(tick)
            if i < self.cfg.warmup_ticks:
                continue

            self._settle_at(i)
            if self._stopped:
                break
            if not self._ensure_active_round(i):
                break
            if self.remaining_capital < self.cfg.min_bet:
                self._f.skipped_capital_gate += 1
                continue
            if self._occupancy() >= self.cfg.max_concurrent_trades:
                self._f.skipped_concurrency += 1
                continue

            # self._f.signals_attempted += 1
            # signal = self.strategy.get_signal(
            #     data=list(window), 
            #     duration=self.cfg.duration, 
            #     inverted_signal=self._inverted_signal,
            # )
            # if signal is None:
            #     continue
            # self._f.signals_generated += 1
            # if signal.duration_unit != "t":
            #     self._f.skipped_duration_unit += 1
            #     continue
            
            # signal.extras["_ctx"] = {
            #     "round_step": len(self.trade_results),
            #     "consecutive_lost_rounds": self._consecutive_lost_rounds,
            #     "in_cooldown": self._in_cooldown,
            # }

            # filtered: Optional[Signal] = signal
            # for flt in self.filters:
            #     filtered = flt(filtered)
            #     if filtered is None:
            #         break
            # if filtered is None:
            #     continue
            # self._f.signals_passed_filter += 1

            self._f.signals_attempted += 1
            ctx = {
                "round_step": len(self.trade_results),
                "consecutive_lost_rounds": self._consecutive_lost_rounds,
                "in_cooldown": self._in_cooldown,
            }
            if self.ensemble is not None:
                # Paridad con live: snapshot inmutable, ancla T = último tick del snapshot.
                signal = self.ensemble.evaluate(tuple(window), ctx=ctx, inverted_signal=self._inverted_signal)
                if signal is None:
                    continue
                self._f.signals_generated += 1
                if signal.duration_unit != "t":
                    self._f.skipped_duration_unit += 1
                    continue
                filtered: Optional[Signal] = signal   # las cadenas por-estrategia ya se aplicaron dentro del ensemble
            else:
                signal = self.strategy.get_signal(
                    data=list(window), duration=self.cfg.duration, inverted_signal=self._inverted_signal,
                )
                if signal is None:
                    continue
                self._f.signals_generated += 1
                if signal.duration_unit != "t":
                    self._f.skipped_duration_unit += 1
                    continue
                signal.extras["_ctx"] = ctx
                filtered = signal
                for flt in self.filters:
                    filtered = flt(filtered)
                    if filtered is None:
                        break
                if filtered is None:
                    continue
            self._f.signals_passed_filter += 1
            
            if self._in_cooldown:
                self._f.signals_omitted_cooldown += 1
                entry_idx = i + self.cfg.entry_delay_ticks
                self._cooldown_tasks.append(_CooldownTask(
                    end_idx=entry_idx + filtered.duration,   # ocupación = hasta el exit virtual (paridad live)
                    direction=filtered.direction,
                    entry_idx=entry_idx,
                    duration=filtered.duration,
                ))
                continue

            if self._round_id is None:
                if not self._initialize_new_round(epoch=tick.epoch):
                    if self._stopped:
                        break
                    continue

            bet = self._bet_info()
            if bet["status"] != "ACTIVE":
                self._f.skipped_bet_inactive += 1
                continue
            stake = round(float(bet["next_bet"]), 2)
            if stake <= 0 or stake > self.balance:
                self._f.skipped_stake_invalid += 1
                continue

            entry_idx = i + self.cfg.entry_delay_ticks
            exit_idx = entry_idx + filtered.duration
            if exit_idx >= n:
                self._stop_reason = "END_OF_DATA"
                break
            self._open_trades.append(_OpenTrade(
                entry_idx=entry_idx, exit_idx=exit_idx, signal_idx=i,
                direction=filtered.direction, entry_price=self._ticks[entry_idx].quote,
                stake=stake, signal_epoch=tick.epoch, duration=filtered.duration,
                matrix_step=len(self.trade_results) if not self.cfg.use_fixed_stake else 0,
                round_id=self._round_id, metadata=dict(getattr(filtered, "extras", {}) or {}),
            ))
            self._f.signals_executed += 1

        if self._round_id is not None and len(self.trade_results) > 0:
            self._finalize_round("END_OF_DATA", end_epoch=self._ticks[-1].epoch)
        return self._build_report()

    # ------------------------- estado de ronda ------------------------- #
    def _occupancy(self) -> int:
        return len(self._open_trades) + len(self._cooldown_tasks)

    def _bet_info(self) -> Dict[str, Any]:
        if self.cfg.use_fixed_stake:
            wins = sum(1 for r in self.trade_results if r == "win")
            if wins >= self.cfg.target_wins:
                return {"status": "TARGET_REACHED", "next_bet": 0.0}
            if len(self.trade_results) >= self.cfg.max_trades:
                return {"status": "MAX_TRADES_REACHED", "next_bet": 0.0}
            if self.remaining_capital < self.cfg.fixed_stake_amount:
                return {"status": "INSUFFICIENT_CAPITAL", "next_bet": 0.0}
            return {"status": "ACTIVE", "next_bet": self.cfg.fixed_stake_amount}
        return self.calculator.calculate_next_bet(
            history=list(self.trade_results), current_round_capital=self.remaining_capital,
        )

    def _check_global_limits(self, balance: Optional[float] = None, context: str = "backtest") -> bool:
        """Fuente única de SL/TP globales. Umbrales en paridad con TradingEngine.

        Semántica INVERTIDA respecto al vivo (allí True => detiene): aquí
        True => dentro de límites, continuar; False => motor detenido.
        Síncrono: no hay producer/consumer que despertar; basta marcar
        _stopped/_stop_reason (equivalente al _halt del motor en vivo).
        """
        if self._stopped:
            return False
        bal = self.balance if balance is None else balance
        if (self.cfg.use_trailing_global_limits 
            and self.cfg.take_profit is not None 
            and bal >= self.cfg.take_profit):
            
            step = self.cfg.trailing_global_step or self.cfg.round_allocation
            old_sl = self.cfg.stop_loss
            old_tp = self.cfg.take_profit
            
            new_sl, new_tp = old_sl, old_tp
            while bal >= new_tp:
                new_tp += step
                if new_sl is not None:
                    new_sl += step

            object.__setattr__(self.cfg, "stop_loss", new_sl)
            object.__setattr__(self.cfg, "take_profit", new_tp)
            
            logger.info(
                "📈 TRAILING GLOBAL LIMITS (%s): Balance %.2f >= TP %.2f. "
                "SL: %.2f→%.2f | TP: %.2f→%.2f (step=%.2f)",
                context, bal, old_tp, old_sl, new_sl, old_tp, new_tp, step
            )
        if self.cfg.take_profit is not None and bal >= self.cfg.take_profit:
            logger.info("🎯 TAKE PROFIT GLOBAL (%s). Balance: %.2f", context, bal)
            self._stop_reason, self._stopped = "GLOBAL_TAKE_PROFIT", True
            return False
        if self.cfg.stop_loss is not None and bal <= self.cfg.stop_loss:
            logger.critical("🛑 STOP LOSS GLOBAL (%s). Balance: %.2f", context, bal)
            self._stop_reason, self._stopped = "GLOBAL_STOP_LOSS", True
            return False
        if bal < self.cfg.min_bet:
            logger.critical("💀 BALANCE CRÍTICO (%s): %.2f < %.2f", context, bal, self.cfg.min_bet)
            self._stop_reason, self._stopped = "GLOBAL_MIN_BALANCE", True
            return False
        return True

    def _initialize_new_round(self, epoch: float) -> bool:
        if not self._check_global_limits(context="new-round"):
            return False
        allocation = min(self.cfg.round_allocation, self.balance)
        self._round_counter += 1
        self._round_id = self._round_counter
        self.initial_round_capital = allocation
        self.remaining_capital = allocation
        self.round_start_epoch = epoch
        self.trade_results.clear()
        self.max_round_pnl = 0.0
        self.round_target_profit = self.calculator.get_round_target_profit(allocation)
        return True

    def _finalize_round(self, reason: str, end_epoch: float) -> None:
        pnl = round(self.remaining_capital - self.initial_round_capital, 2)
        results = list(self.trade_results)
        wins = sum(1 for r in results if r == "win")
        losses = sum(1 for r in results if r == "loss")
        draws = sum(1 for r in results if r == "draw")
        outcome = "win" if pnl > 0 else ("loss" if pnl < 0 else "flat")
        
        if results:
            if wins > 0:
                self._consecutive_lost_rounds = 0
            elif losses > 0:
                self._consecutive_lost_rounds += 1
        
        self._rounds.append(RoundSummary(
            round_id=self._round_id or 0, start_epoch=self.round_start_epoch, end_epoch=end_epoch,
            initial_capital=round(self.initial_round_capital, 2),
            final_capital=round(self.remaining_capital, 2),
            net_pnl=pnl, max_round_pnl=round(self.max_round_pnl, 2),
            target_profit=round(self.round_target_profit, 2),
            trades_count=len(results), wins=wins, losses=losses, draws=draws,
            results=results, close_reason=reason, outcome=outcome,
        ))
        self._round_id = None

    def _rotate_round(self, reason: str, end_epoch: float, reset_losses: bool) -> bool:
        if reset_losses:
            self._consecutive_losses = 0
        self._finalize_round(reason, end_epoch)
        return self._initialize_new_round(epoch=end_epoch)

    def _ensure_active_round(self, i: int) -> bool:
        if self._round_id is None:
            return True
        bet = self._bet_info()
        if bet["status"] != "ACTIVE":
            self._consecutive_losses = 0
            epoch = self._ticks[i].epoch
            self._finalize_round(bet["status"], end_epoch=epoch)
            if not self._initialize_new_round(epoch=epoch):
                if not self._stopped:
                    self._stop_reason, self._stopped = "ROUND_INIT_FAILED", True
                return False
            if bet["status"] == "MAX_TRADES_REACHED" and self.cfg.invert_signal:
                self._inverted_signal = not self._inverted_signal
        if self._bet_info()["status"] != "ACTIVE":
            self._stop_reason, self._stopped = "ROUND_INIT_FAILED", True
            return False
        return True

    # --------------------------- liquidación --------------------------- #
    def _settle_at(self, i: int) -> None:
        due = sorted((t for t in self._open_trades if t.exit_idx <= i),
                     key=lambda t: (t.exit_idx, t.entry_idx))
        for trade in due:
            self._open_trades.remove(trade)
            self._resolve_trade(trade)
            if self._stopped:
                return
        done = [ct for ct in self._cooldown_tasks if ct.end_idx <= i]
        for ct in done:
            self._cooldown_tasks.remove(ct)
            # NUEVO: liquidar el trade virtual y alimentar al inverter (paridad con live)
            virtual = classify_tick_outcome(
                ct.direction,
                self._ticks[ct.entry_idx].quote,
                self._ticks[ct.end_idx].quote,
            )
            self._inverted_signal = self.streak_inverter.record_outcome(
                outcome=virtual, current_inverted=self._inverted_signal
            )
            self._f.cooldown_omissions_completed += 1
            self._cooldown_omitted += 1
            if self._cooldown_omitted >= self.cfg.cooldown_omissions:
                self._in_cooldown = False
                self._cooldown_omitted = 0
                self._consecutive_losses = 0

    def _resolve_trade(self, trade: _OpenTrade) -> None:
        exit_tick = self._ticks[trade.exit_idx]
        entry_tick = self._ticks[trade.entry_idx]
        
        settlement = settle_tick_contract(
            direction=trade.direction, spot=trade.entry_price,
            exit_quote=exit_tick.quote, stake=trade.stake, payout_pct=self.cfg.payout_pct,
        )
        result, pnl = settlement.result, settlement.profit

        self.balance = round(self.balance + pnl, 2)
        self.remaining_capital = round(self.remaining_capital + pnl, 2)
        self.trade_results.append(result)
        self._equity.append(self.balance)

        self._inverted_signal = self.streak_inverter.record_outcome(
            outcome=result, current_inverted=self._inverted_signal)

        should_activate_cooldown = False
        if self.cfg.use_cooldown:
            if result == "loss":
                self._consecutive_losses += 1
                if self._consecutive_losses >= self.cfg.cooldown_threshold:
                    should_activate_cooldown = True
            else:
                self._consecutive_losses = 0

        current_pnl = round(self.remaining_capital - self.initial_round_capital, 2)
        if current_pnl > self.max_round_pnl:
            self.max_round_pnl = current_pnl

        self._completed.append(BacktestTrade(
            entry_epoch=entry_tick.epoch, exit_epoch=exit_tick.epoch, direction=trade.direction,
            entry_price=trade.entry_price, exit_price=exit_tick.quote, duration_ticks=trade.duration,
            result=result, stake=trade.stake, pnl=pnl, balance_after=self.balance,
            round_id=trade.round_id, matrix_step=trade.matrix_step,
            signal_generation_epoch=trade.signal_epoch, entry_idx=trade.entry_idx,
            exit_idx=trade.exit_idx, signal_idx=trade.signal_idx, metadata=trade.metadata,
        ))

        epoch = exit_tick.epoch
        if self.cfg.use_early_exit and self.calculator.should_close_round_early(
                current_pnl, self.round_target_profit):
            self._rotate_round("EARLY_EXIT_PROFIT_THRESHOLD", epoch, reset_losses=False)
            return
        if self.calculator.should_activate_trailing_stop(current_pnl, self.max_round_pnl):
            self._rotate_round("TRAILING_STOP_ACTIVATED", epoch, reset_losses=False)
            return
        self._evaluate_round_completion(epoch)
        if self._stopped:
            return
        if not self._check_global_limits(context="post-trade"):
            return
        if should_activate_cooldown:
            self._in_cooldown = True
            self._cooldown_omitted = 0

    def _evaluate_round_completion(self, epoch: float) -> None:
        if self._round_id is None:
            return
        wins = sum(1 for r in self.trade_results if r == "win")
        trades_done = len(self.trade_results)
        bet = self._bet_info()
        reason: Optional[str] = None
        if wins >= self.cfg.target_wins:
            reason = "TARGET_WINS_REACHED"
        elif bet["status"] != "ACTIVE":
            reason = str(bet["status"])
        elif trades_done >= self.cfg.max_trades:
            reason = "MAX_TRADES_REACHED"
        if reason:
            self._rotate_round(reason, epoch, reset_losses=True)

    # ----------------------------- reporte ----------------------------- #
    def _build_report(self, error: Optional[str] = None) -> BacktestReport:
        trades = self._completed
        total = len(trades)
        wins = sum(1 for t in trades if t.result == "win")
        losses = sum(1 for t in trades if t.result == "loss")
        draws = total - wins - losses
        gross_profit = round(sum(t.pnl for t in trades if t.pnl > 0), 2)
        gross_loss = round(abs(sum(t.pnl for t in trades if t.pnl < 0)), 2)
        pf = round(gross_profit / gross_loss, 4) if gross_loss > 0 else None

        max_consec = curr = 0
        for t in trades:
            if t.result == "loss":
                curr += 1
                max_consec = max(max_consec, curr)
            elif t.result == "win":
                curr = 0  # draw no resetea (consistente con LossStreakInverter)

        peak = self._equity[0]
        max_dd_abs = max_dd_pct = 0.0
        for b in self._equity:
            peak = max(peak, b)
            dd = peak - b
            max_dd_abs = max(max_dd_abs, dd)
            if peak > 0:
                max_dd_pct = max(max_dd_pct, dd / peak)

        rounds = self._rounds
        total_rounds = len(rounds)
        rw = sum(1 for r in rounds if r.outcome == "win")
        rl = sum(1 for r in rounds if r.outcome == "loss")
        rf = total_rounds - rw - rl
        max_consec_round = curr_r = 0
        for r in rounds:
            if r.outcome == "loss":
                curr_r += 1
                max_consec_round = max(max_consec_round, curr_r)
            else:
                curr_r = 0
        reasons: Dict[str, int] = {}
        for r in rounds:
            reasons[r.close_reason] = reasons.get(r.close_reason, 0) + 1

        payout = self.cfg.payout_pct / 100.0
        perf = PerformanceMetrics(
            initial_capital=self.cfg.initial_capital, final_balance=round(self.balance, 2),
            net_pnl=round(self.balance - self.cfg.initial_capital, 2),
            roi_pct=round((self.balance / self.cfg.initial_capital - 1) * 100, 4),
            total_trades=total, wins=wins, losses=losses, draws=draws,
            win_rate=round(wins / total, 4) if total else 0.0,
            decisive_win_rate=round(wins / (wins + losses), 4) if (wins + losses) else 0.0,
            breakeven_win_rate=round(1.0 / (1.0 + payout), 4),
            gross_profit=gross_profit, gross_loss=gross_loss, profit_factor=pf,
            expectancy_per_trade=round((self.balance - self.cfg.initial_capital) / total, 4) if total else 0.0,
            total_staked=round(sum(t.stake for t in trades), 2),
            max_consecutive_losses=max_consec,
            max_drawdown_abs=round(max_dd_abs, 2), max_drawdown_pct=round(max_dd_pct * 100, 4),
            peak_balance=round(max(self._equity), 2), min_balance=round(min(self._equity), 2),
        )
        funnel = SignalFunnel(**{
            **asdict(self._f),
            "ticks_processed": len(self._ticks),
            "filter_efficiency": round(self._f.signals_passed_filter / max(1, self._f.signals_generated), 4),
            "streak_inversion_flips": self.streak_inverter.total_flips,
        })
        data = self._data_summary or DataSummary(
            symbol=self.cfg.symbol, n_ticks=0, first_epoch=0, last_epoch=0,
            duplicates_removed=0, max_gap_seconds=0, gaps_over_5s=0)
        return BacktestReport(
            strategy=type(self.strategy).__name__,
            capital_mode="FIXED" if self.cfg.use_fixed_stake else "RECOVERY_MATRIX",
            stop_reason=self._stop_reason if not error else "NOT_STARTED",
            config=self.cfg.model_dump(), data=data, funnel=funnel, performance=perf,
            rounds=RoundMetrics(
                total_rounds=total_rounds, rounds_won=rw, rounds_lost=rl, rounds_flat=rf,
                round_win_rate=round(rw / total_rounds, 4) if total_rounds else 0.0,
                max_consecutive_round_losses=max_consec_round,
                avg_round_pnl=round(sum(r.net_pnl for r in rounds) / total_rounds, 4) if total_rounds else 0.0,
                close_reasons=reasons,
            ),
            round_details=rounds, trades=trades, open_trades_at_end=len(self._open_trades),
            final_inverted_signal=self._inverted_signal, error=error,
        )