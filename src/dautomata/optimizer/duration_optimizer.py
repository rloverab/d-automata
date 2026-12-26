"""
Optimizador Dinámico de Duración y Polaridad de Señal (Pydantic V2) - VERSIÓN CORREGIDA
Ejecuta backtests internos sobre el buffer de ticks usando scoring ponderado, 
simulación de spread e histéresis corregida.
"""

import logging
import asyncio
from typing import Any, Dict, List, Optional, Tuple

from derivpy import Tick
from pydantic import BaseModel, ConfigDict, Field

from dautomata.filters.base import Filter

logger = logging.getLogger(__name__)


class DurationReport(BaseModel):
    """Resultado de simulación para una combinación de duración y polaridad de señal."""
    model_config = ConfigDict(arbitrary_types_allowed=True)

    duration: int = Field(..., ge=1)
    inverted_signal: bool = False
    total_trades: int = Field(..., ge=0)
    wins: int = Field(..., ge=0)
    losses: int = Field(..., ge=0)
    win_rate: float = Field(..., ge=0.0, le=1.0)
    profit_factor: float = Field(..., ge=0.0)
    max_consecutive_losses: int = Field(..., ge=0)
    net_pnl: float = 0.0
    signals_generated: int = Field(default=0, ge=0)
    signals_passed_filter: int = Field(default=0, ge=0)
    score: float = Field(default=0.0, ge=0.0)


class OptimizationResult(BaseModel):
    """Resultado final de una corrida de optimización."""
    model_config = ConfigDict(arbitrary_types_allowed=True)

    duration: Optional[int] = None
    inverted_signal: Optional[bool] = None
    best_report: Optional[DurationReport] = None


class OptimizerWeights(BaseModel):
    """Pesos ponderados para el cálculo de score."""
    win_rate: float = Field(default=0.40, ge=0.0)
    profit_factor: float = Field(default=0.20, ge=0.0)
    consecutive_losses: float = Field(default=0.20, ge=0.0)
    sample_size: float = Field(default=0.15, ge=0.0)
    filter_efficiency: float = Field(default=0.05, ge=0.0)

    def normalized(self) -> Dict[str, float]:
        total = sum([self.win_rate, self.profit_factor, self.consecutive_losses, self.sample_size, self.filter_efficiency])
        if total <= 0:
            return {"win_rate": 0.40, "profit_factor": 0.20, "consecutive_losses": 0.20, "sample_size": 0.15, "filter_efficiency": 0.05}
        return {k: v / total for k, v in self.__dict__.items()}


class DurationOptimizer:
    """
    Optimizador corregido: elimina look-ahead bias, simula spread y 
    aplica penalizaciones estadísticas a muestras pequeñas.
    """

    def __init__(
        self,
        strategy: Any,
        filters: List[Filter],
        duration_range: range = range(1, 11),
        min_win_rate: float = 0.58,
        max_trades_per_round: int = 3,
        payout_pct: float = 90.0,
        min_sample_size: int = 15,
        hysteresis_margin: float = 0.10,
        evaluate_inversion: bool = False,
        max_buffer_size: int = 1200,
        spread_ticks: float = 1.0,  # NUEVO: Simula el costo de entrada/salida
        weights: Optional[OptimizerWeights] = None,
    ):
        self.strategy = strategy
        self.filters = filters
        self.duration_range = duration_range
        self.min_win_rate = min_win_rate
        self.max_trades_per_round = max(1, max_trades_per_round)
        self.payout_pct = payout_pct
        self.min_sample_size = min_sample_size
        self.hysteresis_margin = hysteresis_margin
        self.evaluate_inversion = evaluate_inversion
        self.max_buffer_size = max_buffer_size
        self.spread_ticks = spread_ticks
        self.weights = (weights or OptimizerWeights()).normalized()

        # Estado interno
        self.current_optimal_duration: Optional[int] = None
        self.current_optimal_inverted: Optional[bool] = None
        self.last_optimization_epoch: float = 0.0
        self.optimization_history: List[Dict[str, Any]] = []

    async def optimize(
        self,
        ticks_buffer: List[Tick],
        current_duration: int,
        current_inverted: bool = False,
    ) -> Optional[int]:
        """Retorna únicamente la duración seleccionada (compatibilidad con llamadas simples)."""
        decision = await self.optimize_with_inversion(
            ticks_buffer=ticks_buffer,
            current_duration=current_duration,
            current_inverted=current_inverted,
        )
        return decision.duration

    async def optimize_with_inversion(
        self,
        ticks_buffer: List[Tick],
        current_duration: int,
        current_inverted: bool = False,
    ) -> OptimizationResult:
        """Ejecuta backtests internos y selecciona la mejor opción mediante score + histéresis corregida."""
        if len(ticks_buffer) < 100:
            return OptimizationResult(duration=None, inverted_signal=None)

        # Delegamos el bucle pesado a un hilo para no bloquear el event loop de asyncio
        reports = await asyncio.to_thread(
            self._run_backtest_sync,
            ticks_buffer,
            current_duration,
            current_inverted
        )

        if not reports:
            return OptimizationResult(duration=None, inverted_signal=None)

        self._calculate_scores(reports)
        best_report = max(reports, key=lambda r: r.score)

        selected_duration, selected_inverted = self._apply_hysteresis(
            best_report=best_report,
            current_duration=current_duration,
            current_inverted=current_inverted,
            current_reports=reports # PASAMOS LA CORRIDA ACTUAL PARA COMPARACIÓN JUSTA
        )

        self.current_optimal_duration = selected_duration
        self.current_optimal_inverted = selected_inverted
        self.last_optimization_epoch = float(ticks_buffer[-1].epoch)

        self.optimization_history.append(
            {
                "timestamp": ticks_buffer[-1].epoch,
                "current_duration": current_duration,
                "current_inverted": current_inverted,
                "best_duration": best_report.duration,
                "best_inverted": best_report.inverted_signal,
                "selected_duration": selected_duration,
                "selected_inverted": selected_inverted,
                "best_score": best_report.score,
                "reports_summary": [
                    {
                        "duration": r.duration,
                        "inverted": r.inverted_signal,
                        "win_rate": r.win_rate,
                        "profit_factor": r.profit_factor,
                        "max_consecutive_losses": r.max_consecutive_losses,
                        "net_pnl": r.net_pnl,
                        "trades": r.total_trades,
                        "score": r.score,
                    }
                    for r in reports
                ],
            }
        )

        if len(self.optimization_history) > 100:
            self.optimization_history = self.optimization_history[-100:]

        return OptimizationResult(
            duration=selected_duration,
            inverted_signal=selected_inverted,
            best_report=best_report,
        )

    def _run_backtest_sync(
        self,
        ticks_buffer: List[Tick],
        current_duration: int,
        current_inverted: bool,
    ) -> List[DurationReport]:
        """Versión síncrona optimizada para ejecutar en asyncio.to_thread"""
        polarities = [False, True] if self.evaluate_inversion else [current_inverted]
        reports: List[DurationReport] = []
        
        # CORRECCIÓN 1: Eliminar look-ahead bias. 
        # Nos detenemos antes del final para garantizar que el trade de mayor duración pueda cerrar.
        max_dur = max(self.duration_range)
        limit_idx = len(ticks_buffer) - max_dur - 1
        
        if limit_idx <= 50:
            return reports

        payout_mult = self.payout_pct / 100.0

        for is_inv in polarities:
            for duration in self.duration_range:
                wins = 0
                losses = 0
                max_consec_losses = 0
                current_consec_losses = 0
                gross_profit = 0.0
                gross_loss = 0.0
                signals_generated = 0
                signals_passed_filter = 0

                active_exit_idx: Optional[int] = None

                for i in range(50, limit_idx):
                    if active_exit_idx is not None and i < active_exit_idx:
                        continue
                    if active_exit_idx is not None and i == active_exit_idx:
                        active_exit_idx = None

                    window_start = max(0, i + 1 - self.max_buffer_size)
                    buffer_slice = ticks_buffer[window_start : i + 1]

                    signal = self.strategy.get_signal(
                        data=buffer_slice,
                        duration=duration,
                        inverted_signal=is_inv,
                    )
                    if signal is None:
                        continue

                    signals_generated += 1

                    filtered_signal = signal
                    for flt in self.filters:
                        filtered_signal = flt(filtered_signal)
                        if filtered_signal is None:
                            break

                    if filtered_signal is None:
                        continue

                    signals_passed_filter += 1

                    entry_idx = i + 1
                    exit_idx = entry_idx + filtered_signal.duration
                    
                    # CORRECCIÓN 2: Simulación de Spread/Slippage
                    entry_price = ticks_buffer[entry_idx].quote
                    exit_price = ticks_buffer[exit_idx].quote
                    
                    if filtered_signal.direction == "CALL":
                        is_win = exit_price > (entry_price + self.spread_ticks)
                    else:
                        is_win = exit_price < (entry_price - self.spread_ticks)

                    if is_win:
                        wins += 1
                        gross_profit += payout_mult
                        current_consec_losses = 0
                    else:
                        losses += 1
                        gross_loss += 1.0
                        current_consec_losses += 1
                        max_consec_losses = max(max_consec_losses, current_consec_losses)

                    active_exit_idx = exit_idx

                total_trades = wins + losses
                
                # CORRECCIÓN 3: Rechazo temprano por tamaño de muestra insuficiente
                if total_trades < self.min_sample_size:
                    continue

                win_rate = wins / total_trades
                # CORRECCIÓN 4: Profit Factor realista (sin bonos de 10.0 por 0 pérdidas)
                raw_pf = (gross_profit / gross_loss) if gross_loss > 0 else (gross_profit * 2.0 if gross_profit > 0 else 0.0)
                capped_pf = min(raw_pf, 3.0) # Capar en 3.0 para evitar que 1 trade afortunado domine

                reports.append(DurationReport(
                    duration=duration,
                    inverted_signal=is_inv,
                    total_trades=total_trades,
                    wins=wins,
                    losses=losses,
                    win_rate=round(win_rate, 4),
                    profit_factor=round(capped_pf, 4),
                    max_consecutive_losses=max_consec_losses,
                    net_pnl=round(gross_profit - gross_loss, 4),
                    signals_generated=signals_generated,
                    signals_passed_filter=signals_passed_filter,
                ))

        return reports

    def _calculate_scores(self, reports: List[DurationReport]) -> None:
        """Calcula el score ponderado con penalización por baja significancia estadística."""
        if not reports:
            return

        max_pf = max((r.profit_factor for r in reports), default=1.0)
        max_trades = max((r.total_trades for r in reports), default=1)

        for report in reports:
            wr_score = min(report.win_rate / max(0.01, self.min_win_rate), 1.0)
            pf_score = min(report.profit_factor / max_pf, 1.0) if max_pf > 0 else 0.0
            cl_score = max(0.0, 1.0 - (report.max_consecutive_losses / (self.max_trades_per_round + 1)))
            ss_score = min(report.total_trades / max_trades, 1.0)
            fe_score = (report.signals_passed_filter / report.signals_generated) if report.signals_generated > 0 else 0.0

            weighted_score = (
                self.weights["win_rate"] * wr_score +
                self.weights["profit_factor"] * pf_score +
                self.weights["consecutive_losses"] * cl_score +
                self.weights["sample_size"] * ss_score +
                self.weights["filter_efficiency"] * fe_score
            )

            # CORRECCIÓN 5: Penalización severa si la muestra es apenas suficiente (evita overfitting de suerte)
            if report.total_trades < (self.min_sample_size * 2):
                weighted_score *= 0.5

            report.score = round(weighted_score, 4)

    def _apply_hysteresis(
        self,
        best_report: DurationReport,
        current_duration: int,
        current_inverted: bool,
        current_reports: List[DurationReport], # NUEVO: Para comparar contra el rendimiento actual en la misma ventana
    ) -> Tuple[int, bool]:
        """Evita cambios frecuentes si la mejora en score no supera el margen de histéresis."""
        if self.current_optimal_duration is None or not self.optimization_history:
            return best_report.duration, best_report.inverted_signal

        if best_report.duration == current_duration and best_report.inverted_signal == current_inverted:
            return current_duration, current_inverted

        # CORRECCIÓN 6: Buscar el score de la configuración ACTUAL en la corrida ACTUAL, no en el historial
        current_report = next(
            (r for r in current_reports if r.duration == current_duration and r.inverted_signal == current_inverted),
            None
        )

        if current_report is None:
            return best_report.duration, best_report.inverted_signal

        improvement = best_report.score - current_report.score
        
        if improvement > self.hysteresis_margin:
            logger.info(
                "📈 Cambio justificado: dur %s (inv=%s) → dur %s (inv=%s) (mejora de score: +%.3f)",
                current_duration, current_inverted, best_report.duration, best_report.inverted_signal, improvement
            )
            return best_report.duration, best_report.inverted_signal

        logger.debug(
            "📊 Manteniendo configuración: dur %s (inv=%s), mejora: +%.3f <= %.3f",
            current_duration, current_inverted, improvement, self.hysteresis_margin
        )
        return current_duration, current_inverted

    def get_recommendation_summary(self) -> Dict[str, Any]:
        """Retorna un resumen estructurado de la última optimización."""
        if not self.optimization_history:
            return {"status": "no_data"}

        last = self.optimization_history[-1]
        return {
            "timestamp": last["timestamp"],
            "current_duration": last["current_duration"],
            "current_inverted": last["current_inverted"],
            "recommended_duration": last["selected_duration"],
            "recommended_inverted": last["selected_inverted"],
            "best_score": last["best_score"],
            "top_3_candidates": sorted(
                last["reports_summary"],
                key=lambda x: x["score"],
                reverse=True,
            )[:3],
        }