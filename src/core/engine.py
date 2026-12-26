"""
Motor de Trading Optimizado
Arquitectura: Producer-Consumer con manejo robusto de errores y reconexión unificada
"""

import asyncio
from collections import deque
import contextlib
from datetime import UTC, datetime
import logging
import math
from typing import Optional
from uuid import uuid4

from derivpy import MarketDataClient, OpenContract, Tick, TradingClient, Balance
from derivpy.exceptions import DerivAPIError, DerivConnectionError
from derivpy.reconnection import ReconnectionConfig, ReconnectionEvent, ReconnectionMode
from websockets import ConnectionClosedError, ConnectionClosedOK

from config.config import settings
from config.strategies_config import load_strategy
from config.engine_config import RiskConfig, load_risk_config
from core.models import Signal
from db.manager import create_manager_from_settings
from db.models import RoundRecord, TradeRecord
from db.round_store import RoundStore
from db.trade_store import TradeStore
from inverter.loss_streak_inverter import LossStreakInverter
from optimizer.duration_optimizer import DurationOptimizer, OptimizerWeights
from risk.recovery_matrix_calculator import RecoveryMatrixCalculator, TradeResult
from strategies.base import Strategy
from strategies.shannon_entropy_strategy import ShannonEntropyConfig, ShannonEntropyStrategy

logger = logging.getLogger(__name__)


class TradingEngine:
    def __init__(
        self,
        account_id: str,
        symbol: str,
        mode: ReconnectionMode,
        persist_rounds: bool = False,
        strategy: Strategy | None = None,      # inyección directa (tests/unit)
        strategy_name: str = "shannon_entropy",
        profile: str = "live",
        risk: RiskConfig | None = None,
    ):
        md_config = ReconnectionConfig(
            mode=mode,
            max_delay=120.0,
            force_history_reload_after=3,
            zombie_timeout=180.0,
            health_check_interval=30.0,
            session_max_age=3300.0,   # ← nuevo: rotar a los 55 min
            rotation_jitter=60.0,     # ← nuevo: desincroniza MD y Trading
        )

        trading_config = ReconnectionConfig(
            mode=mode,
            max_delay=120.0,
            force_history_reload_after=3,
            zombie_timeout=300.0,
            health_check_interval=30.0,
            session_max_age=3300.0,   # ← nuevo
            rotation_jitter=60.0,     # ← nuevo
        )

        self._is_running = False
        self._shutdown_event = asyncio.Event()
        self._stopped: bool = False
        self._limits_check_pending: bool = False
        self._market_data_client = MarketDataClient(reconnection_config=md_config)
        self._trading_client = TradingClient(
            app_id=settings.DERIV_APP_ID,
            token=settings.DERIV_TOKEN,
            account_id=account_id,
            reconnection_config=trading_config,
        )
        self.symbol = symbol

        # Persistencia en CouchDB: priorizamos trades; persist_rounds=False inicia rondas limpias en memoria
        self._db_manager = create_manager_from_settings(settings)
        self.persist_rounds = persist_rounds
        self.round_store = RoundStore(db_name=settings.DB_NAME, manager=self._db_manager)
        self.trade_store = TradeStore(db_name=settings.DB_NAME, manager=self._db_manager)
        self._current_round: Optional[RoundRecord] = None
        self._memory_round_id: Optional[str] = None
        self._db_lock = asyncio.Lock()

        # Modo de reconexión global
        self._reconnection_mode = mode
        self._last_user_alert: float = 0.0
        self._alert_cooldown: float = 300.0

        # Health Monitor y control de fallos
        self._last_tick_received: float = 0.0
        self._connection_failures: int = 0
        self._last_failure_time: Optional[datetime] = None

        # Buffer de ticks (producer)
        self.ticks_buffer = deque(maxlen=3600)
        self.tick_queue = asyncio.Queue(maxsize=100)

        # Estrategia y filtros
        self.strategy = strategy if strategy is not None else load_strategy(strategy_name, profile=profile)
        self.filters = []
        self.duration = self.strategy.config.default_duration
        
        # Capital/riesgo desde fuente única (config/engine.yaml + perfil)
        risk = risk if risk is not None else load_risk_config(profile=profile)

        # Gestión de capital (fuente única: RiskConfig)
        self.payout_pct = risk.payout_pct
        self.max_trades = risk.max_trades
        self.target_wins = risk.target_wins
        self.min_bet = risk.min_bet
        self.trade_results = deque(maxlen=self.max_trades)
        self.initial_capital = risk.initial_capital
        self.round_allocation = risk.round_allocation
        self.remaining_capital: float = 0.0
        self.take_profit = risk.take_profit
        self.stop_loss = risk.stop_loss
        self.use_trailing_global_limits = risk.use_trailing_global_limits
        self.trailing_global_step = risk.trailing_global_step

        self.use_early_exit = risk.use_early_exit
        self.early_exit_threshold = risk.early_exit_threshold
        self.use_trailing_stop = risk.use_trailing_stop
        self.trailing_stop_pct = risk.trailing_stop_pct
        self.round_target_profit: float = 0.0

        self.recovery_calculator = RecoveryMatrixCalculator(
            payout_pct=self.payout_pct,
            max_trades=self.max_trades,
            target_wins=self.target_wins,
            min_bet=self.min_bet,
            use_early_exit=self.use_early_exit,
            early_exit_threshold=self.early_exit_threshold,
            use_trailing_stop=self.use_trailing_stop,
            trailing_stop_pct=self.trailing_stop_pct,
        )

        # Estado
        self.last_update: Optional[Tick] = None
        self._active_trades: set[asyncio.Task] = set()
        self._max_concurrent_trades = risk.max_concurrent_trades
        self._concurrency_warning_logged = False

        self.initial_round_capital: float = 0.0
        self.max_round_pnl: float = 0.0

        # Cooldown por losses consecutivos
        self._use_cooldown = risk.use_cooldown
        self._consecutive_losses = 0
        self._cooldown_threshold = risk.cooldown_threshold
        self._cooldown_omissions = risk.cooldown_omissions
        self._in_cooldown = False
        self._cooldown_signals_omitted = 0
        self._cooldown_until_epoch: Optional[float] = None
        self._seconds_per_tick = 0.0

        # Optimizador de duración y polaridad de señal
        self._optimizer_enabled = False
        self._optimizer_invert_enabled = False
        self._optimizer_interval_seconds = 60
        self._optimizer_task: Optional[asyncio.Task] = None
        self._last_optimizer_run: float = 0

        self.duration_optimizer = DurationOptimizer(
            strategy=self.strategy,
            filters=self.filters,
            duration_range=range(3, 8),       # Reducido: 1-2 ticks es puro ruido/spread en V10/V100
            min_win_rate=0.58,                # Breakeven realista con payout del 90% + spread
            max_trades_per_round=self.max_trades,
            payout_pct=self.payout_pct,
            min_sample_size=15,               # Mínimo estadístico viable
            hysteresis_margin=0.05,           # Exige un 15% de mejora real para cambiar
            evaluate_inversion=True, # OG: False,         # Mantener False para evitar duplicar carga computacional
            max_buffer_size=1200,             # ~20 minutos de datos, suficiente para detectar régimen
            spread_ticks=0.0,                 # Simula el costo de entrada/salida de Deriv
            weights=OptimizerWeights(
                win_rate=0.45, 
                profit_factor=0.30, 
                consecutive_losses=0.15, 
                sample_size=0.08, 
                filter_efficiency=0.0
            )
        )

        self._invert_signal = risk.invert_signal
        self._inverted_signal = risk.inverted_signal

        # Inversión opcional tras racha de N pérdidas consecutivas
        self._use_streak_inversion = risk.use_streak_inversion
        self._streak_inversion_threshold = risk.streak_inversion_threshold
        self._streak_inversion_reset_on_flip = risk.streak_inversion_reset_on_flip
        self.streak_inverter = LossStreakInverter(
            enabled=self._use_streak_inversion,
            loss_threshold=self._streak_inversion_threshold,
            reset_on_flip=self._streak_inversion_reset_on_flip,
        )

        self.session_start_balance: float = 0.0

    async def start(self) -> None:
        """Inicia el motor con arquitectura producer-consumer."""
        self._is_running = True
        self._shutdown_event.clear()
        logger.info("🚀 Iniciando TradingEngine para: %s (persist_rounds=%s)", self.symbol, self.persist_rounds)

        async def handle_connection_event(
            client_name: str,
            event: ReconnectionEvent,
            failure_count: int,
        ) -> bool:
            """Manejador centralizado de eventos de conexión."""
            try:
                if event == ReconnectionEvent.REQUIRES_HISTORY_RELOAD:
                    logger.info("🔄 %s: Recarga de histórico requerida", client_name)
                    if client_name == "MarketDataClient":
                        await self._load_initial_ticks()
                        self._last_tick_received = asyncio.get_running_loop().time()
                    return True

                elif event == ReconnectionEvent.HEALTH_CHECK_PASSED:
                    logger.info("✅ %s: Recuperación completa", client_name)
                    if client_name == "MarketDataClient":
                        self._last_tick_received = asyncio.get_running_loop().time()
                    return True

                elif event == ReconnectionEvent.FATAL_FAILURE:
                    if self._reconnection_mode == ReconnectionMode.INFINITE_RETRY:
                        current_time = asyncio.get_running_loop().time()
                        if current_time - self._last_user_alert > self._alert_cooldown:
                            logger.critical(
                                "🚨 ALERTA: %s fallo #%d. Modo supervivencia activo.",
                                client_name,
                                failure_count,
                            )
                            self._last_user_alert = current_time

                        if failure_count > 0 and failure_count % 10 == 0:
                            await self._emergency_cleanup()

                        return True
                    else:
                        logger.critical(
                            "💀 %s fallo fatal #%d. Deteniendo motor.",
                            client_name,
                            failure_count,
                        )
                        asyncio.create_task(self.stop())
                        return False

                return True

            except Exception as exc:
                logger.error("❌ Error en manejador de eventos: %s", exc, exc_info=True)
                return event != ReconnectionEvent.FATAL_FAILURE

        self._market_data_client.set_event_callback(handle_connection_event, timeout=15.0)
        self._trading_client.set_event_callback(handle_connection_event, timeout=15.0)

        await self._market_data_client.connect()
        await self._trading_client.connect()

        if not await self._prepare_startup_round():
            logger.critical("❌ No se pudo preparar el capital inicial. Deteniendo motor.")
            self._is_running = False
            await self.stop()
            return

        await self._load_initial_ticks()
        if self.ticks_buffer:
            self.last_update = self.ticks_buffer[-1]
        self._last_tick_received = asyncio.get_running_loop().time()

        try:
            producer_task = asyncio.create_task(self._tick_producer(), name="engine-producer")
            consumer_task = asyncio.create_task(self._signal_consumer(), name="engine-consumer")
            health_monitor_task = asyncio.create_task(self._health_monitor(), name="engine-health")
            connection_health_task = asyncio.create_task(
                self._connection_health_check(), name="engine-conn-health"
            )

            tasks = [
                producer_task,
                consumer_task,
                health_monitor_task,
                connection_health_task,
            ]

            if self._optimizer_enabled:
                self.duration_optimizer.evaluate_inversion = self._optimizer_invert_enabled
                self._optimizer_task = asyncio.create_task(
                    self._duration_optimizer_loop(), name="engine-optimizer"
                )
                tasks.append(self._optimizer_task)

            _, pending = await asyncio.wait(
                tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )

            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        except asyncio.CancelledError:
            logger.info("⏹️ Motor cancelado")
        except Exception as e:
            logger.error("❌ Error crítico en el motor: %s", e, exc_info=True)
        finally:
            await self.stop()

    async def _prepare_startup_round(self) -> bool:
        """Prepara el estado en memoria desde cero al iniciar; si persist_rounds=True, cierra huérfanas."""
        if self.persist_rounds:
            try:
                closed_orphans = await asyncio.to_thread(
                    self.round_store.close_all_active_rounds, "ORPHAN_ON_STARTUP"
                )
                if closed_orphans > 0:
                    logger.warning("🧹 Cerradas %d rondas activas previas al iniciar", closed_orphans)
            except Exception as exc:
                logger.error("❌ Error limpiando rondas huérfanas al iniciar: %s", exc)

        balance_resp = await self._trading_client.get_balance()
        current_total_balance = float(balance_resp.balance)

        if self.session_start_balance == 0.0:
            self.session_start_balance = current_total_balance

        if self.stop_loss is not None and current_total_balance <= self.stop_loss:
            logger.critical("🛑 STOP LOSS GLOBAL ALCANZADO. Balance: %s", current_total_balance)
            self._is_running = False
            return False

        if self.take_profit is not None and current_total_balance >= self.take_profit:
            logger.info("🎯 TAKE PROFIT GLOBAL ALCANZADO. Balance: %s", current_total_balance)
            self._is_running = False
            return False

        if current_total_balance < self.min_bet:
            logger.critical(
                "💀 BALANCE CRÍTICO. Insuficiente para el trade mínimo (%s < 0.35)",
                current_total_balance,
            )
            self._is_running = False
            return False

        self.initial_round_capital = min(self.round_allocation, current_total_balance)
        self.remaining_capital = self.initial_round_capital
        self.trade_results.clear()
        self.max_round_pnl = 0.0
        self.round_target_profit = self.recovery_calculator.get_round_target_profit(
            initial_round_capital=self.initial_round_capital
        )
        self._current_round = None
        self._memory_round_id = None
        return True

    async def _tick_producer(self) -> None:
        """
        Producer: Recibe ticks del WebSocket y los encola para procesamiento.
        Mantiene el bucle vivo si ocurre una caída transitoria del stream.
        """
        while self._is_running and not self._shutdown_event.is_set():
            try:
                if not self._market_data_client.is_connection_stable:
                    await self._market_data_client.wait_until_stable(timeout=5.0)
                    continue

                async for tick in self._market_data_client.stream_ticks(self.symbol):
                    if not self._is_running or self._shutdown_event.is_set():
                        return

                    if not self._market_data_client.is_connection_stable:
                        await asyncio.sleep(0.2)
                        continue

                    self._last_tick_received = asyncio.get_running_loop().time()

                    if self.ticks_buffer:
                        last_tick = self.ticks_buffer[-1]
                        if tick.epoch - last_tick.epoch > 5:
                            logger.warning("⚠️ Gap detectado en stream, recargando histórico")
                            await self._load_initial_ticks()
                        else:
                            self.ticks_buffer.append(tick)
                            self.last_update = tick
                    else:
                        self.ticks_buffer.append(tick)
                        self.last_update = tick

                    try:
                        self.tick_queue.put_nowait(tick)
                    except asyncio.QueueFull:
                        logger.debug("⚠️ Cola de ticks llena, descartando tick antiguo")
                        try:
                            self.tick_queue.get_nowait()
                            self.tick_queue.put_nowait(tick)
                        except asyncio.QueueEmpty:
                            pass

                if self._is_running and not self._shutdown_event.is_set():
                    logger.warning("🔄 Stream de ticks finalizado, esperando reconexión para reabrir...")
                    await asyncio.sleep(1.0)

            except DerivConnectionError as e:
                logger.warning("🔌 Desconexión en stream de market data: %s", e)
                await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                logger.info("⏹️ Producer cancelado")
                raise
            except Exception as e:
                logger.error("❌ Error en producer: %s", e, exc_info=True)
                await asyncio.sleep(2.0)

    async def _health_monitor(self) -> None:
        """Watchdog que previene estados zombies forzando reconexión real si el stream se congela."""
        zombie_timeout = self._market_data_client._reconnection_config.zombie_timeout
        check_interval = self._market_data_client._reconnection_config.health_check_interval

        logger.debug(
            "🏥 Health Monitor | Modo: %s | Zombie timeout: %ss",
            self._reconnection_mode.name,
            zombie_timeout,
        )

        await asyncio.sleep(15)
        self._last_tick_received = asyncio.get_running_loop().time()

        while self._is_running and not self._shutdown_event.is_set():
            try:
                await asyncio.sleep(check_interval)

                if not self._is_running or self._shutdown_event.is_set():
                    break

                current_time = asyncio.get_running_loop().time()
                time_since_last_tick = current_time - self._last_tick_received

                if not self._market_data_client.is_connection_stable:
                    logger.debug("🏥 Esperando reconexión del MarketDataClient...")
                    continue

                if time_since_last_tick > zombie_timeout:
                    if self._reconnection_mode == ReconnectionMode.INFINITE_RETRY:
                        logger.warning(
                            "⚠️ Sin ticks por %.0fs (conexión zombie). Forzando reconexión...",
                            time_since_last_tick,
                        )
                        await self._market_data_client.force_reconnect(
                            reason=f"Sin ticks durante {time_since_last_tick:.0f}s"
                        )
                        await self._market_data_client.wait_until_stable(timeout=30.0)
                        await self._emergency_cleanup()
                        self._last_tick_received = asyncio.get_running_loop().time()
                    else:
                        logger.critical(
                            "💀 Health Monitor: Sin ticks por %.0fs. Deteniendo motor.",
                            time_since_last_tick,
                        )
                        await self.stop()
                        break

            except asyncio.CancelledError:
                logger.info("⏹️ Health Monitor cancelado")
                break
            except Exception as e:
                logger.error("Error en Health Monitor: %s", e, exc_info=True)

    async def _emergency_cleanup(self) -> None:
        """Limpieza profunda periódica para prevenir memory leaks."""
        try:
            self.ticks_buffer.clear()
            self._last_tick_received = asyncio.get_running_loop().time()

            for task in list(self._active_trades):
                if task.done():
                    self._active_trades.discard(task)

            if self._trading_client.is_connection_stable:
                try:
                    portfolio = await self._trading_client.get_portfolio()
                    if portfolio:
                        logger.warning(
                            "⚠️ %d contratos abiertos detectados durante limpieza de emergencia",
                            len(portfolio),
                        )
                except Exception as e:
                    logger.error("Error verificando portfolio: %s", e)

            if self._market_data_client.is_connection_stable:
                await self._load_initial_ticks()
            logger.debug("✅ Limpieza profunda completada")

        except Exception as e:
            logger.error("❌ Error en limpieza de emergencia: %s", e, exc_info=True)

    def _cleanup_trade_task(self, task: asyncio.Task) -> None:
        """Elimina la tarea del conjunto de activos cuando termina."""
        self._active_trades.discard(task)
        if not task.cancelled() and task.exception():
            logger.error("❌ Trade terminado con error no manejado: %s", task.exception())


    async def _check_global_limits(self, balance: float, context: str) -> bool:
            """Fuente única de SL/TP globales. True => motor detenido por límite.
            
            `context` es solo para el log (p.ej. "post-trade", "startup", "new-round").
            Idempotente: si ya se disparó un halt previo, no hace nada adicional.
            """
            if self._stopped:
                return True

            # --- TRAILING GLOBAL LIMITS ---
            if (self.use_trailing_global_limits 
                and self.take_profit is not None 
                and balance >= self.take_profit):
                
                step = self.trailing_global_step or self.round_allocation
                old_sl = self.stop_loss
                old_tp = self.take_profit
                
                # Actualizar límites (RiskConfig es frozen, usamos object.__setattr__)
                new_sl = (old_sl + step) if old_sl is not None else None
                new_tp = old_tp + step
                
                object.__setattr__(self, "stop_loss", new_sl)
                object.__setattr__(self, "take_profit", new_tp)
                
                logger.info(
                    "📈 TRAILING GLOBAL LIMITS (%s): Balance %.2f >= TP %.2f. "
                    "Nuevos límites: SL=%.2f → %.2f | TP=%.2f → %.2f (step=%.2f)",
                    context, balance, old_tp, old_sl, new_sl, old_tp, new_tp, step
                )
                # NOTA: NO retornamos True aquí. El balance superó el TP antiguo,
                # pero ahora hay un nuevo TP más alto. Continuamos operando.
            
            
            if self.take_profit is not None and balance >= self.take_profit:
                logger.info("🎯 TAKE PROFIT GLOBAL (%s). Balance: %.2f", context, balance)
                await self._halt("GLOBAL_TAKE_PROFIT")
                return True

            if self.stop_loss is not None and balance <= self.stop_loss:
                logger.critical("🛑 STOP LOSS GLOBAL (%s). Balance: %.2f", context, balance)
                await self._halt("GLOBAL_STOP_LOSS")
                return True

            if balance < self.min_bet:
                logger.critical("💀 BALANCE CRÍTICO (%s): %.2f < %.2f", context, balance, self.min_bet)
                await self._halt("GLOBAL_MIN_BALANCE")
                return True

            return False
    

    async def _halt(self, reason: str) -> None:
        """Detiene el motor de forma dirigida por eventos.
        
        Setea las flags de parada y dispara `stop()` como tarea aparte.
        No hace `await self.stop()` para no bloquear la tarea actual (que puede
        estar dentro de un `finally` de _execute_trade_inner).
        
        Idempotente: si ya estaba detenido, es un no-op.
        """
        if self._stopped:
            return

        # 1) Marcar parada cooperativa inmediatamente (el consumer lo ve en el próximo loop).
        self._is_running = False
        self._shutdown_event.set()

        logger.warning("⛔ Halt solicitado: %s. Iniciando limpieza...", reason)

        # 2) Disparar stop() como tarea aparte. `_stopped` evita que se ejecute dos veces
        # si varios callers llaman _halt() concurrentemente.
        asyncio.create_task(self.stop(), name=f"halt-{reason}")


    async def _signal_consumer(self) -> None:
        """Consumer que maneja cooldown como omisión de señales individuales."""
        ticks_processed = 0
        signals_attempted = 0
        signals_generated = 0
        signals_passed_filter = 0
        signals_executed = 0
        signals_omitted = 0

        last_log_time = asyncio.get_running_loop().time()

        while self._is_running and not self._shutdown_event.is_set():
            try:
                try:
                    _ = await asyncio.wait_for(self.tick_queue.get(), timeout=1.0)
                    self.tick_queue.task_done()
                except asyncio.TimeoutError:
                    continue

                if self._shutdown_event.is_set():
                    break

                if (
                    not self._market_data_client.is_connection_stable
                    or not self._trading_client.is_connection_stable
                ):
                    logger.debug("⏸️ Motor pausado: Esperando estabilización de WebSockets...")
                    await asyncio.sleep(1.0)
                    continue

                ticks_processed += 1

                current_time = asyncio.get_running_loop().time()
                if current_time - last_log_time > 60.0:
                    logger.debug(
                        "📊 Métricas (60s): ticks=%d | int=%d | gen=%d | filt=%d | omit=%d | exec=%d | cola=%d | tasks=%d",
                        ticks_processed,
                        signals_attempted,
                        signals_generated,
                        signals_passed_filter,
                        signals_omitted,
                        signals_executed,
                        self.tick_queue.qsize(),
                        len(self._active_trades),
                    )
                    ticks_processed = signals_attempted = signals_generated = 0
                    signals_passed_filter = signals_executed = signals_omitted = 0
                    last_log_time = current_time

                if self._limits_check_pending:
                    balance = await self._get_balance_with_retry(attempts=1)
                    if balance is not None:
                        self._limits_check_pending = False
                        if await self._check_global_limits(balance, context="pending-recheck"):
                            break

                if not await self._ensure_active_round():
                    continue

                if not self._can_execute_trade():
                    continue

                signals_attempted += 1

                if self.duration == 0:
                    continue

                signal = self.strategy.get_signal(
                    data=list(self.ticks_buffer),
                    duration=self.duration,
                    inverted_signal=self._inverted_signal,
                )

                if signal is None:
                    continue

                signals_generated += 1

                for flt in self.filters:
                    signal = flt(signal)
                    if signal is None:
                        break

                if signal is None:
                    continue

                signals_passed_filter += 1

                if self._in_cooldown:
                    signals_omitted += 1

                    cooldown_task = asyncio.create_task(
                        self._execute_cooldown_for_signal(signal, self._seconds_per_tick)
                    )
                    cooldown_task.add_done_callback(self._cleanup_trade_task)
                    self._active_trades.add(cooldown_task)

                    logger.info(
                        "⏸️ Cooldown: Omitiendo señal %s (%d/%d) - Duración: %s ticks",
                        signal.direction,
                        self._cooldown_signals_omitted + 1,
                        self._cooldown_omissions,
                        signal.duration,
                    )
                    continue

                if not self._has_active_round_state():
                    if not await self._initialize_new_round():
                        continue

                bet = self.recovery_calculator.calculate_next_bet(
                    history=list(self.trade_results),
                    current_round_capital=self.remaining_capital,
                )

                if bet["status"] != "ACTIVE":
                    continue

                trade_task = asyncio.create_task(self._execute_trade(signal, bet))
                trade_task.add_done_callback(self._cleanup_trade_task)
                self._active_trades.add(trade_task)
                signals_executed += 1

            except asyncio.CancelledError:
                logger.info("⏹️ Consumer cancelado")
                break
            except Exception as e:
                logger.error("❌ Error en consumer: %s", e, exc_info=True)
                await asyncio.sleep(1.0)

    def _has_active_round_state(self) -> bool:
        if self.persist_rounds:
            return self._current_round is not None
        return self._memory_round_id is not None

    async def _execute_cooldown_for_signal(
        self, signal: Signal, seconds_per_tick: float = 1.0
    ) -> None:
        """Ejecuta un período de cooldown para una señal específica."""
        try:
            cooldown_seconds = signal.duration * seconds_per_tick
            logger.debug(
                "⏸️ Cooldown virtual: Esperando %.0fs (señal de %s ticks)",
                cooldown_seconds,
                signal.duration,
            )
            await asyncio.sleep(cooldown_seconds)

            self._cooldown_signals_omitted += 1
            if self._cooldown_signals_omitted >= self._cooldown_omissions:
                logger.info(
                    "✅ Cooldown finalizado: %d señales omitidas. Reanudando operaciones.",
                    self._cooldown_omissions,
                )
                self._in_cooldown = False
                self._cooldown_signals_omitted = 0
                self._consecutive_losses = 0

        except asyncio.CancelledError:
            logger.debug("⏹️ Cooldown virtual cancelado")
        except Exception as e:
            logger.error("❌ Error durante cooldown virtual: %s", e, exc_info=True)

    def _can_execute_trade(self) -> bool:
        """Valida si se puede ejecutar un trade en este momento."""
        if not self._is_running or self._shutdown_event.is_set():
            return False
        
        if not self._trading_client.is_connection_stable:
            logger.warning("⚠️ Cliente desconectado, omitiendo trade")
            return False

        if self.remaining_capital < self.min_bet:
            logger.warning(
                "⚠️ Capital de ronda insuficiente: %.2f < %s",
                self.remaining_capital,
                self.min_bet,
            )
            return False

        active_count = len(self._active_trades)
        if active_count >= self._max_concurrent_trades:
            if not self._concurrency_warning_logged:
                logger.debug(
                    "⚠️ Límite de concurrencia alcanzado: %d/%d trades activos",
                    active_count,
                    self._max_concurrent_trades,
                )
                self._concurrency_warning_logged = True
            return False

        self._concurrency_warning_logged = False
        return True

    async def _execute_trade(self, signal: Signal, bet) -> None:
        """Wrapper: marca el cliente como ocupado para que la rotación espere al trade."""
        async with self._trading_client.trading_section():
            await self._execute_trade_inner(signal, bet)

    async def _execute_trade_inner(self, signal: Signal, bet) -> None:
        """Ejecuta un trade delegando la reconexión al gestor único de TradingClient.
        
        Contrato: tras cualquier salida (normal, return temprano, excepción capturada),
        el `finally` evalúa SL/TP globales SIEMPRE que el trade haya liquidado con éxito
        (self.settled = True). Esto garantiza que un SL/TP alcanzado detenga el motor
        incluso en rutas de early-exit, trailing-stop o microcortes de red.
        """
        settled = False  # True solo si se contabilizó el resultado del contrato
        try:
            logger.info(
                "💼 Ejecutando trade: %s @ %s | Invertida: %s",
                signal.direction,
                bet["next_bet"],
                "si" if self._inverted_signal else "no",
            )

            if not await self._ensure_trading_connection(timeout=15.0):
                logger.error("🔌 No se pudo establecer conexión de trading, abortando trade")
                return

            stake_amount = float(round(bet["next_bet"], 2))

            try:
                br = await self._trading_client.trade(
                    contract_type=signal.direction,
                    underlying_symbol=self.symbol,
                    amount=stake_amount,
                    duration=signal.duration,
                    duration_unit=signal.duration_unit,
                )
            except (ConnectionClosedOK, ConnectionClosedError, DerivConnectionError) as e:
                logger.warning("🔌 Conexión interrumpida durante trade: %s", e)
                if not await self._ensure_trading_connection(timeout=20.0):
                    logger.error("❌ No se pudo restablecer conexión, abortando trade")
                    return
                try:
                    br = await self._trading_client.trade(
                        contract_type=signal.direction,
                        underlying_symbol=self.symbol,
                        amount=stake_amount,
                        duration=signal.duration,
                        duration_unit=signal.duration_unit,
                    )
                except Exception as retry_error:
                    logger.error("❌ Error en reintento de trade: %s", retry_error)
                    return

            max_wait = signal.duration * 2 + 30
            try:
                async with asyncio.timeout(max_wait):
                    async for c in self._trading_client.watch_contract(
                        br.contract_id, stop_when_closed=False
                    ):
                        if c.is_expired and c.status != "open":
                            break
            except asyncio.TimeoutError:
                logger.error("⏱️ Timeout esperando expiración del contrato %s", br.contract_id)
            except DerivConnectionError as e:
                logger.warning("🔌 Conexión perdida durante watch_contract: %s", e)
                await self._ensure_trading_connection(timeout=20.0)

            contract: OpenContract | None = None
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    await self._ensure_trading_connection(timeout=15.0)
                    contract = await self._trading_client.get_contract(br.contract_id)
                    if contract.status != "open":
                        break
                    await asyncio.sleep(2.0)
                except DerivConnectionError:
                    if attempt < max_retries - 1:
                        logger.warning("🔄 Retry %d/%d para obtener contrato %s",
                                    attempt + 1, max_retries, br.contract_id)
                        await asyncio.sleep(2.0)
                    else:
                        logger.error("❌ No se pudo obtener resultado del contrato %s", br.contract_id)
                        return

            if contract is None:
                logger.error("❌ Contrato %s sin resultado definitivo", br.contract_id)
                return

            # --- A partir de aquí, el trade ESTÁ liquidado. ---
            profit = float(getattr(contract, "profit", 0.0) or 0.0)
            if profit > 0:
                result: TradeResult = "win"
            elif profit < 0:
                result = "loss"
            else:
                result = "draw"

            self.trade_results.append(result)
            self.remaining_capital += profit
            settled = True  # ← marca crítica para el finally

            if not self._optimizer_invert_enabled:
                self._inverted_signal = self.streak_inverter.record_outcome(
                    outcome=result, current_inverted=self._inverted_signal
                )

            should_activate_cooldown = False
            if self._use_cooldown:
                if result == "loss":
                    self._consecutive_losses += 1
                    logger.info("📉 Loss consecutivo #%d", self._consecutive_losses)
                    if self._consecutive_losses >= self._cooldown_threshold:
                        logger.warning("⚠️ %d losses consecutivos detectados. Activando cooldown de %d señales.",
                                    self._consecutive_losses, self._cooldown_omissions)
                        should_activate_cooldown = True
                else:
                    if self._consecutive_losses > 0:
                        logger.debug("✅ Win detectado. Reseteando contador de losses consecutivos.")
                    self._consecutive_losses = 0

            current_pnl = self.remaining_capital - self.initial_round_capital
            if current_pnl > self.max_round_pnl:
                self.max_round_pnl = current_pnl

            await self._save_trade_to_db(
                contract=contract, signal=signal, stake=stake_amount,
                profit=profit, result=result, current_pnl=current_pnl,
            )

            logger.info("✅ Trade completado: %s | Profit: %.2f | Capital restante: %.2f",
                        result, profit, self.remaining_capital)

            # Early-exit / trailing siguen aquí, pero el finally garantiza que
            # SL/TP globales se evalúan incluso si estas ramas hacen `return`.
            if self.use_early_exit and self.recovery_calculator.should_close_round_early(
                current_pnl, self.round_target_profit
            ):
                logger.info("🎯 Early Exit activado: PnL $%.2f >= %.0f%% del target",
                            current_pnl, self.early_exit_threshold * 100)
                await self._finalize_round("EARLY_EXIT_PROFIT_THRESHOLD")
                await self._initialize_new_round()
                return

            if self.recovery_calculator.should_activate_trailing_stop(current_pnl, self.max_round_pnl):
                logger.warning("📉 Trailing Stop Activado: PnL cayó de $%.2f a $%.2f",
                            self.max_round_pnl, current_pnl)
                await self._finalize_round("TRAILING_STOP_ACTIVATED")
                await self._initialize_new_round()
                return

            await self._evaluate_round_completion()

            if should_activate_cooldown:
                self._in_cooldown = True
                self._cooldown_signals_omitted = 0
                logger.info("⏸️ Cooldown activado: Próximas %d señales serán omitidas",
                            self._cooldown_omissions)

        except DerivConnectionError as e:
            logger.error("🔌 Error de conexión durante trade: %s", e)
        except DerivAPIError as e:
            logger.error("❌ Error de API durante trade: %s", e)
        except Exception as e:
            logger.error("❌ Error inesperado en trade: %s", e, exc_info=True)
        finally:
            # Evaluación post-trade de límites globales: SIEMPRE, pero solo si hubo liquidación real.
            # Envuelto en try/except para que un fallo aquí NO enmascare la excepción original del try.
            if settled:
                try:
                    await self._post_trade_limit_check()
                except Exception as exc:
                    logger.error("❌ Fallo en chequeo post-trade de límites: %s", exc, exc_info=True)


    async def _post_trade_limit_check(self) -> None:
        """Chequeo post-liquidación a prueba de microcortes.
        
        Intenta leer el balance con un reintento. Si no puede, marca la parada como
        pendiente para que se reevalúe en el próximo tick (evita dejar el chequeo
        supeditado a la aparición de una nueva señal).
        """
        balance_resp = await self._get_balance_with_retry(attempts=2, backoff=1.0)
        if balance_resp is None:
            self._limits_check_pending = True
            logger.warning(
                "⚠️ Balance no disponible post-trade; chequeo de SL/TP pendiente hasta el próximo tick"
            )
            return

        # Si se alcanza el límite, _halt es idempotente y dispara stop() en background.
        await self._check_global_limits(float(balance_resp.balance), context="post-trade")

        # Reevaluación de cheques pendientes (de microcortes anteriores).
        if self._limits_check_pending and balance_resp is not None:
            self._limits_check_pending = False
            

    async def _get_balance_with_retry(
        self, attempts: int = 2, backoff: float = 1.0
    ) -> Balance | None:
        """Lee el balance del broker con reintento y re-conexión si hace falta.
        
        Devuelve None si todos los intentos fallan (el caller decide cómo proceder).
        """
        for i in range(attempts):
            try:
                if not self._trading_client.is_connection_stable:
                    await self._ensure_trading_connection(timeout=10.0)
                return await self._trading_client.get_balance()
            except (DerivConnectionError, DerivAPIError) as e:
                logger.warning("get_balance intento %d/%d falló: %s", i + 1, attempts, e)
                if i < attempts - 1:
                    await asyncio.sleep(backoff)
            except Exception as e:
                logger.error("get_balance fallo inesperado: %s", e)
                return None
        return None


    async def _evaluate_round_completion(self) -> None:
        """Cierra la ronda actual y prepara una nueva si se cumple target_wins, max_trades o estado no ACTIVE."""
        if not self._has_active_round_state():
            return

        wins = sum(1 for r in self.trade_results if r == "win")
        trades_done = len(self.trade_results)
        bet_info = self.recovery_calculator.calculate_next_bet(
            history=list(self.trade_results),
            current_round_capital=self.remaining_capital,
        )

        close_reason: Optional[str] = None
        if wins >= self.target_wins:
            close_reason = "TARGET_WINS_REACHED"
        elif bet_info.get("status") != "ACTIVE":
            close_reason = str(bet_info.get("status"))
        elif trades_done >= self.max_trades:
            close_reason = "MAX_TRADES_REACHED"

        if close_reason:
            logger.debug(
                "🔄 Ronda completada (%s) | %d/%d trades | %d wins",
                close_reason,
                trades_done,
                self.max_trades,
                wins,
            )
            self._consecutive_losses = 0
            await self._finalize_round(close_reason)
            if self._is_running and not self._shutdown_event.is_set():
                await self._initialize_new_round()

    def _is_circuit_breaker_open(self) -> bool:
        """Verifica si el circuit breaker está activo."""
        if self._connection_failures < 3:
            return False

        if self._last_failure_time:
            elapsed = (datetime.now(UTC) - self._last_failure_time).total_seconds()
            if elapsed < 60:
                return True
            self._connection_failures = 0

        return False

    async def _save_trade_to_db(
        self,
        contract: OpenContract,
        signal: Signal,
        stake: float,
        profit: float,
        result: TradeResult,
        current_pnl: float,
    ) -> None:
        """Guarda el TradeRecord en CouchDB (y actualiza RoundRecord solo si persist_rounds=True)."""
        async with self._db_lock:
            try:
                if self.persist_rounds:
                    round_id = self._current_round.id if self._current_round else None
                else:
                    if not self._memory_round_id:
                        self._memory_round_id = f"mem-round-{uuid4().hex[:8]}"
                    round_id = self._memory_round_id

                payout = float(getattr(contract, "payout", 0.0) or 0.0)
                contract_id = getattr(contract, "contract_id", None)
                entry_epoch = getattr(contract, "date_start", None) or getattr(
                    contract, "entry_tick_time", None
                )
                exit_epoch = getattr(contract, "date_expiry", None) or getattr(
                    contract, "exit_tick_time", None
                )

                trade_record = TradeRecord(
                    round_id=round_id,
                    contract_id=contract_id,
                    symbol=self.symbol,
                    strategy=type(self.strategy).__name__,
                    direction=signal.direction,
                    duration=signal.duration,
                    duration_unit=signal.duration_unit,
                    inverted_signal=self._inverted_signal,
                    stake=stake,
                    payout=payout,
                    profit=profit,
                    result=result,
                    remaining_capital=float(self.remaining_capital),
                    entry_epoch=entry_epoch,
                    exit_epoch=exit_epoch,
                    extras=dict(getattr(signal, "extras", None) or {}),
                )

                saved_trade = await asyncio.to_thread(self.trade_store.save_trade, trade_record)
                logger.debug("💾 Trade guardado en DB: %s (%s, profit=%.2f)", saved_trade.id, result, profit)

                if self.persist_rounds and self._current_round is not None:
                    self._current_round.trades_count += 1
                    self._current_round.results.append(result)
                    if result == "win":
                        self._current_round.wins += 1
                    elif result == "loss":
                        self._current_round.losses += 1
                    self._current_round.net_pnl = float(
                        self.remaining_capital - self.initial_round_capital
                    )
                    self._current_round.max_round_pnl = float(
                        max(self._current_round.max_round_pnl, current_pnl)
                    )
                    self._current_round = await asyncio.to_thread(
                        self.round_store.save_round, self._current_round
                    )

            except Exception as e:
                logger.error("❌ Error guardando trade en DB: %s", e, exc_info=True)

    async def _load_initial_ticks(self, count: int = 3600, verbose: bool = False) -> None:
        """Carga histórico de ticks con manejo de errores."""
        try:
            all_ticks = []
            if count > 1000:
                batches = math.ceil(count / 1000)
                end = "latest"
                for _ in range(batches):
                    batch_size = min(1000, count - len(all_ticks))
                    ts, _ = await self._market_data_client.ticks_history(
                        symbol=self.symbol, count=batch_size, end=end
                    )
                    if not ts:
                        break
                    all_ticks = ts + all_ticks
                    end = ts[0].epoch - 1
                    await asyncio.sleep(0.1)
            else:
                all_ticks, _ = await self._market_data_client.ticks_history(
                    symbol=self.symbol, count=count
                )

            sorted_ticks = sorted(all_ticks, key=lambda t: t.epoch)
            self.ticks_buffer.clear()
            self.ticks_buffer.extend(sorted_ticks)

            if len(all_ticks) > 0 and verbose:
                logger.debug("✅ Cargados %d ticks históricos", len(all_ticks))

        except Exception as e:
            logger.error("❌ Error cargando ticks iniciales: %s", e)

    async def _ensure_active_round(self) -> bool:
        """Gestiona la rotación de ronda en memoria (y en CouchDB solo si persist_rounds=True)."""
        if not self._has_active_round_state():
            return True

        bet_info = self.recovery_calculator.calculate_next_bet(
            history=list(self.trade_results),
            current_round_capital=self.remaining_capital,
        )

        if bet_info["status"] != "ACTIVE":
            logger.debug("🔄 Ronda finalizada. Motivo: %s", bet_info["status"])
            self._consecutive_losses = 0

            await self._finalize_round(bet_info["status"])

            can_continue = await self._initialize_new_round()
            if not can_continue:
                return False

            if (
                not self._optimizer_invert_enabled
                and bet_info["status"] == "MAX_TRADES_REACHED"
                and self._invert_signal
            ):
                self._inverted_signal = not self._inverted_signal

        final_bet_info = self.recovery_calculator.calculate_next_bet(
            history=list(self.trade_results),
            current_round_capital=self.remaining_capital,
        )

        if final_bet_info["status"] != "ACTIVE":
            logger.critical("🛑 Imposible iniciar nueva ronda. Capital global insuficiente.")
            self._is_running = False
            return False

        return True

    async def _initialize_new_round(self) -> bool:
        """Consulta el balance real y asigna capital; crea RoundRecord en DB solo si persist_rounds=True."""
        try:
            balance_resp = await self._trading_client.get_balance()
            current_total_balance = float(balance_resp.balance)

            if self.session_start_balance == 0.0:
                self.session_start_balance = current_total_balance

            if self.stop_loss is not None and current_total_balance <= self.stop_loss:
                logger.critical("🛑 STOP LOSS GLOBAL ALCANZADO. Balance: %s", current_total_balance)
                self._is_running = False
                return False

            if self.take_profit is not None and current_total_balance >= self.take_profit:
                logger.info("🎯 TAKE PROFIT GLOBAL ALCANZADO. Balance: %s", current_total_balance)
                self._is_running = False
                return False

            if current_total_balance < self.min_bet:
                logger.critical(
                    "💀 BALANCE CRÍTICO. Insuficiente para el trade mínimo (%s < 0.35)",
                    current_total_balance,
                )
                self._is_running = False
                return False

            new_round_capital = min(self.round_allocation, current_total_balance)

            self.initial_round_capital = new_round_capital
            self.remaining_capital = new_round_capital
            self.trade_results.clear()
            self.max_round_pnl = 0.0
            self._memory_round_id = f"mem-round-{uuid4().hex[:8]}"

            self.round_target_profit = self.recovery_calculator.get_round_target_profit(
                initial_round_capital=self.initial_round_capital
            )

            if self.persist_rounds:
                async with self._db_lock:
                    round_record = RoundRecord(
                        symbol=self.symbol,
                        strategy=type(self.strategy).__name__,
                        duration_ticks=int(self.duration),
                        inverted_signal=bool(self._inverted_signal),
                        max_trades=int(self.max_trades),
                        target_wins=int(self.target_wins),
                        payout_pct=float(self.payout_pct),
                        initial_capital=float(self.initial_round_capital),
                        round_target_profit=float(self.round_target_profit),
                        net_pnl=0.0,
                        max_round_pnl=0.0,
                        active=True,
                    )
                    self._current_round = await asyncio.to_thread(
                        self.round_store.save_round, round_record
                    )

            logger.debug(
                "✅ Nueva ronda [%s] | Asig: $%.2f (disp: $%.2f) | Target: $%.2f",
                self._current_round.id if self._current_round else self._memory_round_id,
                self.remaining_capital,
                current_total_balance,
                self.round_target_profit,
            )

            return True

        except Exception as e:
            logger.error("❌ Error al consultar balance / inicializar ronda: %s", e, exc_info=True)
            return False

    async def _finalize_round(self, reason: str) -> None:
        """Limpia estado de ronda en memoria (y cierra en CouchDB solo si persist_rounds=True)."""
        wins = sum(1 for r in self.trade_results if r == "win")
        losses = sum(1 for r in self.trade_results if r == "loss")
        net_round_profit = float(self.remaining_capital - self.initial_round_capital)

        if self.persist_rounds:
            async with self._db_lock:
                if self._current_round is not None:
                    try:
                        now_dt = datetime.now(UTC)
                        self._current_round.active = False
                        self._current_round.close_reason = reason
                        self._current_round.closed_at = now_dt.isoformat()
                        self._current_round.final_capital = float(self.remaining_capital)
                        self._current_round.net_pnl = net_round_profit
                        self._current_round.max_round_pnl = float(
                            max(self._current_round.max_round_pnl, self.max_round_pnl)
                        )
                        self._current_round.wins = wins
                        self._current_round.losses = losses
                        self._current_round.trades_count = len(self.trade_results)
                        self._current_round.results = list(self.trade_results)

                        await asyncio.to_thread(self.round_store.save_round, self._current_round)
                    except Exception as exc:
                        logger.error("❌ Error cerrando ronda en DB: %s", exc, exc_info=True)
                    finally:
                        self._current_round = None

        self._memory_round_id = None
        logger.debug(
            "Ronda finalizada: %dW / %dL | Motivo: %s | PnL: %.2f",
            wins,
            losses,
            reason,
            net_round_profit,
        )

    async def _duration_optimizer_loop(self) -> None:
        """Tarea en background que ejecuta el optimizador periódicamente."""
        logger.debug(
            "🔬 Optimizador iniciado | Intervalo: %ds | Evaluar inversión: %s",
            self._optimizer_interval_seconds,
            self._optimizer_invert_enabled,
        )

        await asyncio.sleep(15)

        while self._is_running and not self._shutdown_event.is_set():
            try:
                current_time = asyncio.get_running_loop().time()
                if current_time - self._last_optimizer_run < self._optimizer_interval_seconds:
                    await asyncio.sleep(10)
                    continue

                self._last_optimizer_run = current_time
                ticks_copy = list(self.ticks_buffer)

                if len(ticks_copy) < 500:
                    logger.debug("⏸️ Buffer insuficiente para optimización")
                    await asyncio.sleep(30)
                    continue

                self.duration_optimizer.evaluate_inversion = self._optimizer_invert_enabled
                decision = await self.duration_optimizer.optimize_with_inversion(
                    ticks_buffer=ticks_copy,
                    current_duration=self.duration,
                    current_inverted=self._inverted_signal,
                )

                changed = False

                if decision.duration is not None and decision.duration != self.duration:
                    old_duration = self.duration
                    self.duration = decision.duration
                    changed = True
                    logger.info("🔄 DURACIÓN ACTUALIZADA: %s → %s", old_duration, self.duration)

                if (
                    self._optimizer_invert_enabled
                    and decision.inverted_signal is not None
                    and decision.inverted_signal != self._inverted_signal
                ):
                    old_inverted = self._inverted_signal
                    self._inverted_signal = decision.inverted_signal
                    changed = True
                    logger.info(
                        "🔀 INVERSIÓN DE SEÑAL ACTUALIZADA: %s → %s",
                        old_inverted,
                        self._inverted_signal,
                    )

                if changed:
                    await self._save_optimizer_change()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("❌ Error en optimizador de duración: %s", e, exc_info=True)
                await asyncio.sleep(30)

        logger.debug("🔬 Optimizador de duración detenido")

    async def _save_optimizer_change(self) -> None:
        """Registra cambios del optimizador."""
        try:
            logger.debug(
                "Cambio de optimizador -> Duración: %s, Invertida: %s | %s",
                self.duration,
                self._inverted_signal,
                self.duration_optimizer.get_recommendation_summary(),
            )
        except Exception as e:
            logger.error("Error registrando cambio de optimizador: %s", e)

    async def _ensure_trading_connection(self, timeout: float = 15.0) -> bool:
        """
        Espera a que TradingClient esté estable sin interferir con su gestor de reconexión.
        Si no está reconectando ni conectado, dispara force_reconnect() una sola vez.
        """
        if self._trading_client.is_connection_stable:
            return True

        if not self._trading_client.is_reconnecting:
            await self._trading_client.force_reconnect(
                reason="Verificación previa/durante ejecución de trade"
            )

        return await self._trading_client.wait_until_stable(timeout=timeout)

    async def _connection_health_check(self) -> None:
        """
        Supervisa el tiempo desconectado de ambos clientes y dispara force_reconnect
        solo si ninguno está ya ejecutando su ciclo de reconexión.
        """
        check_interval = 60.0
        max_disconnected_time = 300.0

        md_disconnected_since = None
        trading_disconnected_since = None

        while self._is_running and not self._shutdown_event.is_set():
            try:
                await asyncio.sleep(check_interval)

                current_time = asyncio.get_running_loop().time()

                if not self._market_data_client.is_connection_stable:
                    if md_disconnected_since is None:
                        md_disconnected_since = current_time
                        logger.warning("⚠️ MarketDataClient desconectado")
                    else:
                        disconnected_duration = current_time - md_disconnected_since
                        if (
                            disconnected_duration > max_disconnected_time
                            and not self._market_data_client.is_reconnecting
                        ):
                            logger.critical(
                                "💀 MarketDataClient desconectado por %.0fs sin tarea activa. Disparando force_reconnect...",
                                disconnected_duration,
                            )
                            await self._market_data_client.force_reconnect(
                                reason=f"Inactivo > {max_disconnected_time:.0f}s"
                            )
                            md_disconnected_since = None
                else:
                    if md_disconnected_since is not None:
                        logger.info("✅ MarketDataClient reconectado")
                        md_disconnected_since = None

                if not self._trading_client.is_connection_stable:
                    if trading_disconnected_since is None:
                        trading_disconnected_since = current_time
                        logger.warning("⚠️ TradingClient desconectado")
                    else:
                        disconnected_duration = current_time - trading_disconnected_since
                        if (
                            disconnected_duration > max_disconnected_time
                            and not self._trading_client.is_reconnecting
                        ):
                            logger.critical(
                                "💀 TradingClient desconectado por %.0fs sin tarea activa. Disparando force_reconnect...",
                                disconnected_duration,
                            )
                            await self._trading_client.force_reconnect(
                                reason=f"Inactivo > {max_disconnected_time:.0f}s"
                            )
                            trading_disconnected_since = None
                else:
                    if trading_disconnected_since is not None:
                        logger.info("✅ TradingClient reconectado")
                        trading_disconnected_since = None

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("Error en health check: %s", exc, exc_info=True)

    async def stop(self) -> None:
        """Detiene el motor y limpia recursos. Idempotente y a prueba de auto-await.
        
        - Idempotencia: se ejecuta exactamente una vez, sin importar cuántos callers
        lo invoquen concurrentemente (`_stopped` es un latch).
        - Auto-await: excluye la tarea actual de `asyncio.wait(self._active_trades)`
        para evitar ciclo (tarea A espera stop() y stop() espera tarea A).
        """
        if self._stopped:
            return
        self._stopped = True

        self._is_running = False
        self._shutdown_event.set()
        logger.info("⏹️ Deteniendo TradingEngine...")

        # Cancelar optimizador si está corriendo.
        if self._optimizer_task and not self._optimizer_task.done():
            self._optimizer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._optimizer_task

        # Esperar trades activos EXCEPTO la tarea actual (auto-await protection).
        current = asyncio.current_task()
        pending = {t for t in self._active_trades if t is not current and not t.done()}
        if pending:
            logger.info("⏳ Esperando %d trades activos...", len(pending))
            done, still = await asyncio.wait(pending, timeout=30.0)
            if still:
                logger.warning(
                    "⚠️ %d trades no completaron en 30s; los contratos quedan abiertos "
                    "en el broker (reconciliar al próximo arranque).",
                    len(still),
                )

        # Cerrar ronda en memoria/DB si había una activa.
        if self._has_active_round_state():
            await self._finalize_round("SESSION_STOP")

        # Desconectar clientes (los contratos ya no son cancelables desde el bot).
        try:
            await self._market_data_client.disconnect()
        except Exception as e:
            logger.warning("⚠️ Error desconectando MarketDataClient: %s", e)
        try:
            await self._trading_client.disconnect()
        except Exception as e:
            logger.warning("⚠️ Error desconectando TradingClient: %s", e)

        logger.info("✅ Motor detenido correctamente")