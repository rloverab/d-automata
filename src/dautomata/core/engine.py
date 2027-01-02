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

from dautomata.config.settings import settings
from dautomata.config.strategies_config import load_strategy
from dautomata.config.risk_config import RiskConfig, load_risk_config
from dautomata.core.models import Signal
from dautomata.core.round_manager import RoundManager
from dautomata.core.settlement import classify_tick_outcome
from dautomata.db.manager import create_manager_from_settings
from dautomata.db.models import TradeRecord
from dautomata.db.round_store import RoundStore
from dautomata.db.trade_store import TradeStore
from dautomata.inverter.loss_streak_inverter import LossStreakInverter
from dautomata.optimizer.duration_optimizer import DurationOptimizer, OptimizerWeights
from dautomata.risk.recovery_matrix_calculator import RecoveryMatrixCalculator, TradeResult
from dautomata.risk.global_limits import GlobalLimitsGuard, LimitsAction
from dautomata.core.trade_executor import TradeExecutor
from dautomata.filters.base import Filter
from dautomata.filters.factory import load_filters
from dautomata.strategies.base import Strategy
from dautomata.core.ensemble import (
    EnsembleConfig, StrategyEnsemble, StrategyEntry,
    build_ensemble, load_ensemble_config, snapshot_ticks,
)

logger = logging.getLogger(__name__)

def _resolve_ensemble_config(
    *,
    ensemble: EnsembleConfig | None,
    profile: str,
    strategy_name: str,
    ignore_profile_ensemble: bool = False,
) -> EnsembleConfig | None:
    """Precedencia: inyección explícita > YAML del perfil (salvo override) > lista CLI por comas > None.

    `ignore_profile_ensemble=True` (solo cuando el usuario pasó --strategy explícitamente)
    omite la sección `ensemble:` del perfil para que la CLI tenga la última palabra.
    El default False conserva el comportamiento histórico (YAML precede a la CLI).
    """
    if ensemble is not None:
        return ensemble
    ens_cfg = None if ignore_profile_ensemble else load_ensemble_config(profile=profile)
    if ens_cfg is None and "," in strategy_name:
        ens_cfg = EnsembleConfig(strategies=[
            StrategyEntry(name=n.strip()) for n in strategy_name.split(",") if n.strip()
        ])
    return ens_cfg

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
        filters: list[Filter] | None = None,
        ensemble: EnsembleConfig | None = None,
        ignore_profile_ensemble: bool = False,   # NUEVO: override explícito de CLI
    ):
        md_config = ReconnectionConfig(
            mode=mode,
            max_delay=120.0,
            force_history_reload_after=3,
            zombie_timeout=180.0,
            health_check_interval=30.0,
            session_max_age=3300.0,
            rotation_jitter=60.0,
        )

        trading_config = ReconnectionConfig(
            mode=mode,
            max_delay=120.0,
            force_history_reload_after=3,
            zombie_timeout=300.0,
            health_check_interval=30.0,
            session_max_age=3300.0,
            rotation_jitter=60.0,
        )

        self._is_running = False
        self._shutdown_event = asyncio.Event()
        self._stopped: bool = False
        self._limits_check_pending: bool = False
        self._limits_lock = asyncio.Lock()
        self._market_data_client = MarketDataClient(reconnection_config=md_config)
        self._trading_client = TradingClient(
            app_id=settings.DERIV_APP_ID,
            token=settings.DERIV_TOKEN,
            account_id=account_id,
            reconnection_config=trading_config,
        )
        self.symbol = symbol

        # Persistencia en CouchDB
        self._db_manager = create_manager_from_settings(settings)
        self.persist_rounds = persist_rounds
        self.round_store = RoundStore(db_name=settings.DB_NAME, manager=self._db_manager)
        self.trade_store = TradeStore(db_name=settings.DB_NAME, manager=self._db_manager)
        self._db_lock = asyncio.Lock()
        self._round_lock = asyncio.Lock()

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

        # ------------------------------------------------------------------ #
        # 1) CAPITAL/RIESGO PRIMERO: todos los colaboradores dependen de esto.
        # ------------------------------------------------------------------ #
        risk = risk if risk is not None else load_risk_config(profile=profile)

        self.payout_pct = risk.payout_pct
        self.max_trades = risk.max_trades
        self.target_wins = risk.target_wins
        self.min_bet = risk.min_bet
        self.initial_capital = risk.initial_capital
        self.round_allocation = risk.round_allocation

        self._limits_guard = GlobalLimitsGuard(
            take_profit=risk.take_profit,
            stop_loss=risk.stop_loss,
            min_bet=risk.min_bet,
            round_allocation=risk.round_allocation,
            use_trailing_global_limits=risk.use_trailing_global_limits,
            trailing_global_step=risk.trailing_global_step,
        )

        self.use_early_exit = risk.use_early_exit
        self.early_exit_threshold = risk.early_exit_threshold
        self.use_trailing_stop = risk.use_trailing_stop
        self.trailing_stop_pct = risk.trailing_stop_pct

        # ------------------------------------------------------------------ #
        # 2) Estrategia / filtros / ensemble (opt-in; single-strategy intacto)
        # ------------------------------------------------------------------ #
        self.ensemble: StrategyEnsemble | None = None
        ens_cfg = _resolve_ensemble_config(
            ensemble=ensemble,
            profile=profile,
            strategy_name=strategy_name,
            ignore_profile_ensemble=ignore_profile_ensemble,
        )
        if (
            ens_cfg is not None
            and ensemble is None
            and not ignore_profile_ensemble
            and strategy_name != "shannon_entropy"  # default histórico de la CLI
            and {n.strip() for n in strategy_name.split(",") if n.strip()}
            != {e.name for e in ens_cfg.strategies}
        ):
            logger.warning(
                "⚠️ El perfil '%s' define un ensemble %s que PRECEDE a --strategy=%s; "
                "se ejecutará el ensemble del perfil (default histórico). "
                "Pase --strategy explícitamente para forzar override.",
                profile, sorted(e.name for e in ens_cfg.strategies), strategy_name,
            )

        if ens_cfg is not None:
            self.ensemble = build_ensemble(ens_cfg, profile=profile)
            primary_name = ens_cfg.strategies[0].name
        else:
            primary_name = strategy_name

        # Representante para metadatos/duración (primera estrategia del ensemble).
        self.strategy = (
            strategy if strategy is not None else load_strategy(primary_name, profile=profile)
        )
        self.filters = (
            filters if filters is not None
            else load_filters(profile=profile, strategy=primary_name)
        )
        self.duration = self.strategy.config.default_duration
        self._strategy_name = primary_name          # nombre canónico del representante
        self._last_known_balance: float = 0.0       # cacheado en _check_global_limits

        # ------------------------------------------------------------------ #
        # 3) Colaboradores de riesgo y ronda
        # ------------------------------------------------------------------ #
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

        self.round_manager = RoundManager(
            balance_fetcher=self._fetch_balance_float,
            limits_check=self._check_global_limits,
            recovery_calculator=self.recovery_calculator,
            round_allocation=self.round_allocation,
            max_trades=self.max_trades,
            persist_rounds=self.persist_rounds,
            round_store=self.round_store if self.persist_rounds else None,
            db_lock=self._db_lock,
            metadata=self._round_metadata,
        )

        # Estado
        self.last_update: Optional[Tick] = None
        self._active_trades: set[asyncio.Task] = set()
        self._max_concurrent_trades = risk.max_concurrent_trades
        self._concurrency_warning_logged = False

        # Cooldown por losses consecutivos
        self._use_cooldown = risk.use_cooldown
        self._consecutive_losses = 0
        self._cooldown_threshold = risk.cooldown_threshold
        self._cooldown_omissions = risk.cooldown_omissions
        self._in_cooldown = False
        self._cooldown_signals_omitted = 0
        self._cooldown_until_epoch: Optional[float] = None
        self._seconds_per_tick = 0.0
        self._consecutive_lost_rounds = 0   # contador POR RONDA (distinto de _consecutive_losses)

        # ------------------------------------------------------------------ #
        # 4) Optimizador de duración (no aplica a ensemble)
        # ------------------------------------------------------------------ #
        self._optimizer_enabled = False
        self._optimizer_invert_enabled = False
        self._optimizer_interval_seconds = 60
        self._optimizer_task: Optional[asyncio.Task] = None
        self._last_optimizer_run: float = 0

        self.duration_optimizer = DurationOptimizer(
            strategy=self.strategy,
            filters=self.filters,
            duration_range=range(3, 8),
            min_win_rate=0.58,
            max_trades_per_round=self.max_trades,
            payout_pct=self.payout_pct,
            min_sample_size=15,
            hysteresis_margin=0.05,
            evaluate_inversion=True,
            max_buffer_size=1200,
            spread_ticks=0.0,
            weights=OptimizerWeights(
                win_rate=0.45,
                profit_factor=0.30,
                consecutive_losses=0.15,
                sample_size=0.08,
                filter_efficiency=0.0,
            ),
        )
        if self.ensemble is not None:
            self._optimizer_enabled = False  # la duración la gobierna duration_policy del ensemble

        # ------------------------------------------------------------------ #
        # 5) Polaridad e inversión por racha
        # ------------------------------------------------------------------ #
        self._invert_signal = risk.invert_signal
        self._inverted_signal = risk.inverted_signal

        self._use_streak_inversion = risk.use_streak_inversion
        self._streak_inversion_threshold = risk.streak_inversion_threshold
        self._streak_inversion_reset_on_flip = risk.streak_inversion_reset_on_flip
        self.streak_inverter = LossStreakInverter(
            enabled=self._use_streak_inversion,
            loss_threshold=self._streak_inversion_threshold,
            reset_on_flip=self._streak_inversion_reset_on_flip,
        )

        self.trade_executor = TradeExecutor(host=self)
    @property
    def take_profit(self) -> Optional[float]:
        """Límite vigente (delegado al guard; compatibilidad con tests/consumidores)."""
        return self._limits_guard.take_profit
    @property
    def stop_loss(self) -> Optional[float]:
        return self._limits_guard.stop_loss

    @property
    def remaining_capital(self): return self.round_manager.remaining_capital
    @remaining_capital.setter
    def remaining_capital(self, v): self.round_manager.remaining_capital = v

    @property
    def initial_round_capital(self): return self.round_manager.initial_round_capital
    @initial_round_capital.setter
    def initial_round_capital(self, v): self.round_manager.initial_round_capital = v

    @property
    def max_round_pnl(self): return self.round_manager.max_round_pnl
    @max_round_pnl.setter
    def max_round_pnl(self, v): self.round_manager.max_round_pnl = v

    @property
    def round_target_profit(self): return self.round_manager.round_target_profit
    @round_target_profit.setter
    def round_target_profit(self, v): self.round_manager.round_target_profit = v

    @property
    def session_start_balance(self): return self.round_manager.session_start_balance
    @session_start_balance.setter
    def session_start_balance(self, v): self.round_manager.session_start_balance = v

    @property
    def _memory_round_id(self): return self.round_manager._memory_round_id
    @_memory_round_id.setter
    def _memory_round_id(self, v): self.round_manager._memory_round_id = v

    @property
    def _current_round(self): return self.round_manager._current_round
    @_current_round.setter
    def _current_round(self, v): self.round_manager._current_round = v

    @property
    def trade_results(self): return self.round_manager.trade_results

    # --- helpers de inyección ---
    async def _fetch_balance_float(self) -> float:
        return float((await self._trading_client.get_balance()).balance)

    def _round_metadata(self) -> dict:
        return dict(symbol=self.symbol, 
                    strategy=("ensemble:" + "+".join(e.name for e, _s, _c in self.ensemble._members) 
                               if self.ensemble is not None else self._strategy_name),
                    duration_ticks=int(self.duration), 
                    inverted_signal=bool(self._inverted_signal),
                    max_trades=int(self.max_trades), 
                    target_wins=int(self.target_wins),
                    payout_pct=float(self.payout_pct))

    def _resolve_strategy_name(self, signal: Signal) -> tuple[str, str]:
        """(nombre_canónico, nombre_clase) del ganador real, no del representante."""
        ens = (signal.extras or {}).get("ensemble") or {}
        winner = ens.get("winner_strategy")
        if not winner:
            return self._strategy_name, type(self.strategy).__name__
        # Resolver la clase real del miembro ganador sin re-cargar configuración.
        if self.ensemble is not None:
            for entry, strat, _chain in self.ensemble._members:
                if entry.name == winner:
                    return winner, type(strat).__name__
        return str(winner), type(self.strategy).__name__
    
    # --- wrappers de delegación ---
    async def _prepare_startup_round(self): return await self.round_manager.prepare_startup()

    async def _initialize_new_round(self) -> bool:
        # Nunca crear rondas tras solicitarse la parada: elimina los fantasmas de cola (0020/0021)
        if self._stopped or self._shutdown_event.is_set():
            return False
        return await self.round_manager.initialize_new()

    async def _finalize_round(self, reason):
        # Idempotente: si el peer ya cerró/rotó, no duplicar _note_round_closed ni logs
        if not self._has_active_round_state():
            return
        self._note_round_closed()
        await self.round_manager.finalize(reason)

    def _has_active_round_state(self): return self.round_manager.has_active()

    def _note_round_closed(self) -> None:
        """Actualiza el contador de rondas perdidas consecutivas (por RONDA, no por trade).

        Se invoca ANTES de round_manager.finalize(), mientras el capital y los
        resultados de la ronda siguen intactos. El wrapper _finalize_round ya
        garantiza idempotencia (solo entra si hay ronda activa), así que una ronda
        nunca se cuenta dos veces aunque dos callers intenten cerrarla.

        Criterio: PnL neto de la ronda. Con la martingala de recuperación, una ronda
        que alcanza su target cierra en positivo; una que agota max_trades cierra en
        negativo. net == 0 (ronda neutra) no altera la racha.
        """
        net = float(self.remaining_capital - self.initial_round_capital)
        if net > 0:
            self._consecutive_lost_rounds = 0
        elif net < 0:
            self._consecutive_lost_rounds += 1

        logger.debug(
            "📊 Ronda cerrada | PnL neto: %.2f | Rondas perdidas consecutivas: %d",
            net, self._consecutive_lost_rounds,
        )

    async def _rotate_round(self, reason: str, *, force: bool = False) -> bool:
        """Sección crítica única de rotación. force=True para decisiones explícitas
        (early-exit / trailing) que no derivan del estado del bet."""
        async with self._round_lock:
            if not self._has_active_round_state():
                return True  # ya rotada por el peer
            if not force:
                bet = self.recovery_calculator.calculate_next_bet(
                    history=list(self.trade_results),
                    current_round_capital=self.remaining_capital,
                )
                if bet["status"] == "ACTIVE":
                    return True  # peer ya rotó; estado fresco
            self._consecutive_losses = 0
            await self._finalize_round(reason)
            return await self._initialize_new_round()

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
                        delta = tick.epoch - self.ticks_buffer[-1].epoch
                        if delta > 0:
                            self._seconds_per_tick = float(delta)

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
        # API pública de derivpy (>=1.0.1); fallback al atributo privado para versiones previas.
        md_cfg = getattr(self._market_data_client, "reconnection_config", None) or self._market_data_client._reconnection_config
        zombie_timeout = md_cfg.zombie_timeout
        check_interval = md_cfg.health_check_interval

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

        Delega en GlobalLimitsGuard (compartido con BacktestEngine). El lock
        serializa la evaluación entre el consumer (pending-recheck) y los
        trades concurrentes (post-trade), evitando dobles desplazamientos.
        """
        if self._stopped:
            return True

        async with self._limits_lock:
            if self._stopped:
                return True
            
            self._last_known_balance = float(balance)
            decision = self._limits_guard.evaluate(balance, context=context)
            if not decision.should_stop:
                return False

            if decision.action is LimitsAction.GLOBAL_TAKE_PROFIT:
                logger.info("🎯 TAKE PROFIT GLOBAL (%s). Balance: %.2f", context, balance)
            elif decision.action is LimitsAction.GLOBAL_STOP_LOSS:
                logger.critical("🛑 STOP LOSS GLOBAL (%s). Balance: %.2f", context, balance)
            else:
                logger.critical("💀 BALANCE CRÍTICO (%s): %.2f < %.2f", context, balance, self.min_bet)

            await self._halt(decision.reason)
            return True
    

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
                        if await self._check_global_limits(float(balance.balance), context="pending-recheck"):
                            break

                if not self._can_execute_trade():
                    continue
                if not await self._ensure_active_round():
                    continue

                signals_attempted += 1

                if self.duration == 0 and self.ensemble is None:
                    continue

                ctx = {
                    "round_step": len(self.trade_results),
                    "consecutive_lost_rounds": self._consecutive_lost_rounds,
                    "in_cooldown": self._in_cooldown,
                    "session_pnl": (self._last_known_balance - self.session_start_balance 
                                    if self._last_known_balance else 0.0),
                }

                if self.ensemble is not None:
                    snapshot = snapshot_ticks(self.ticks_buffer)
                    signal = self.ensemble.evaluate(snapshot, ctx=ctx, inverted_signal=self._inverted_signal)
                    if signal is None:
                        continue
                    signals_generated += 1
                else:
                    signal = self.strategy.get_signal(
                        data=list(self.ticks_buffer),
                        duration=self.duration,
                        inverted_signal=self._inverted_signal,
                    )
                    if signal is None:
                        continue
                    signals_generated += 1
                    signal.extras["_ctx"] = ctx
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

                    omitidas = self._cooldown_signals_omitted + 1
                    faltan = max(0, self._cooldown_omissions - omitidas)
                    logger.info(
                        "⏸️ COOLDOWN: señal %s omitida %d/%d | faltan %d para reanudar operativa.",
                        signal.direction, omitidas, self._cooldown_omissions, faltan,
                    )

                    continue

                if not self._has_active_round_state():
                    async with self._round_lock:
                        if not self._has_active_round_state():   # double-check bajo lock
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
       
    async def _execute_cooldown_for_signal(
        self, signal: Signal, seconds_per_tick: float = 1.0
    ) -> None:
        """Cooldown virtual: simula el trade con ticks REALES y lo registra (is_cooldown=True).

        Entrada = primer tick posterior a la señal; salida = tick `duration` posiciones
        después (igual que el backtest). CALL gana si exit>entry; PUT si exit<entry;
        empate = loss. No se arriesga capital real (stake/profit = 0).
        """
        try:
            start_tick = self.last_update
            tick_seconds = seconds_per_tick or 1.0

            if start_tick is None:
                await asyncio.sleep(max(1.0, signal.duration * tick_seconds))
            else:
                start_epoch = start_tick.epoch
                duration = signal.duration
                max_wait = duration * tick_seconds * 3 + 30
                deadline = asyncio.get_running_loop().time() + max_wait
                entry_tick = exit_tick = None
                while asyncio.get_running_loop().time() < deadline:
                    posteriores = [t for t in self.ticks_buffer if t.epoch > start_epoch]
                    if len(posteriores) >= duration + 1:
                        entry_tick = posteriores[0]
                        exit_tick = posteriores[duration]
                        break
                    await asyncio.sleep(0.2)

                if entry_tick is not None and exit_tick is not None:
                    entry_price = float(entry_tick.quote)
                    exit_price = float(exit_tick.quote)
                    result = classify_tick_outcome(signal.direction, entry_price, exit_price)

                    # El inverter aprende de las señales simuladas (UNA vez por simulación).
                    if not self._optimizer_invert_enabled:
                        new_inverted = self.streak_inverter.record_outcome(
                            outcome=result, current_inverted=self._inverted_signal
                        )
                        if new_inverted != self._inverted_signal:
                            logger.info(
                                "🔀 INVERSIÓN DE SEÑAL (cooldown): racha virtual alcanzó %d → polaridad %s",
                                self._streak_inversion_threshold,
                                "INVERTIDA" if new_inverted else "NORMAL",
                            )
                        self._inverted_signal = new_inverted

                    await self._save_cooldown_trade_to_db(signal, entry_tick, exit_tick, result)
                    logger.info(
                        "🧪 COOLDOWN simulado: %s | entry=%.5f exit=%.5f → %s",
                        signal.direction, entry_price, exit_price, result,
                    )
                else:
                    logger.warning(
                        "⚠️ Cooldown: no llegaron %d ticks para simular %s; omisión sin registro.",
                        duration + 1, signal.direction,
                    )

            self._cooldown_signals_omitted += 1
            if self._cooldown_signals_omitted >= self._cooldown_omissions:
                logger.info(
                    "✅ COOLDOWN FINALIZADO: %d señales omitidas. Reanudando operativa normal.",
                    self._cooldown_omissions,
                )
                self._in_cooldown = False
                self._cooldown_signals_omitted = 0
                self._consecutive_losses = 0

        except asyncio.CancelledError:
            logger.debug("⏹️ Cooldown virtual cancelado")
        except Exception as e:
            logger.error("❌ Error durante cooldown virtual: %s", e, exc_info=True)

    async def _save_cooldown_trade_to_db(
        self, signal: Signal, entry_tick: Tick, exit_tick: Tick, result: TradeResult
    ) -> None:
        """Persiste un trade virtual de cooldown (stake/profit=0, is_cooldown=True)."""
        async with self._db_lock:
            try:
                if self.persist_rounds and self._current_round is not None:
                    round_id = self._current_round.id
                else:
                    round_id = self._memory_round_id
                
                _name, _cls = self._resolve_strategy_name(signal)
                trade_record = TradeRecord(
                    round_id=round_id,
                    contract_id=None,
                    symbol=self.symbol,
                    strategy=_name,
                    strategy_class=_cls,
                    direction=signal.direction,
                    duration=signal.duration,
                    duration_unit=signal.duration_unit,
                    inverted_signal=self._inverted_signal,
                    stake=0.0,
                    payout=0.0,
                    profit=0.0,
                    result=result,
                    remaining_capital=float(self.remaining_capital),
                    entry_epoch=entry_tick.epoch,
                    exit_epoch=exit_tick.epoch,
                    is_cooldown=True,
                    entry_price=float(entry_tick.quote),
                    exit_price=float(exit_tick.quote),
                    extras={"cooldown": True, **(getattr(signal, "extras", None) or {})},
                )
                await asyncio.to_thread(self.trade_store.save_trade, trade_record)
            except Exception as e:
                logger.error("❌ Error guardando trade de cooldown: %s", e, exc_info=True)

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
            await self.trade_executor.execute(signal, bet)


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

    async def _evaluate_round_completion(self) -> None:
        """Cierra la ronda actual y prepara una nueva si se cumple target_wins, max_trades o estado no ACTIVE."""
        async with self._round_lock:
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
                logger.debug("🔄 Ronda completada (%s) | %d/%d trades | %d wins",
                            close_reason, trades_done, self.max_trades, wins)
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

                _name, _cls = self._resolve_strategy_name(signal)
                trade_record = TradeRecord(
                    round_id=round_id,
                    contract_id=contract_id,
                    symbol=self.symbol,
                    strategy=_name,
                    strategy_class=_cls,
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
                    extras={k: v for k, v in (getattr(signal, "extras", None) or {}).items() if k != "_ctx"},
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
                    ts, _ = await self._market_data_client.get_ticks(
                        symbol=self.symbol, count=batch_size, end=end
                    )
                    if not ts:
                        break
                    all_ticks = ts + all_ticks
                    end = ts[0].epoch - 1
                    await asyncio.sleep(0.1)
            else:
                all_ticks, _ = await self._market_data_client.get_ticks(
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
        async with self._round_lock:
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
                if not await self._initialize_new_round():
                    return False
                if (not self._optimizer_invert_enabled
                        and bet_info["status"] == "MAX_TRADES_REACHED"
                        and self._invert_signal):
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
        async with self._round_lock:
            if self._has_active_round_state():
                await self._finalize_round("SESSION_STOP")

        if self.ensemble is not None:
            self.ensemble.close()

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