"""Ejecutor de trades aislado. Delega la lógica de ejecución y liquidación."""
from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from derivpy import OpenContract
from derivpy.exceptions import DerivAPIError, DerivConnectionError
from websockets import ConnectionClosedError, ConnectionClosedOK

from dautomata.core.models import Signal
from dautomata.risk.recovery_matrix_calculator import TradeResult

if TYPE_CHECKING:
    # Evitamos import circular; solo usamos esto para type checking estático
    from dautomata.core.engine import TradingEngine

logger = logging.getLogger(__name__)


@runtime_checkable
class ExecutorHost(Protocol):
    """Contrato mínimo que TradeExecutor necesita del motor.
    Esto documenta explícitamente el acoplamiento y evita imports circulares."""
    _trading_client: object
    symbol: str
    trade_results: list
    remaining_capital: float
    _optimizer_invert_enabled: bool
    _inverted_signal: bool
    streak_inverter: object
    _use_cooldown: bool
    _consecutive_losses: int
    _cooldown_threshold: int
    _cooldown_omissions: int
    max_round_pnl: float
    initial_round_capital: float
    use_early_exit: bool
    recovery_calculator: object
    round_target_profit: float
    early_exit_threshold: float
    _in_cooldown: bool
    _cooldown_signals_omitted: int
    _limits_check_pending: bool

    async def _ensure_trading_connection(self, timeout: float) -> bool: ...
    async def _save_trade_to_db(self, contract: OpenContract, signal: Signal, stake: float, profit: float, result: TradeResult, current_pnl: float) -> None: ...
    async def _finalize_round(self, reason: str) -> None: ...
    async def _initialize_new_round(self) -> bool: ...
    async def _evaluate_round_completion(self) -> None: ...
    async def _post_trade_limit_check(self) -> None: ...
    async def _get_balance_with_retry(self, attempts: int, backoff: float): ...
    async def _check_global_limits(self, balance: float, context: str) -> bool: ...
    
    # 👇 ESTA ES LA LÍNEA QUE DEBES AÑADIR AL PROTOCOLO 👇
    async def _rotate_round(self, reason: str, *, force: bool = False) -> bool: ...


class TradeExecutor:
    def __init__(self, host: ExecutorHost):
        self._host = host

    async def execute(self, signal: Signal, bet: dict) -> None:
        """Ejecuta un trade delegando la reconexión al gestor único de TradingClient.

        Contrato: tras cualquier salida (normal, return temprano, excepción capturada),
        el `finally` evalúa SL/TP globales SIEMPRE que el trade haya liquidado con éxito
        (settled = True). Esto garantiza que un SL/TP alcanzado detenga el motor
        incluso en rutas de early-exit, trailing-stop o microcortes de red.
        """
        settled = False  # True solo si se contabilizó el resultado del contrato
        try:
            logger.info(
                "💼 Ejecutando trade: %s @ %s | Invertida: %s",
                signal.direction,
                bet["next_bet"],
                "si" if self._host._inverted_signal else "no",
            )
            
            if not await self._host._ensure_trading_connection(timeout=15.0):
                logger.error("🔌 No se pudo establecer conexión de trading, abortando trade")
                return

            stake_amount = float(round(bet["next_bet"], 2))
            try:
                br = await self._host._trading_client.trade(
                    contract_type=signal.direction,
                    underlying_symbol=self._host.symbol,
                    amount=stake_amount,
                    duration=signal.duration,
                    duration_unit=signal.duration_unit,
                )
            except (ConnectionClosedOK, ConnectionClosedError, DerivConnectionError) as e:
                logger.warning("🔌 Conexión interrumpida durante trade: %s", e)
                if not await self._host._ensure_trading_connection(timeout=20.0):
                    logger.error("❌ No se pudo restablecer conexión, abortando trade")
                    return
                try:
                    br = await self._host._trading_client.trade(
                        contract_type=signal.direction,
                        underlying_symbol=self._host.symbol,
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
                    async for c in self._host._trading_client.watch_contract(
                        br.contract_id, stop_when_closed=False
                    ):
                        if c.is_expired and c.status != "open":
                            break
            except asyncio.TimeoutError:
                logger.error("⏱️ Timeout esperando expiración del contrato %s", br.contract_id)
            except DerivConnectionError as e:
                logger.warning("🔌 Conexión perdida durante watch_contract: %s", e)
                await self._host._ensure_trading_connection(timeout=20.0)

            contract: OpenContract | None = None
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    await self._host._ensure_trading_connection(timeout=15.0)
                    contract = await self._host._trading_client.get_contract(br.contract_id)
                    if contract.status != "open":
                        break
                    await asyncio.sleep(2.0)
                except DerivConnectionError:
                    if attempt < max_retries - 1:
                        logger.warning(
                            "🔄 Retry %d/%d para obtener contrato %s",
                            attempt + 1, max_retries, br.contract_id
                        )
                        await asyncio.sleep(2.0)
                    else:
                        logger.error("❌ No se pudo obtener resultado del contrato %s", br.contract_id)
                        return

            if contract is None:
                logger.error("❌ Contrato %s sin resultado definitivo", br.contract_id)
                return

            # --- A partir de aquí, el trade ESTÁ liquidado. ---
            # tie=loss: en rise/fall el broker liquida exit==spot con profit<0 => "loss".
            # "draw" solo sobreviviría ante un reembolso real profit==0 (no observado).
            profit = float(getattr(contract, "profit", 0.0) or 0.0)
            if profit > 0:
                result: TradeResult = "win"
            elif profit < 0:
                result = "loss"
            else:
                result = "draw"

            self._host.trade_results.append(result)
            self._host.remaining_capital += profit
            settled = True  # ← marca crítica para el finally

            if not self._host._optimizer_invert_enabled:
                self._host._inverted_signal = self._host.streak_inverter.record_outcome(
                    outcome=result, current_inverted=self._host._inverted_signal
                )

            should_activate_cooldown = False
            if self._host._use_cooldown:
                if result == "loss":
                    self._host._consecutive_losses += 1
                    logger.info("📉 Loss consecutivo #%d", self._host._consecutive_losses)
                    if self._host._consecutive_losses >= self._host._cooldown_threshold:
                        logger.warning(
                            "⚠️ %d losses consecutivos detectados. Activando cooldown de %d señales.",
                            self._host._consecutive_losses, self._host._cooldown_omissions
                        )
                        should_activate_cooldown = True
                else:
                    if self._host._consecutive_losses > 0:
                        logger.debug("✅ Win detectado. Reseteando contador de losses consecutivos.")
                    self._host._consecutive_losses = 0

            current_pnl = self._host.remaining_capital - self._host.initial_round_capital
            if current_pnl > self._host.max_round_pnl:
                self._host.max_round_pnl = current_pnl

            await self._host._save_trade_to_db(
                contract=contract,
                signal=signal,
                stake=stake_amount,
                profit=profit,
                result=result,
                current_pnl=current_pnl,
            )
            logger.info(
                "✅ Trade completado: %s | Profit: %.2f | Capital restante: %.2f",
                result, profit, self._host.remaining_capital
            )

            # Early-exit / trailing siguen aquí, pero el finally garantiza que
            # SL/TP globales se evalúan incluso si estas ramas hacen `return`.
            # 👇 AQUÍ USAMOS EL NUEVO MÉTODO _rotate_round EN LUGAR DE LOS DOS PASOS 👇
            if self._host.use_early_exit and self._host.recovery_calculator.should_close_round_early(
                current_pnl, self._host.round_target_profit
            ):
                logger.info(
                    "🎯 Early Exit activado: PnL $%.2f >= %.0f%% del target",
                    current_pnl, self._host.early_exit_threshold * 100
                )
                await self._host._rotate_round("EARLY_EXIT_PROFIT_THRESHOLD", force=True)
                return

            if self._host.recovery_calculator.should_activate_trailing_stop(
                current_pnl, self._host.max_round_pnl
            ):
                logger.warning(
                    "📉 Trailing Stop Activado: PnL cayó de $%.2f a $%.2f",
                    self._host.max_round_pnl, current_pnl
                )
                await self._host._rotate_round("TRAILING_STOP_ACTIVATED", force=True)
                return

            await self._host._evaluate_round_completion()

            if should_activate_cooldown:
                self._host._in_cooldown = True
                self._host._cooldown_signals_omitted = 0
                logger.info(
                    "⏸️ COOLDOWN ACTIVADO: %d losses consecutivos → se omitirán las próximas %d señales de trade.",
                    self._host._consecutive_losses, self._host._cooldown_omissions,
                )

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
                    await self._host._post_trade_limit_check()
                except Exception as exc:
                    logger.error("❌ Fallo en chequeo post-trade de límites: %s", exc, exc_info=True)