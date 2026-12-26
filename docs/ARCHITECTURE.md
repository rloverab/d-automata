# Arquitectura del Motor de Trading

`d-automata` utiliza una arquitectura asíncrona Producer-Consumer diseñada para la robustez y la paridad entre backtesting y operación en vivo.

## 1. Flujo Producer-Consumer
- **Producer (`_tick_producer`)**: Escucha el stream de WebSockets de Deriv, mantiene un buffer circular (`ticks_buffer`, maxlen=3600) y encola los ticks en `tick_queue`.
- **Consumer (`_signal_consumer`)**: Procesa la cola tick a tick. Evalúa la estrategia, aplica filtros y, si se genera una señal válida, despacha la orden de trading.

## 2. Paridad Backtest vs. Vivo
El motor en vivo replica fielmente la lógica de `src/backtest/engine.py`:
- La señal se genera en el tick `T`.
- La entrada se ejecuta en `T + entry_delay_ticks` (por defecto, 1 tick después).
- La salida ocurre exactamente `duration` ticks después de la entrada.
- Los empates (draws) reembolsan el stake y no consumen un paso en la matriz de recuperación.

## 3. Gestión de Parada (Halt) y Límites Globales
Para evitar que el bot siga operando tras tocar un Stop Loss o Take Profit global, el sistema implementa un protocolo de parada en tres capas:
1. **Detección**: Tras la liquidación de *cada* trade (en un bloque `finally`), se consulta el balance. Si se cruza el límite, se dispara `_halt()`.
2. **Prevención**: El método `_can_execute_trade()` verifica las banderas de parada antes de permitir cualquier nueva señal.
3. **Terminación**: `_halt()` establece `_is_running = False`, activa `_shutdown_event` y lanza `stop()` como una tarea en segundo plano, garantizando que los contratos en curso se liquiden y la ronda se cierre con el estado `SESSION_STOP` antes de desconectar los WebSockets.

### 3.1 Límites globales y Trailing (fuente única)
`GlobalLimitsGuard` (risk/global_limits.py) es la única fuente de SL/TP, compartida por TradingEngine y BacktestEngine (paridad estructural).
`evaluate(balance)` desplaza primero los límites (trailing multi-paso, idempotente por nivel) y luego clasifica. El vivo serializa con asyncio.Lock; el backtest es single-thread. Al tocar TP con trailing activo, los límites se re-escalan y el motor continúa; sin trailing, dispara _halt(reason).

### 3.2 Colaboradores (Fase 2)
- RoundManager: dueño único del estado de ronda (capital, resultados, _current_round). El motor delega vía wrappers y properties de compatibilidad.
- TradeExecutor: place→watch→settle→account. Invariante: el finally evalúa SL/TP post-trade SIEMPRE que settled=True (cubre early-exit/trailing/microcortes).

## 4. Concurrencia
Aunque el motor soporta `max_concurrent_trades > 1`, se recomienda encarecidamente mantenerlo en `1` para instrumentos de alta frecuencia (1HZ). La concurrencia introduce complejidad en el cálculo del PnL no realizado y aumenta el riesgo de slippage o condiciones de carrera en la evaluación de límites de capital.