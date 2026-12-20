# Gobernanza y Gestión de Riesgo

Este documento establece las reglas operativas y de configuración para mitigar riesgos en la ejecución de `d-automata`.

## 1. Gobernanza de Semillas Aleatorias (`rng_seed`)
Las estrategias estocásticas (ej. `rise_fall_montecarlo`) dependen de la generación de números aleatorios para simular caminos de precios.
- **En Backtest**: `rng_seed` **DEBE** ser un entero fijo (ej. `42`). Esto garantiza la reproducibilidad determinista de los resultados.
- **En Vivo (Live/Demo)**: `rng_seed` **DEBE** ser `null`. Dejar una semilla fija en producción convierte la simulación en una secuencia repetitiva, invalidando su propósito estadístico y creando una falsa sensación de predictibilidad.
- *Verificación*: Los perfiles `config/profiles/live.yaml` y `v10.yaml`/`v100.yaml` ya tienen `rng_seed: null` por defecto. No lo modifiques.

## 2. Stop Loss y Take Profit Globales
Los niveles de `stop_loss` y `take_profit` en los archivos YAML se interpretan como **valores absolutos de balance de la cuenta**, no como porcentajes.
- **Riesgo Operativo**: Si aumentas el `initial_capital` de 40.0 a 10000.0, pero olvidas actualizar el `stop_loss` de 32.0 a 8000.0, el bot se detendrá tras una pérdida de apenas 20.0 (0.2%), no del 20% esperado.
- **Mejor Práctica**: Calcula siempre el valor absoluto antes de editar el YAML: `Balance_Inicial * (1 - Porcentaje_Riesgo)`. 
- *Nota*: El motor evalúa estos límites tras la liquidación de cada trade. No detiene contratos abiertos intra-tick.

## 3. Matriz de Recuperación y `round_allocation`
El motor utiliza una martingala controlada (`RecoveryMatrixCalculator`) para intentar recuperar pérdidas dentro de una misma ronda.
- El parámetro `round_allocation` define el capital *inicial* de la ronda, no el máximo expuesto.
- Con `max_trades: 6`, una racha de pérdidas escalonadas puede consumir rápidamente todo el `round_allocation`. 
- **Regla de oro**: Mantén `round_allocation` ≤ 5% del capital total de la cuenta. Nunca operes con `max_trades > 3` a menos que hayas validado exhaustivamente la resiliencia de la estrategia en walk-forward.

## 4. Advertencia sobre Instrumentos Sintéticos
Los índices sintéticos de Deriv (1HZ10V, 1HZ100V, etc.) son generados por un algoritmo de volatilidad constante. No están sujetos a fundamentales macroeconómicos, noticias o horarios de mercado. 
- La esperanza matemática estructural es **negativa** debido al payout < 100%.
- Ninguna estrategia garantiza rentabilidad a largo plazo. El backtesting positivo puede ser fruto de sobreajuste (overfitting) o ruido estadístico. Valida siempre en demo.