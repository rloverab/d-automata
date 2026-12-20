# Catálogo de Estrategias

Todas las estrategias heredan de `Strategy` y operan bajo el paradigma de señal en `T`, entrada en `T+1`.

| Estrategia | Lógica Principal | Régimen Ideal | Duración Típica |
|---|---|---|---|
| `momentum_pullback_five` | 5 ticks en una dirección + 1 pullback. Opera a favor de la continuación. | Tendencias fuertes con retrocesos breves. | 1 - 3 ticks |
| `momentum_pullback_adaptive` | Compara la distancia del impulso vs. el pullback. Decide continuación o reversión dinámicamente. | Mercados con velocidad variable. | 1 - 3 ticks |
| `z_score_reversion` | Reversión a la media. Opera en contra del impulso cuando el Z-score de la ventana corta excede el umbral y hay desaceleración. | Mercados laterales o con agotamiento de rango. | 4 - 7 ticks |
| `volatility_squeeze` | Detecta compresión de volatilidad (ATR corto << ATR largo) y opera la ruptura (breakout) confirmada. | Transiciones de baja a alta volatilidad. | 5 - 10 ticks |
| `tick_imbalance` | Busca absorción: mayoría de ticks en una dirección pero con desplazamiento neto bajo (baja eficiencia), confirmando con el último tick. | Puntos de inflexión con acumulación/distribución. | 1 - 3 ticks |
| `shannon_entropy` | Analiza patrones binarios de ticks. Predice el siguiente bit si la entropía de la ventana es baja (alta estructura local). | Mercados con micro-estructura repetitiva (raro en sintéticos). | 3 - 6 ticks |
| `markov_tick` | Cadena de Markov de 9 estados (dirección x volatilidad). Predice el estado más probable a N ticks. | Requiere calentamiento extenso (>1000 ticks). | 5 - 10 ticks |
| `rise_fall_montecarlo` | Simula caminos futuros remuestreando diffs históricos (bootstrap). Opera si la probabilidad direccional supera el umbral. | Validación estadística de sesgos a corto plazo. | 1 - 5 ticks |

> **Nota**: Ninguna estrategia es universalmente rentable. Se recomienda usar `dauto backtest` con perfiles específicos (`v10`, `v100`) y validar con datos *out-of-sample* antes de cualquier despliegue.