# d-automata

Bot de trading automatizado para Deriv (CLI + WebSockets) con backtesting determinista, gestión de capital por rondas y análisis avanzado de métricas.

> ⚠️ **ADVERTENCIA DE RIESGO**  
> Este software está diseñado para operar índices sintéticos de Deriv, que son productos OTC (Over-The-Counter) con el broker como única contraparte. Debido a que el payout es inferior al 100 %, la esperanza matemática estructural es negativa. **Ninguna estrategia o parámetro garantiza rentabilidad.**  
> - Valida siempre en cuenta **DEMO** antes de operar en real.  
> - Usa únicamente capital que puedas permitirte perder.  
> - Este proyecto se proporciona "tal cual", sin garantías de ningún tipo.

---

## 🚀 Características Principales

- **Arquitectura Producer-Consumer**: Manejo robusto de ticks en tiempo real con reconexión automática y health monitoring.
- **Backtesting Determinista**: Paridad exacta con el motor en vivo (`src/backtest/`), permitiendo validación reproducible con semillas fijas.
- **Gestión de Capital por Rondas**: Matriz de recuperación controlada (martingala acotada) con límites de `max_trades` y `target_wins`.
- **Métricas de Rachas (Streaks)**: Análisis estadístico de victorias/derrotas consecutivas, con políticas configurables para empates (draws).
- **Persistencia en CouchDB**: Almacenamiento opcional de rondas y trades para auditoría y análisis posterior.
- **Sistema de Perfiles**: Configuración jerárquica (`engine.yaml` → `profiles/*.yaml` → `strategies/*.yaml`).

---

## 📋 Requisitos

- **Python**: `>= 3.12`
- **Base de datos**: CouchDB (opcional, pero recomendado para persistencia en vivo).
- **Cuenta Deriv**: `app_id` y `token` de API válidos.

---

## 🛠️ Instalación

```bash
# 1. Clonar el repositorio y entrar en la carpeta
git clone https://github.com/rloverab/d-automata.git
cd d-automata
python -m venv .venv && .venv\Scripts\activate   # Windows
pip install -e ".[dev]"
cp .env-example .env   # edita credenciales Deriv/CouchDB

# 2. Instalar dependencias
pip install -e ".[dev]"

# 3. Configurar variables de entorno
cp .env-example .env
# Edita .env con tus credenciales de Deriv y CouchDB
```

---

## Tests

```bash
python -m pytest -v
```

---

```bash
dauto --help            # o: python -m dautomata --help
```

## CLI

## 📚 Documentación Avanzada

Para operar de forma segura, es obligatorio revisar los siguientes documentos:
- 🛡️ [Gobernanza y Riesgo](docs/GOVERNANCE.md): Reglas sobre `rng_seed`, SL/TP absolutos y gestión de capital.
- ⚙️ [Arquitectura del Motor](docs/ARCHITECTURE.md): Flujo Producer-Consumer, paridad con backtest y protocolo de parada.
- 🧠 [Catálogo de Estrategias](docs/STRATEGIES.md): Lógica, regímenes de mercado y parámetros de cada estrategia.