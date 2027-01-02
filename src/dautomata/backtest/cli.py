"""CLI de backtesting compartida: `dauto backtest` y `python -m backtest`."""
from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime
from pathlib import Path
import sys
from typing import Any

import yaml

from dautomata.backtest.config import BacktestConfig
from dautomata.backtest.data import fetch_ticks, load_ticks_file
from dautomata.backtest.engine import BacktestEngine
from dautomata.backtest.formatter import format_single_report, format_sweep_report
from dautomata.backtest.runner import export_run, run_sweep
from dautomata.config.strategies_config import load_strategy
from dautomata.config.risk_config import load_risk_config
from dautomata.filters.factory import load_filters
from dautomata.strategies import STRATEGY_REGISTRY

# Mapeo de atajos a nombres canónicos
STRATEGY_ALIASES: dict[str, str] = {
    "shannon": "shannon_entropy", 
    "zscore": "z_score_reversion",
    "squeeze": "volatility_squeeze", 
    "imbalance": "tick_imbalance",
}

def _get_alias(canonical: str) -> str | None:
    """Devuelve el atajo si existe para un nombre canónico."""
    for alias, target in STRATEGY_ALIASES.items():
        if target == canonical:
            return alias
    return None


def _resolve_strategy(value: str) -> str:
    """Resuelve atajos (aliases) a nombres canónicos y valida contra el registro."""
    # Normaliza a minúsculas y resuelve el alias si existe
    canonical = STRATEGY_ALIASES.get(value.lower(), value.lower())
    
    if canonical not in STRATEGY_REGISTRY:
        raise argparse.ArgumentTypeError(
            f"Estrategia '{value}' no reconocida. "
            f"Opciones válidas: {', '.join(sorted(STRATEGY_REGISTRY.keys()))}"
        )
    return canonical

def _resolve_strategy_list(value: str) -> str:
    names = [n.strip() for n in value.split(",") if n.strip()]
    if not names:
        raise argparse.ArgumentTypeError("--strategy vacío")
    resolved = [_resolve_strategy(n) for n in names]
    if len(resolved) != len(set(resolved)):
        raise argparse.ArgumentTypeError(f"estrategias duplicadas: {value}")
    return ",".join(resolved)

def _parse_durations(s: str) -> list[int]:
    if "-" in s:
        a, b = s.split("-")
        return list(range(int(a), int(b) + 1))
    return [int(x) for x in s.split(",")]


def _parse_overrides(pairs: list[str]) -> dict[str, Any]:
    """--param window=32 --param rng_seed=null → dict tipado vía YAML."""
    out: dict[str, Any] = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise argparse.ArgumentTypeError(f"--param inválido: '{pair}' (formato CLAVE=VALOR)")
        out[key] = yaml.safe_load(value)
    return out


def add_arguments(ap: argparse.ArgumentParser) -> None:
    """Registra los argumentos de backtest en cualquier parser con descripciones completas."""
    ap.add_argument(
        "--list", 
        action="store_true", 
        help="Muestra la lista completa de estrategias y sus atajos, y termina."
    )
    
    ap.add_argument("--symbol", default="1HZ10V", help="Símbolo del subyacente (ej: 1HZ10V, R_100)")
    
    src = ap.add_mutually_exclusive_group(required=False) # Cambiado a False para permitir solo --list
    src.add_argument("--ticks-file", help="Ruta al archivo JSONL/CSV exportado por TickExporter")
    src.add_argument("--fetch", type=int, help="Descargar N ticks directamente de la API de Deriv")
    
    ap.add_argument("--strategy", type=_resolve_strategy_list, default="shannon_entropy", help="Estrategia o lista por comas (ensemble). Ej: z_score_reversion,momentum_pullback_five")
    ap.add_argument("--profile", default="backtest", help="Perfil de entorno en config/profiles/ (default: backtest)")
    ap.add_argument("--param", action="append", default=[], metavar="CLAVE=VALOR", help="Override puntual repetible (ej: --param window=40)")
    ap.add_argument("--durations", default="5", help="Duración del contrato en ticks. Ej: 5 | 1-10 | 3,5,7")
    ap.add_argument("--inverted", action=argparse.BooleanOptionalAction, default=None, help="Invertir señales (CALL ↔ PUT). Si se omite, usa engine.yaml.")
    
    # Parámetros de riesgo y capital
    ap.add_argument("--payout", type=float, default=None, help="Override de payout (default: engine.yaml)")
    ap.add_argument("--capital", type=float, default=None, help="Override de capital inicial (default: engine.yaml)")
    ap.add_argument("--allocation", type=float, default=None, help="Override de asignación por trade (default: engine.yaml)")
    ap.add_argument("--tp", type=float, default=None, help="Take Profit global de la ronda (default: desactivado)")
    ap.add_argument("--sl", type=float, default=None, help="Stop Loss global de la ronda (default: desactivado)")
    ap.add_argument("--max-trades", type=int, default=None, help="Override de máx. trades por ronda (default: engine.yaml)")
    ap.add_argument("--target-wins", type=int, default=None, help="Override de wins objetivo (default: engine.yaml)")
    ap.add_argument("--min-bet", type=float, default=None, help="Override de stake mínimo (default: engine.yaml)")
    
    # Parámetros de ejecución
    ap.add_argument("--concurrency", type=int, default=None, help="Override de concurrencia (default: engine.yaml)")
    ap.add_argument("--buffer", type=int, default=1200, help="Tamaño del buffer de ticks para calentamiento (default: 1200)")
    ap.add_argument("--out-dir", default=None, help="Directorio de salida de los reportes (default: exports/<symbol>_<timestamp>)")
    ap.add_argument("--json-output", action="store_true", help="Imprimir también el reporte en formato JSON tras el formato bonito.")

def run(args: argparse.Namespace) -> None:
    """Corrida única o sweep; la estrategia se carga SIEMPRE desde el registro/YAML."""
    if args.list:
        print("\n📊 Estrategias disponibles en el registro:")
        print("-" * 60)
        for canonical in sorted(STRATEGY_REGISTRY.keys()):
            alias = _get_alias(canonical)
            if alias:
                print(f"  • {canonical:<26} (Atajo: --strategy {alias})")
            else:
                print(f"  • {canonical}")
        print("-" * 60)
        print("💡 Consejo: Puedes usar el nombre completo o el atajo en el parámetro --strategy.\n")
        sys.exit(0)  # Termina el programa exitosamente aquí

    if not args.ticks_file and args.fetch is None:
        raise SystemExit(
            "❌ Falta la fuente de datos: usa --fetch N (API Deriv) o --ticks-file RUTA (JSONL/CSV).\n"
            "   Ejemplo: dauto backtest --symbol 1HZ100V --strategy squeeze --profile v100 --fetch 5000"
        )

    key = args.strategy
    overrides = _parse_overrides(args.param)

    def factory():
        return load_strategy(key, profile=args.profile, overrides=overrides)
    ff = lambda: load_filters(profile=args.profile, strategy=key)

    ticks = (load_ticks_file(args.ticks_file) if args.ticks_file
             else asyncio.run(fetch_ticks(args.symbol, args.fetch)))
    risk_overrides = {
        k: v for k, v in {
            "payout_pct": args.payout, "initial_capital": args.capital,
            "round_allocation": args.allocation, "max_trades": args.max_trades,
            "target_wins": args.target_wins, "min_bet": args.min_bet,
            "take_profit": args.tp, "stop_loss": args.sl,
            "max_concurrent_trades": args.concurrency, "inverted_signal": args.inverted,
        }.items() if v is not None
    }
    risk = load_risk_config(profile=args.profile, overrides=risk_overrides)
    cfg = BacktestConfig(
        **risk.model_dump(),
        symbol=args.symbol,
        max_buffer_size=args.buffer,
        entry_delay_ticks=1,
    )
    durations = _parse_durations(args.durations)
    out_dir = Path(args.out_dir or f"exports/{args.symbol}_{datetime.now():%Y%m%d_%H%M%S}")

    names = [n.strip() for n in args.strategy.split(",") if n.strip()]
    if len(names) > 1:
        from dautomata.core.ensemble import EnsembleConfig, StrategyEntry, build_ensemble
        if len(durations) != 1:
            raise SystemExit("Ensemble: usa una sola duración (--durations N); la política de duración del ensemble gobierna.")
        ens_cfg = EnsembleConfig(strategies=[StrategyEntry(name=n) for n in names])
        ensemble = build_ensemble(ens_cfg, profile=args.profile)
        engine = BacktestEngine(cfg.model_copy(update={"duration": durations[0]}),
                                ensemble.primary_strategy, filters=[], ticks=ticks, ensemble=ensemble)
        report = engine.run()
        export_run(report, out_dir, f"ensemble_dur{durations[0]}")
        print(format_single_report(report))
        print(f"📁 Exportado en: {out_dir}")
        return

    if len(durations) == 1:
        engine = BacktestEngine(cfg.model_copy(update={"duration": durations[0]}), factory(), filters=ff(), ticks=ticks)
        report = engine.run()
        export_run(report, out_dir, f"{key}_dur{durations[0]}")
        
        # SALIDA FORMATEADA EN VEZ DE JSON PLANO
        print(format_single_report(report))
        
        # Opcional: mantener JSON para piping/automatización
        if args.json_output:  # Nuevo flag opcional
            print(json.dumps(report.performance.model_dump(), indent=2))
    else:
        sweep = run_sweep(ticks, factory, cfg, durations=durations, inverted_options=(cfg.inverted_signal,), filters_factory=ff, strategy_name=key)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "sweep.json").write_text(sweep.model_dump_json(indent=2), encoding="utf-8")
        
        # SALIDA FORMATEADA EN VEZ DE LÍNEAS COMPACTAS
        print(format_sweep_report(sweep))
    print(f"📁 Exportado en: {out_dir}")