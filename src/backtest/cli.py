"""CLI de backtesting compartida: `dauto backtest` y `python -m backtest`."""
from __future__ import annotations

import argparse
import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from backtest.config import BacktestConfig
from backtest.data import fetch_ticks, load_ticks_file
from backtest.engine import BacktestEngine
from backtest.runner import export_run, run_sweep
from config.strategies_config import load_strategy
from strategies import STRATEGY_REGISTRY

# Aliases cortos heredados del CLI anterior (retrocompatibilidad)
STRATEGY_ALIASES: dict[str, str] = {
    "shannon": "shannon_entropy", "zscore": "z_score_reversion",
    "squeeze": "volatility_squeeze", "imbalance": "tick_imbalance",
}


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
    """Registra los argumentos de backtest en cualquier parser."""
    ap.add_argument("--symbol", default="1HZ10V")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--ticks-file", help="JSONL/CSV exportado por TickExporter")
    src.add_argument("--fetch", type=int, help="Descargar N ticks de la API")
    ap.add_argument("--strategy", default="shannon_entropy",
                    choices=sorted(set(STRATEGY_REGISTRY) | set(STRATEGY_ALIASES)))
    ap.add_argument("--profile", default="backtest", help="Perfil en config/profiles/")
    ap.add_argument("--param", action="append", default=[], metavar="CLAVE=VALOR",
                    help="Override puntual repetible (ej. --param window=40)")
    ap.add_argument("--durations", default="5", help="5 | 1-10 | 3,5,7")
    ap.add_argument("--inverted", action="store_true")
    ap.add_argument("--payout", type=float, default=90.5)
    ap.add_argument("--capital", type=float, default=40.0)
    ap.add_argument("--allocation", type=float, default=10.0)
    ap.add_argument("--tp", type=float, default=None)
    ap.add_argument("--sl", type=float, default=None)
    ap.add_argument("--max-trades", type=int, default=2)
    ap.add_argument("--target-wins", type=int, default=1)
    ap.add_argument("--min-bet", type=float, default=0.35)
    ap.add_argument("--concurrency", type=int, default=1)
    ap.add_argument("--buffer", type=int, default=1200)
    ap.add_argument("--out-dir", default=None)


def run(args: argparse.Namespace) -> None:
    """Corrida única o sweep; la estrategia se carga SIEMPRE desde el registro/YAML."""
    key = STRATEGY_ALIASES.get(args.strategy, args.strategy)
    overrides = _parse_overrides(args.param)

    def factory():
        return load_strategy(key, profile=args.profile, overrides=overrides)

    ticks = (load_ticks_file(args.ticks_file) if args.ticks_file
             else asyncio.run(fetch_ticks(args.symbol, args.fetch)))
    cfg = BacktestConfig(
        symbol=args.symbol, payout_pct=args.payout, initial_capital=args.capital,
        round_allocation=args.allocation, take_profit=args.tp, stop_loss=args.sl,
        max_trades=args.max_trades, target_wins=args.target_wins, min_bet=args.min_bet,
        max_concurrent_trades=args.concurrency, max_buffer_size=args.buffer,
        inverted_signal=args.inverted,
    )
    durations = _parse_durations(args.durations)
    out_dir = Path(args.out_dir or f"exports/{args.symbol}_{datetime.now():%Y%m%d_%H%M%S}")

    if len(durations) == 1:
        engine = BacktestEngine(cfg.model_copy(update={"duration": durations[0]}), factory(), ticks=ticks)
        report = engine.run()
        export_run(report, out_dir, f"{key}_dur{durations[0]}")
        print(json.dumps(report.performance.model_dump(), indent=2))
    else:
        sweep = run_sweep(ticks, factory, cfg, durations=durations, inverted_options=(args.inverted,))
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "sweep.json").write_text(sweep.model_dump_json(indent=2), encoding="utf-8")
        for row in sweep.rows:
            print(f"dur={row.duration:>2} inv={row.inverted_signal} pnl={row.net_pnl:>8.2f} "
                  f"wr={row.win_rate:.4f} trades={row.total_trades:>4} stop={row.stop_reason}")
        print(f"\n⚠️ {sweep.caveat}")
    print(f"📁 Exportado en: {out_dir}")