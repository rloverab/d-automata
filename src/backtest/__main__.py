"""CLI: python -m backtest --symbol 1HZ10V --ticks-file ticks.jsonl --durations 1-10"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
from datetime import datetime
from pathlib import Path

from backtest.config import BacktestConfig
from backtest.data import fetch_ticks, load_ticks_file
from backtest.engine import BacktestEngine
from backtest.runner import export_run, run_sweep


def _strategy_factory(name: str):    
    from strategies.shannon_entropy_strategy import ShannonEntropyConfig, ShannonEntropyStrategy
    from strategies.tick_imbalance_strategy import TickImbalanceConfig, TickImbalanceStrategy
    from strategies.volatility_squeeze_strategy import VolatilitySqueezeConfig, VolatilitySqueezeStrategy
    from strategies.z_score_reversion_strategy import ZScoreReversionConfig, ZScoreReversionStrategy
    registry = {
        "shannon": lambda: ShannonEntropyStrategy(ShannonEntropyConfig(
            window=32, word_length=3, entropy_threshold=2.2,
            min_conditional_prob=0.67, default_duration=5)),
        "zscore": lambda: ZScoreReversionStrategy(ZScoreReversionConfig(
            short_window=5, long_window=40, z_threshold=2.85)),
        "squeeze": lambda: VolatilitySqueezeStrategy(VolatilitySqueezeConfig(
            short_atr_window=5, long_atr_window=60, compression_ratio=0.40,
            squeeze_ticks=4, breakout_multiplier=2.0, default_duration=7)),
        "imbalance": lambda: TickImbalanceStrategy(TickImbalanceConfig()),
    }
    return registry[name]


def _parse_durations(s: str) -> list[int]:
    if "-" in s:
        a, b = s.split("-")
        return list(range(int(a), int(b) + 1))
    return [int(x) for x in s.split(",")]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    ap = argparse.ArgumentParser(description="Backtest determinista v2 (paridad TradingEngine)")
    ap.add_argument("--symbol", default="1HZ10V")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--ticks-file", help="JSONL/CSV exportado por TickExporter")
    src.add_argument("--fetch", type=int, help="Descargar N ticks de la API")
    ap.add_argument("--strategy", default="shannon", choices=["shannon", "zscore", "squeeze", "imbalance"])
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
    args = ap.parse_args()

    ticks = load_ticks_file(args.ticks_file) if args.ticks_file else asyncio.run(
        fetch_ticks(args.symbol, args.fetch))
    cfg = BacktestConfig(
        symbol=args.symbol, payout_pct=args.payout, initial_capital=args.capital,
        round_allocation=args.allocation, take_profit=args.tp, stop_loss=args.sl,
        max_trades=args.max_trades, target_wins=args.target_wins, min_bet=args.min_bet,
        max_concurrent_trades=args.concurrency, max_buffer_size=args.buffer,
        inverted_signal=args.inverted,
    )
    factory = _strategy_factory(args.strategy)
    durations = _parse_durations(args.durations)
    out_dir = Path(args.out_dir or f"exports/{args.symbol}_{datetime.now():%Y%m%d_%H%M%S}")

    if len(durations) == 1:
        engine = BacktestEngine(cfg.model_copy(update={"duration": durations[0]}), factory(), ticks=ticks)
        report = engine.run()
        export_run(report, out_dir, f"{args.strategy}_dur{durations[0]}")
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


if __name__ == "__main__":
    main()