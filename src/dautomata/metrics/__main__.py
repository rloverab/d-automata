"""Permite `python -m dautomata.metrics streaks ...` (paridad con `python -m backtest`)."""
import argparse

from dautomata.metrics import cli

if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="python -m dautomata.metrics", description="Métricas de d-automata.")
    sub = parser.add_subparsers(dest="metric", required=True)
    streaks = sub.add_parser("streaks", help="Rachas de victorias/derrotas consecutivas.")
    cli.add_arguments(streaks)
    cli.run(parser.parse_args())