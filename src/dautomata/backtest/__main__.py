"""Atajo equivalente a `dauto backtest`: python -m dautomata.backtest ..."""
import argparse
import logging

from dautomata.backtest.cli import add_arguments, run


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    ap = argparse.ArgumentParser(description="Backtest determinista (paridad TradingEngine)")
    add_arguments(ap)
    run(ap.parse_args())


if __name__ == "__main__":
    main()