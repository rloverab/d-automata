"""
CLI para descargar histórico de ticks de Deriv y exportarlos a JSONL/CSV.

Uso:
    python -m utils.tick_fetcher --symbol 1HZ10V --count 90000
    python -m utils.tick_fetcher --symbol 1HZ10V --count 5000 --out-dir data/ticks

Requiere: .env con DERIV_TOKEN y DERIV_APP_ID configurados.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import math
from datetime import datetime
from pathlib import Path

from derivpy import MarketDataClient, Tick

from dautomata.exporters.ticks import TickExporter

logger = logging.getLogger(__name__)


async def fetch_ticks(symbol: str, count: int = 5000, pause: float = 0.3) -> list[Tick]:
    """Descarga histórico paginado vía MarketDataClient (mismo patrón que TradingEngine)."""
    client = MarketDataClient()
    try:
        await client.connect()
        all_ticks: list[Tick] = []
        if count > 1000:
            batches = math.ceil(count / 1000)
            end = "latest"
            for _ in range(batches):
                batch_size = min(1000, count - len(all_ticks))
                ts, _ = await client.ticks_history(symbol=symbol, count=batch_size, end=end)
                if not ts:
                    break
                all_ticks = ts + all_ticks
                end = ts[0].epoch - 1
                await asyncio.sleep(pause)
        else:
            all_ticks, _ = await client.ticks_history(symbol=symbol, count=count)
        return sorted(all_ticks, key=lambda t: t.epoch)
    finally:
        await client.disconnect()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    ap = argparse.ArgumentParser(description="Descarga ticks de Deriv y los exporta a JSONL/CSV")
    ap.add_argument("--symbol", default="1HZ10V", help="Símbolo del subyacente (ej: 1HZ10V, R_100)")
    ap.add_argument("--count", type=int, default=90000, help="Cantidad de ticks a descargar")
    ap.add_argument("--out-dir", default=None, help="Directorio de salida (default: exports/<symbol>_<timestamp>)")
    ap.add_argument("--pause", type=float, default=0.3, help="Pausa entre batches (segundos)")
    args = ap.parse_args()

    run_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(args.out_dir or f"exports/{args.symbol}_{run_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    logger.info("⏳ Descargando %d ticks de %s...", args.count, args.symbol)
    ticks = asyncio.run(fetch_ticks(args.symbol, args.count, args.pause))
    logger.info("✅ Descargados %d ticks", len(ticks))

    if not ticks:
        logger.error("❌ No se obtuvieron ticks. Verifica DERIV_TOKEN en .env y el símbolo.")
        return

    jsonl_path = out_dir / f"ticks_{args.symbol}.jsonl"
    csv_path = out_dir / f"ticks_{args.symbol}.csv"
    TickExporter.to_jsonl(ticks, jsonl_path)
    TickExporter.to_csv(ticks, csv_path)

    logger.info("📁 Exportado:")
    logger.info("   JSONL: %s", jsonl_path)
    logger.info("   CSV:   %s", csv_path)
    logger.info("   Rango: %s → %s", ticks[0].epoch, ticks[-1].epoch)
    logger.info("   Duración real: %.1f min", (ticks[-1].epoch - ticks[0].epoch) / 60)


if __name__ == "__main__":
    main()