"""Carga y saneamiento de ticks. Fuentes: JSONL/CSV (TickExporter) o API Deriv (async)."""
from __future__ import annotations

import asyncio
import csv
import logging
import math
from pathlib import Path
from typing import List, Optional, Tuple

from derivpy import Tick

from dautomata.backtest.models import DataSummary

logger = logging.getLogger(__name__)


def prepare_ticks(ticks: List[Tick], symbol: str = "") -> Tuple[List[Tick], DataSummary]:
    """Ordena por epoch, elimina duplicados y reporta gaps. Determinista e idempotente."""
    ordered = sorted(ticks, key=lambda t: t.epoch)
    clean: List[Tick] = []
    dupes = 0
    max_gap = 0.0
    gaps5 = 0
    for t in ordered:
        if clean and t.epoch == clean[-1].epoch:
            dupes += 1
            continue
        if clean:
            gap = float(t.epoch - clean[-1].epoch)
            max_gap = max(max_gap, gap)
            if gap > 5:
                gaps5 += 1
        clean.append(t)
    summary = DataSummary(
        symbol=symbol or (clean[0].symbol if clean else ""),
        n_ticks=len(clean),
        first_epoch=float(clean[0].epoch) if clean else 0.0,
        last_epoch=float(clean[-1].epoch) if clean else 0.0,
        duplicates_removed=dupes, max_gap_seconds=max_gap, gaps_over_5s=gaps5,
    )
    if dupes:
        logger.warning("prepare_ticks: %d epochs duplicados eliminados", dupes)
    if gaps5:
        logger.warning("prepare_ticks: %d gaps > 5s (max %.0fs)", gaps5, max_gap)
    return clean, summary


def load_ticks_jsonl(filepath: str | Path) -> List[Tick]:
    ticks: List[Tick] = []
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                ticks.append(Tick.model_validate_json(line))
    return ticks


def load_ticks_csv(filepath: str | Path) -> List[Tick]:
    ticks: List[Tick] = []
    with open(filepath, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ticks.append(Tick.model_validate(row))
    return ticks


def load_ticks_file(filepath: str | Path) -> List[Tick]:
    p = Path(filepath)
    if p.suffix.lower() == ".jsonl":
        return load_ticks_jsonl(p)
    if p.suffix.lower() == ".csv":
        return load_ticks_csv(p)
    raise ValueError(f"Extensión no soportada: {p.suffix}")


async def fetch_ticks(symbol: str, count: Optional[int] = 5000, pause: float = 0.3) -> List[Tick]:
    """Descarga hasta `count` ticks. None => default 5000 (defensa ante CLIs que pasan None)."""
    if count is None:
        count = 5000
    if count < 1:
        raise ValueError(f"count debe ser >= 1 (recibido: {count})")
    
    from derivpy import MarketDataClient
    client = MarketDataClient()
    try:
        await client.connect()
        all_ticks: List[Tick] = []
        if count > 1000:
            batches = math.ceil(count / 1000)
            end = "latest"
            for _ in range(batches):
                batch_size = min(1000, count - len(all_ticks))
                ts, _ = await client.get_ticks(symbol=symbol, count=batch_size, end=end)
                if not ts:
                    break
                all_ticks = ts + all_ticks
                end = ts[0].epoch - 1
                await asyncio.sleep(pause)
        else:
            all_ticks, _ = await client.get_ticks(symbol=symbol, count=count)
        return sorted(all_ticks, key=lambda t: t.epoch)
    finally:
        await client.disconnect()