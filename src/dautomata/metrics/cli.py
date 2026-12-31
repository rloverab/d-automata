"""CLI de métricas compartida: `dauto metrics streaks` y `python -m metrics streaks`.

Fuentes soportadas:
  - CouchDB (default): trades en vivo/paper persistidos por TradingEngine.
  - `--trades-file`: JSONL/CSV exportados por `dauto export` (esquema CouchDB)
    o por backtest (`*_trades.jsonl/csv`, esquema BacktestTrade). Permite
    análisis offline sin credenciales de DB.

Salida:
  - Consola: tabla de rachas (detalle) + resumen por grupo + racha vigente.
  - Archivos (`--format csv|jsonl|both`): detalle, resumen y distribución de
    longitudes, con el mismo estilo de naming que `dauto export`.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Sequence

from dautomata.exporters.json_formats import normalize_format
from dautomata.metrics.exporter import MetricsExporter
from dautomata.metrics.streaks import (
    DRAW_POLICY_CHOICES,
    GROUP_BY_CHOICES,
    StreakRun,
    StreakStats,
    TradePoint,
    analyze,
    point_from_db,
    point_from_row,
)

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# Argumentos
# --------------------------------------------------------------------------- #
def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("--min-length debe ser >= 1")
    return n


def add_arguments(ap: argparse.ArgumentParser) -> None:
    """Registra los argumentos de `metrics streaks` en cualquier parser."""
    ap.add_argument("-s", "--symbol", default=None,
                    help="Filtra por símbolo (default: todos). En archivos de backtest "
                         "sin columna symbol, se usa como valor por defecto.")
    ap.add_argument("--strategy", default=None,
                    help="Filtra por nombre canónico de estrategia (default: todas). "
                         "En archivos de backtest sin columna strategy, se usa como valor por defecto.")
    ap.add_argument("--trades-file", default=None, metavar="RUTA",
                    help="JSONL/CSV de trades (export de CouchDB o de backtest). "
                         "Si se omite, lee de CouchDB según .env.")
    ap.add_argument("--group-by", choices=list(GROUP_BY_CHOICES), default="symbol_strategy",
                    help="Agrupación de las rachas (default: symbol_strategy). "
                         "'round' agrupa por round_id (rachas intra-ronda).")
    ap.add_argument("--draws", choices=list(DRAW_POLICY_CHOICES), default="ignore",
                    help="Política de empates: ignore (transparente, default), "
                         "break (rompe la racha) o loss (cuenta como derrota).")
    ap.add_argument("--min-length", type=_positive_int, default=1, metavar="N",
                    help="Longitud mínima para la tabla de DETALLE (default: 1). "
                         "Los agregados siempre usan la muestra completa.")
    ap.add_argument("--format", choices=["table", "csv", "jsonl", "both", "json", "json-min", "json-compact"],
                    default="both",
                    help="table=solo consola; csv/jsonl/both intactos; json/json-min nuevos.")
    ap.add_argument("--dir", default="exports/metrics",
                    help="Directorio de exportación (default: exports/metrics).")
    ap.add_argument("--include-cooldown", action="store_true",
                    help="Incluye los trades virtuales de cooldown (por defecto se omiten).")
    ap.add_argument("--cooldown-only", action="store_true",
                    help="Analiza SOLO los trades virtuales de cooldown.")

# --------------------------------------------------------------------------- #
# Carga de datos
# --------------------------------------------------------------------------- #
def _load_from_db(symbol: str | None, include_cooldown: bool = False, cooldown_only: bool = False) -> tuple[list[TradePoint], str]:
    # Imports perezosos: el modo --trades-file no requiere couchdb3 ni credenciales.
    from dautomata.config.settings import settings
    from dautomata.db.manager import create_manager_from_settings
    from dautomata.db.trade_store import TradeStore

    try:
        manager = create_manager_from_settings(settings)
        store = TradeStore(db_name=settings.DB_NAME, manager=manager)
        trades = store.get_all_trades(symbol=symbol, include_cooldown=include_cooldown, cooldown_only=cooldown_only)
    except Exception as exc:
        raise RuntimeError(
            f"No se pudo leer CouchDB ({exc}). Verifica .env (DB_CONN_*, DB_NAME) "
            f"y que la base exista ('dauto db --init'), o usa --trades-file."
        ) from exc
    return [point_from_db(t) for t in trades], f"CouchDB '{settings.DB_NAME}'"


def _load_from_file(path: str | Path, symbol: str | None, strategy: str | None) -> tuple[list[TradePoint], str]:
    file = Path(path)
    if not file.exists():
        raise FileNotFoundError(f"Archivo de trades no encontrado: {file}")

    rows: list[dict] = []
    if file.suffix.lower() == ".jsonl":
        with open(file, encoding="utf-8") as f:
            rows = [json.loads(line) for line in f if line.strip()]
    elif file.suffix.lower() == ".csv":
        with open(file, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    else:
        raise ValueError(f"Extensión no soportada: {file.suffix} (usa .jsonl o .csv)")

    points: list[TradePoint] = []
    skipped = 0
    for row in rows:
        try:
            points.append(point_from_row(
                row,
                default_symbol=symbol or "UNKNOWN",
                default_strategy=strategy or "unknown",
            ))
        except (ValueError, TypeError, KeyError):
            skipped += 1
    if skipped:
        logger.warning("⚠️ %d filas omitidas por resultado/tiempo inválido en %s", skipped, file.name)
    return points, f"archivo {file}"


# --------------------------------------------------------------------------- #
# Render de consola (stdlib, sin dependencias nuevas)
# --------------------------------------------------------------------------- #
def _render_table(headers: Sequence[str], rows: Sequence[Sequence[str]], right: Sequence[int] = ()) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    right_set = set(right)

    def fmt(cells: Sequence[str]) -> str:
        return "  ".join(
            c.rjust(widths[i]) if i in right_set else c.ljust(widths[i])
            for i, c in enumerate(cells)
        ).rstrip()

    lines = [fmt(headers), "  ".join("-" * w for w in widths)]
    lines.extend(fmt(r) for r in rows)
    return "\n".join(lines)


def _fmt_ts(iso: str | None, fmt: str = "%m-%d %H:%M:%S") -> str:
    if not iso:
        return "—"
    return datetime.fromisoformat(iso).strftime(fmt)


def _runs_table(runs: Sequence[StreakRun]) -> str:
    headers = ["GROUP", "#", "KIND", "LEN", "TRADES", "START (UTC)", "END (UTC)", "PNL"]
    rows = []
    for r in runs:
        trades_no = str(r.start_trade_no) if r.length == 1 else f"{r.start_trade_no}-{r.end_trade_no}"
        kind = r.result + ("*" if r.open_at_end else "")
        rows.append([
            r.group, str(r.streak_index), kind, str(r.length), trades_no,
            _fmt_ts(r.start_time), _fmt_ts(r.end_time), f"{r.pnl_total:+.2f}",
        ])
    return _render_table(headers, rows, right=(1, 3, 4, 7))


def _summary_table(stats: Sequence[StreakStats]) -> str:
    headers = ["GROUP", "KIND", "RUNS", "MAX", "MEAN", "MED", "LONGEST (UTC)", "PNL SUM"]
    rows = []
    for s in stats:
        window = (
            f"{_fmt_ts(s.longest_start_time, '%m-%d %H:%M')} → {_fmt_ts(s.longest_end_time, '%m-%d %H:%M')}"
            if s.max_length else "—"
        )
        rows.append([
            s.group, s.result, str(s.streaks), str(s.max_length),
            f"{s.mean_length:.2f}", f"{s.median_length:.1f}", window, f"{s.pnl_total:+.2f}",
        ])
    return _render_table(headers, rows, right=(2, 3, 4, 5, 7))


# --------------------------------------------------------------------------- #
# Orquestación
# --------------------------------------------------------------------------- #
def run(args: argparse.Namespace) -> None:
    include_cd = getattr(args, "include_cooldown", False)
    cooldown_only = getattr(args, "cooldown_only", False)
    
    if args.trades_file:
        points, source = _load_from_file(args.trades_file, args.symbol, args.strategy)
        if cooldown_only:
            points = [p for p in points if p.is_cooldown]
        elif not include_cd:
            points = [p for p in points if not p.is_cooldown]
    else:
        points, source = _load_from_db(args.symbol, include_cooldown=include_cd,
                                       cooldown_only=cooldown_only)

    if args.strategy:
        points = [p for p in points if p.strategy == args.strategy]

    if not points:
        print("ℹ️ Sin trades para los filtros dados. Nada que analizar.")
        return

    analysis = analyze(points, group_by=args.group_by, draws=args.draws)
    detail = [r for r in analysis.runs if r.length >= args.min_length]

    wins = sum(1 for p in points if p.result == "win")
    losses = sum(1 for p in points if p.result == "loss")
    draws = sum(1 for p in points if p.result == "draw")
    decisive = wins + losses
    wr = f"{wins / decisive:.2%}" if decisive else "n/a"

    print(f"\n📈 Rachas de victorias/derrotas — fuente: {source}")
    print(f"   Trades: {len(points)} | wins {wins} · losses {losses} · draws {draws} | WR decisiva: {wr}")
    print(f"   Agrupación: {args.group_by} | draws: {args.draws} | "
          f"símbolo: {args.symbol or 'ALL'} | estrategia: {args.strategy or 'ALL'}\n")

    if detail:
        print(f"RACHAS (detalle, min-length={args.min_length})")
        print(_runs_table(detail))
        print("   * racha vigente al cierre de la muestra (censurada a la derecha)\n")
    else:
        print("RACHAS: sin rachas que cumplan el filtro (¿solo draws o min-length alto?)\n")

    print("RESUMEN POR GRUPO (muestra completa)")
    seen_groups: set[str] = set()
    for s in analysis.summary:
        if s.group in seen_groups:
            continue
        seen_groups.add(s.group)
        wr_g = f"{s.win_rate_decisive:.2%}" if s.win_rate_decisive is not None else "n/a"
        print(f"   {s.group}: {s.decisive_trades} decisivos ({s.wins}W/{s.losses}L), WR {wr_g}")
    print(_summary_table(analysis.summary))

    # Racha vigente por grupo (indicador operativo: cooldown / loss-streak inverter)
    for r in analysis.runs:
        if r.open_at_end:
            print(f"   ⏳ Racha actual en {r.group}: {r.length}× {r.result} "
                  f"desde {_fmt_ts(r.start_time)} (PNL {r.pnl_total:+.2f})")

    # Heurística i.i.d. solo como referencia, con advertencia explícita de supuestos.
    for s in analysis.summary:
        if s.result != "loss" or s.max_length < 2 or s.decisive_trades < 20 or s.win_rate_decisive is None:
            continue
        q = 1.0 - s.win_rate_decisive
        expected = s.decisive_trades * s.win_rate_decisive * (q ** s.max_length)
        observed = sum(1 for r in analysis.runs
                       if r.group == s.group and r.result == "loss" and r.length >= s.max_length)
        print(f"   ℹ️ {s.group}: máx. derrotas consecutivas = {s.max_length}. Bajo supuesto i.i.d. "
              f"(WR={s.win_rate_decisive:.2%}) se esperaban ≈ {expected:.2f} rachas ≥ {s.max_length}; "
              f"observadas: {observed}. Supuesto solo de referencia: regímenes de volatilidad, cooldown y matriz "
              f"de recuperación inducen dependencia; no extrapolar a probabilidad futura.")

    if args.format == "table":
        return

    out_dir = Path(args.dir)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    scope = args.symbol or "ALL"
    if args.strategy:
        scope += f"_{args.strategy}"
    datasets = {
        "streaks_runs": detail,
        "streaks_summary": analysis.summary,
        "streaks_dist": analysis.distribution,
    }
    for name, rows in datasets.items():
        base = out_dir / f"{name}_{scope}_{stamp}"
        if args.format in ("both", "jsonl"):
            MetricsExporter.to_jsonl(rows, base.with_suffix(".jsonl"))
            logger.info("📄 %s (%d filas)", base.with_suffix(".jsonl"), len(rows))
        if args.format in ("both", "csv"):
            MetricsExporter.to_csv(rows, base.with_suffix(".csv"))
            logger.info("📊 %s (%d filas)", base.with_suffix(".csv"), len(rows))
        fmt = normalize_format(args.format)
        if fmt in ("json", "json-min"):
            MetricsExporter.to_json(rows, base.with_suffix(".json"), minified=(fmt == "json-min"))
            logger.info("🧾 %s (%d filas)", base.with_suffix(".json"), len(rows))
    print(f"📁 Exportado en: {out_dir.resolve()}")