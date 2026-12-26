"""Tests de métricas de rachas: lógica pura, normalización, exportación y CLI offline."""
from __future__ import annotations

import argparse
import csv
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from dautomata.metrics import cli as metrics_cli
from dautomata.metrics.exporter import MetricsExporter
from dautomata.metrics.streaks import (
    TradePoint,
    analyze,
    compute_runs,
    group_points,
    length_distribution,
    point_from_db,
    point_from_row,
    sort_points,
)

E0 = 1_700_000_000


def pt(result, i, *, pnl=None, stake=1.0, symbol="1HZ10V", strategy="shannon_entropy",
       round_id=None, tid=None):
    default_pnl = {"win": 0.9, "loss": -1.0, "draw": 0.0}[result]
    return TradePoint(
        trade_id=tid or f"t{i:03d}", symbol=symbol, strategy=strategy, round_id=round_id,
        result=result, stake=stake, pnl=default_pnl if pnl is None else pnl,
        settled_at=datetime.fromtimestamp(E0 + i, UTC),
    )


def seq(results, **kw):
    return [pt(r, i, **kw) for i, r in enumerate(results)]


# --------------------------------------------------------------------------- #
# Algoritmo
# --------------------------------------------------------------------------- #
def test_rachas_basicas():
    runs = compute_runs(seq(["win", "win", "loss", "loss", "loss", "win"]), "global", "ALL")
    assert [(r.result, r.length) for r in runs] == [("win", 2), ("loss", 3), ("win", 1)]
    assert [r.streak_index for r in runs] == [1, 2, 3]
    assert (runs[1].start_trade_no, runs[1].end_trade_no) == (3, 5)
    assert runs[1].pnl_total == pytest.approx(-3.0)
    assert runs[1].stake_total == pytest.approx(3.0)
    assert runs[1].start_trade_id == "t002" and runs[1].end_trade_id == "t004"
    assert runs[-1].open_at_end is True
    assert all(not r.open_at_end for r in runs[:-1])


def test_draws_ignore_es_transparente():
    runs = compute_runs(seq(["win", "draw", "win"]), "global", "ALL", draws="ignore")
    assert [(r.result, r.length) for r in runs] == [("win", 2)]
    assert (runs[0].start_trade_no, runs[0].end_trade_no) == (1, 2)  # el draw no consume ordinal
    assert runs[0].stake_total == pytest.approx(2.0)  # solo stakes decisivos


def test_draws_break_rompe_racha():
    runs = compute_runs(seq(["win", "draw", "win"]), "global", "ALL", draws="break")
    assert [(r.result, r.length) for r in runs] == [("win", 1), ("win", 1)]


def test_draws_loss_cuenta_como_derrota():
    runs = compute_runs(seq(["win", "draw", "loss"]), "global", "ALL", draws="loss")
    assert [(r.result, r.length) for r in runs] == [("win", 1), ("loss", 2)]


def test_vacio_y_solo_draws():
    a = analyze([])
    assert a.runs == [] and a.summary == [] and a.distribution == []
    a = analyze(seq(["draw", "draw"]))
    assert a.runs == [] and a.distribution == []
    assert [(s.result, s.streaks, s.max_length) for s in a.summary] == [("win", 0, 0), ("loss", 0, 0)]
    assert a.summary[0].decisive_trades == 0 and a.summary[0].win_rate_decisive is None


def test_agrupacion_symbol_strategy():
    points = seq(["win", "win"], symbol="1HZ10V") + seq(["loss", "loss"], symbol="R_100")
    a = analyze(points, group_by="symbol_strategy")
    assert {r.group for r in a.runs} == {"1HZ10V|shannon_entropy", "R_100|shannon_entropy"}
    assert all(r.length == 2 for r in a.runs)
    g = group_points(points, "symbol")
    assert list(g.keys()) == ["1HZ10V", "R_100"]  # orden de primera aparición


def test_agrupacion_round():
    points = [pt("loss", 0, round_id="r1"), pt("loss", 1, round_id="r1"),
              pt("loss", 2, round_id="r2"), pt("win", 3, round_id="r2")]
    a = analyze(points, group_by="round")
    assert [(r.group, r.result, r.length) for r in a.runs] == [
        ("r1", "loss", 2), ("r2", "loss", 1), ("r2", "win", 1)]


def test_resumen_y_win_rate_excluye_draws():
    points = seq(["win", "win", "loss", "loss", "loss", "draw", "win"])
    a = analyze(points, group_by="global")
    by_kind = {s.result: s for s in a.summary}
    assert by_kind["loss"].max_length == 3
    assert by_kind["loss"].streaks == 1
    assert by_kind["win"].max_length == 2 and by_kind["win"].streaks == 2
    assert by_kind["win"].mean_length == pytest.approx(1.5)
    assert by_kind["win"].median_length == 1.5
    assert by_kind["loss"].decisive_trades == 6
    assert by_kind["loss"].win_rate_decisive == pytest.approx(0.5)  # 3W/3L, draw excluido
    assert by_kind["loss"].longest_pnl == pytest.approx(-3.0)
    assert by_kind["loss"].longest_start_time is not None


def test_distribucion():
    runs = compute_runs(seq(["win", "win", "loss", "win", "win", "loss", "loss"]), "global", "ALL")
    dist = length_distribution(runs, "global", "ALL")
    wins = {(b.length, b.count) for b in dist if b.result == "win"}
    losses = {(b.length, b.count) for b in dist if b.result == "loss"}
    assert wins == {(2, 2)} and losses == {(1, 1), (2, 1)}  # rachas: W2, L1, W2, L2
    assert sum(b.pct_of_streaks for b in dist if b.result == "win") == pytest.approx(100.0)


def test_orden_determinista_por_liquidacion_e_id():
    a = pt("win", 5, tid="b")
    b = pt("loss", 5, tid="a")
    c = pt("win", 1, tid="z")
    ordered = sort_points([a, b, c])
    assert [p.trade_id for p in ordered] == ["z", "a", "b"]


def test_min_length_no_altera_agregados():
    points = seq(["win", "loss", "loss", "loss", "win"])
    a = analyze(points, group_by="global")
    detail = [r for r in a.runs if r.length >= 2]
    assert [r.length for r in detail] == [3]
    loss_stats = next(s for s in a.summary if s.result == "loss")
    assert loss_stats.streaks == 1 and loss_stats.max_length == 3  # muestra completa


# --------------------------------------------------------------------------- #
# Normalización de fuentes
# --------------------------------------------------------------------------- #
def test_point_from_db_exit_epoch_y_fallback_created_at():
    trade = SimpleNamespace(id="trade-2026-12-0001", symbol="1HZ10V", strategy="shannon_entropy",
                            round_id="round-1", result="win", stake=3.22, profit=2.91,
                            exit_epoch=E0 + 10, created_at=datetime.fromtimestamp(E0, UTC))
    p = point_from_db(trade)
    assert p.pnl == 2.91 and p.trade_id == "trade-2026-12-0001"
    assert p.settled_at == datetime.fromtimestamp(E0 + 10, UTC)

    trade.exit_epoch = None
    assert point_from_db(trade).settled_at == datetime.fromtimestamp(E0, UTC)


def test_point_from_row_esquema_backtest():
    row = {"result": "loss", "pnl": -3.22, "stake": 3.22, "exit_epoch": E0 + 64.0,
           "round_id": 1, "direction": "CALL"}
    p = point_from_row(row, default_symbol="1HZ10V", default_strategy="shannon_entropy")
    assert p.symbol == "1HZ10V" and p.strategy == "shannon_entropy"
    assert p.pnl == -3.22 and p.round_id == "1" and p.trade_id is None


def test_point_from_row_esquema_couchdb_csv():
    row = {"_id": "trade-2026-12-0002", "result": "win", "profit": "2.91", "stake": "3.22",
           "exit_epoch": "", "created_at": "2026-12-18T14:03:11+00:00",
           "symbol": "1HZ10V", "strategy": "shannon_entropy", "round_id": "round-9"}
    p = point_from_row(row)
    assert p.trade_id == "trade-2026-12-0002" and p.pnl == 2.91
    assert p.settled_at == datetime(2026, 12, 18, 14, 3, 11, tzinfo=UTC)


def test_point_from_row_invalida():
    with pytest.raises(ValueError):
        point_from_row({"result": "tie", "exit_epoch": E0})
    with pytest.raises(ValueError):
        point_from_row({"result": "win"})


# --------------------------------------------------------------------------- #
# Exportación
# --------------------------------------------------------------------------- #
def test_exporter_csv_jsonl_roundtrip(tmp_path):
    a = analyze(seq(["win", "win", "loss", "loss", "loss", "win"]), group_by="global")
    csv_path = tmp_path / "sub" / "runs.csv"
    jsonl_path = tmp_path / "sub" / "runs.jsonl"
    MetricsExporter.to_csv(a.runs, csv_path)
    MetricsExporter.to_jsonl(a.runs, jsonl_path)

    with open(csv_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 3 and rows[1]["result"] == "loss" and rows[1]["length"] == "3"
    assert "pnl_total" in rows[0] and "open_at_end" in rows[0]

    lines = [json.loads(x) for x in jsonl_path.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 3 and lines[1]["pnl_total"] == pytest.approx(-3.0)
    assert lines[-1]["open_at_end"] is True


def test_exporter_vacio(tmp_path):
    MetricsExporter.to_csv([], tmp_path / "empty.csv")
    assert not (tmp_path / "empty.csv").exists()  # paridad con DbTradeExporter
    MetricsExporter.to_jsonl([], tmp_path / "empty.jsonl")
    assert (tmp_path / "empty.jsonl").read_text() == ""


# --------------------------------------------------------------------------- #
# CLI offline (sin CouchDB)
# --------------------------------------------------------------------------- #
def _parse(argv):
    parser = argparse.ArgumentParser(prog="dauto")
    sub = parser.add_subparsers(dest="command")
    m = sub.add_parser("metrics")
    msub = m.add_subparsers(dest="metric", required=True)
    s = msub.add_parser("streaks")
    metrics_cli.add_arguments(s)
    return parser.parse_args(["metrics", "streaks", *argv])


def test_cli_jsonl_backtest_end_to_end(tmp_path, capsys):
    trades = [
        {"result": r, "pnl": 0.9 if r == "win" else -1.0, "stake": 1.0,
         "exit_epoch": E0 + 10 * i, "round_id": 1}
        for i, r in enumerate(["win", "win", "loss", "loss", "loss", "draw", "win"])
    ]
    f = tmp_path / "shannon_entropy_dur5_trades.jsonl"
    f.write_text("\n".join(json.dumps(t) for t in trades), encoding="utf-8")

    args = _parse(["--trades-file", str(f), "--symbol", "1HZ10V", "--strategy", "shannon_entropy",
                   "--group-by", "global", "--format", "both", "--dir", str(tmp_path / "out")])
    metrics_cli.run(args)
    out = capsys.readouterr().out
    assert "RACHAS" in out and "RESUMEN POR GRUPO" in out and "Racha actual" in out

    out_dir = tmp_path / "out"
    for name in ("streaks_runs", "streaks_summary", "streaks_dist"):
        assert list(out_dir.glob(f"{name}_*.csv")), name
        assert list(out_dir.glob(f"{name}_*.jsonl")), name
    runs_csv = next(out_dir.glob("streaks_runs_*.csv"))
    with open(runs_csv, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert [r["length"] for r in rows] == ["2", "3", "1"]  # draw ignorado


def test_cli_csv_couchdb_export_y_min_length(tmp_path, capsys):
    f = tmp_path / "trades.csv"
    with open(f, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["_id", "result", "profit", "stake", "exit_epoch",
                                           "created_at", "symbol", "strategy"])
        w.writeheader()
        for i, r in enumerate(["win", "loss", "loss", "loss", "win"]):
            w.writerow({"_id": f"t{i}", "result": r, "profit": 0.9 if r == "win" else -1.0,
                        "stake": 1.0, "exit_epoch": E0 + i, "created_at": "",
                        "symbol": "1HZ10V", "strategy": "shannon_entropy"})
    args = _parse(["--trades-file", str(f), "--min-length", "2", "--format", "csv",
                   "--dir", str(tmp_path / "out")])
    metrics_cli.run(args)
    out = capsys.readouterr().out
    assert "min-length=2" in out
    runs_csv = next((tmp_path / "out").glob("streaks_runs_*.csv"))
    with open(runs_csv, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert [r["length"] for r in rows] == ["3"]  # detalle filtrado
    summary_csv = next((tmp_path / "out").glob("streaks_summary_*.csv"))
    with open(summary_csv, newline="", encoding="utf-8") as fh:
        srows = {r["result"]: r for r in csv.DictReader(fh)}
    assert srows["win"]["streaks"] == "2"  # agregados con muestra completa


def test_cli_sin_trades(tmp_path, capsys):
    f = tmp_path / "empty.jsonl"
    f.write_text("", encoding="utf-8")
    metrics_cli.run(_parse(["--trades-file", str(f), "--format", "table"]))
    assert "Sin trades" in capsys.readouterr().out


def test_cli_archivo_inexistente(tmp_path):
    with pytest.raises(FileNotFoundError):
        metrics_cli.run(_parse(["--trades-file", str(tmp_path / "nope.jsonl")]))