# src/backtest/formatter.py
from __future__ import annotations

from datetime import UTC, datetime

from dautomata.backtest.models import BacktestReport, SweepReport
from dautomata.metrics.streaks import TradePoint, analyze, StreakStats, StreakBucket


def _trades_to_points(report: BacktestReport) -> list[TradePoint]:
    """Convierte trades del reporte a TradePoints para análisis de rachas."""
    strategy_name = report.strategy
    symbol = report.config.get("symbol", "UNKNOWN")
    points = []
    for t in report.trades:
        points.append(TradePoint(
            trade_id=f"bt_{t.entry_idx}_{t.exit_idx}",
            symbol=symbol,
            strategy=strategy_name,
            round_id=str(t.round_id) if t.round_id is not None else None,
            result=t.result,
            stake=t.stake,
            pnl=t.pnl,
            settled_at=datetime.fromtimestamp(float(t.exit_epoch), UTC),
        ))
    return points


def _format_streak_table(summary: list[StreakStats]) -> str:
    lines = [
        "📈 MÉTRICAS DE RACHAS (STREAKS)",
        "-" * 65,
        f"  {'Tipo':<8} {'Rachas':>7} {'MaxLen':>7} {'AvgLen':>8} {'Mediana':>8} "
        f"{'WR Decisivo':>12} {'PnL Total':>12}",
        "-" * 65,
    ]
    for s in summary:
        wr = f"{s.win_rate_decisive:.1%}" if s.win_rate_decisive is not None else "N/A"
        lines.append(
            f"  {s.result:<8} {s.streaks:>7} {s.max_length:>7} {s.mean_length:>8.1f} "
            f"{s.median_length:>8.1f} {wr:>12} ${s.pnl_total:>11,.2f}"
        )
    return "\n".join(lines)


def _format_streak_histogram(distribution: list[StreakBucket]) -> str:
    if not distribution:
        return ""
    lines = [
        "",
        "📊 DISTRIBUCIÓN DE LONGITUDES DE RACHA",
        "-" * 50,
        f"  {'Tipo':<8} {'Longitud':>9} {'Frecuencia':>11} {'% Rachas':>9}",
        "-" * 50,
    ]
    for b in distribution:
        bar = "█" * min(int(b.pct_of_streaks / 2), 20)
        lines.append(
            f"  {b.result:<8} {b.length:>9} {b.count:>11} {b.pct_of_streaks:>8.1f}% {bar}"
        )
    return "\n".join(lines)


def format_single_report(report: BacktestReport) -> str:
    if report.error:
        return f"❌ ERROR: {report.error}"

    p = report.performance

    # Análisis de rachas DESACUPLADO del motor
    streak_summary: list[StreakStats] = []
    streak_distribution: list[StreakBucket] = []
    if report.trades:
        points = _trades_to_points(report)
        analysis = analyze(points=points, group_by="global", draws="ignore")
        streak_summary = analysis.summary
        streak_distribution = analysis.distribution

    lines = [
        "=" * 70,
        f"📊 BACKTEST REPORT: {report.strategy} | {report.config['symbol']}",
        "=" * 70,
        "",
        "💰 PERFORMANCE GENERAL",
        "-" * 40,
        f"  Capital Inicial:   ${p.initial_capital:>12,.2f}",
        f"  Balance Final:     ${p.final_balance:>12,.2f}",
        f"  Net PnL:           ${p.net_pnl:>12,.2f} ({p.roi_pct:+.2f}%)",
        f"  Profit Factor:     {p.profit_factor:>12.3f}",
        f"  Expectancy/Trade:  ${p.expectancy_per_trade:>12.4f}",
        f"  Win Rate:          {p.win_rate:>12.2%} ({p.wins}W/{p.losses}L/{p.draws}D)",
        f"  Max Drawdown:      ${p.max_drawdown_abs:>12,.2f} ({p.max_drawdown_pct:.2f}%)",
        "",
        _format_streak_table(streak_summary),
        _format_streak_histogram(streak_distribution),
        "",
        f"🔄 RONDAS: {report.rounds.total_rounds} total | "
        f"{report.rounds.rounds_won}W / {report.rounds.rounds_lost}L / {report.rounds.rounds_flat}F",
        f"🛑 Stop Reason: {report.stop_reason}",
        "=" * 70,
    ]
    return "\n".join(lines)

def format_sweep_report(sweep: SweepReport) -> str:
    """Formatea tabla de sweep con columnas alineadas y métricas de rachas."""
    lines = [
        "=" * 95,
        f"📊 SWEEP REPORT: {sweep.strategy} | {sweep.symbol} | {sweep.n_ticks} ticks",
        "=" * 95,
        f"{'Dur':>4} {'Inv':>4} {'Trades':>7} {'WinRate':>8} {'NetPnL':>10} "
        f"{'PF':>7} {'MaxDD%':>8} {'MaxLossStrk':>12} {'Stop':>20}",
        "-" * 95,
    ]
    for r in sweep.rows:
        # max_loss_streak puede no existir en SweepRow si no se añadió al modelo;
        # usar getattr con fallback seguro
        mls = getattr(r, "max_loss_streak", "-")
        lines.append(
            f"{r.duration:>4} {str(r.inverted_signal):>5} {r.total_trades:>7} "
            f"{r.win_rate:>7.1%} ${r.net_pnl:>9.2f} {r.profit_factor:>7.2f} "
            f"{r.max_drawdown_pct:>7.2f}% {str(mls):>12} {r.stop_reason:>20}"
        )

    if sweep.best_by_net_pnl:
        b = sweep.best_by_net_pnl
        lines.extend([
            "-" * 95,
            f"🏆 MEJOR: dur={b.duration} inv={b.inverted_signal} "
            f"PnL=${b.net_pnl:.2f} WR={b.win_rate:.1%} PF={b.profit_factor:.2f}",
        ])

    lines.extend(["=" * 95, f"⚠️  {sweep.caveat}"])
    return "\n".join(lines)