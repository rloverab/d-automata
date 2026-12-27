"""Métricas de rachas (streaks) de victorias/derrotas consecutivas.

Módulo puro: sin I/O, sin dependencias de broker ni de CouchDB. Opera sobre
`TradePoint` normalizados (fuente agnóstica: CouchDB en vivo o archivos de
backtest) y produce modelos Pydantic v2 inmutables, listos para consola o
exportación CSV/JSONL.

Convenciones analíticas (documentadas para auditoría):
  - Orden: tiempo de LIQUIDACIÓN del trade (`exit_epoch`; fallback `created_at`),
    con desempate determinista por `trade_id`. Con concurrencia > 1, el orden de
    guardado no es necesariamente el orden de liquidación.
  - Draws: política configurable (`ignore|break|loss`). Default `ignore`: el draw
    reembolsa el stake y no interrumpe ni extiende rachas (coherente con
    `decisive_win_rate` del motor de backtest).
  - `win_rate_decisive` excluye draws SIEMPRE, independientemente de la política.
  - La última racha de cada grupo queda marcada `open_at_end=True`: está
    censurada a la derecha (podría extenderse con el próximo trade).
"""
from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
from statistics import mean, median
from typing import TYPE_CHECKING, Any, Literal, Sequence

from pydantic import BaseModel, ConfigDict, Field

if TYPE_CHECKING:  # solo para tipado; en runtime se usa duck-typing (desacople de CouchDB)
    from dautomata.db.models import TradeRecord

Outcome = Literal["win", "loss", "draw"]
DrawPolicy = Literal["ignore", "break", "loss"]
GroupBy = Literal["global", "symbol", "strategy", "symbol_strategy", "round"]

GROUP_BY_CHOICES: tuple[str, ...] = ("global", "symbol", "strategy", "symbol_strategy", "round")
DRAW_POLICY_CHOICES: tuple[str, ...] = ("ignore", "break", "loss")
_KIND_ORDER = {"win": 0, "loss": 1}


# --------------------------------------------------------------------------- #
# Modelos de entrada
# --------------------------------------------------------------------------- #
class TradePoint(BaseModel):
    """Trade mínimo normalizado para análisis de rachas (fuente agnóstica)."""
    model_config = ConfigDict(frozen=True)

    trade_id: str | None = None
    symbol: str = "UNKNOWN"
    strategy: str = "unknown"
    round_id: str | None = None
    result: Outcome
    stake: float = 0.0
    pnl: float = 0.0
    is_cooldown: bool = False
    settled_at: datetime


# --------------------------------------------------------------------------- #
# Modelos de salida (inmutables, serializables)
# --------------------------------------------------------------------------- #
class StreakRun(BaseModel):
    """Una racha: secuencia maximal de trades decisivos con el mismo resultado."""
    model_config = ConfigDict(frozen=True)

    group_by: str
    group: str
    streak_index: int = Field(ge=1)          # 1-based, cronológico dentro del grupo
    result: Literal["win", "loss"]
    length: int = Field(ge=1)
    start_trade_no: int = Field(ge=1)        # ordinal decisivo dentro del grupo
    end_trade_no: int = Field(ge=1)
    start_trade_id: str | None = None
    end_trade_id: str | None = None
    start_time: str | None = None            # ISO-8601 UTC
    end_time: str | None = None
    elapsed_seconds: float | None = None
    stake_total: float = 0.0
    pnl_total: float = 0.0
    open_at_end: bool = False                # racha vigente al cierre de la muestra


class StreakStats(BaseModel):
    """Agregados por (grupo, resultado). Se emite fila incluso con 0 rachas."""
    model_config = ConfigDict(frozen=True)

    group_by: str
    group: str
    result: Literal["win", "loss"]
    decisive_trades: int = 0
    wins: int = 0
    losses: int = 0
    win_rate_decisive: float | None = None   # excluye draws siempre
    streaks: int = 0
    trades_in_streaks: int = 0
    max_length: int = 0
    mean_length: float = 0.0
    median_length: float = 0.0
    longest_start_time: str | None = None
    longest_end_time: str | None = None
    longest_pnl: float = 0.0
    pnl_total: float = 0.0


class StreakBucket(BaseModel):
    """Histograma: frecuencia de rachas por longitud (grupo, resultado)."""
    model_config = ConfigDict(frozen=True)

    group_by: str
    group: str
    result: Literal["win", "loss"]
    length: int = Field(ge=1)
    count: int = Field(ge=1)
    pct_of_streaks: float = 0.0


class StreakAnalysis(BaseModel):
    """Resultado completo del análisis (detalle + agregados + distribución)."""
    model_config = ConfigDict(frozen=True)

    runs: list[StreakRun] = Field(default_factory=list)
    summary: list[StreakStats] = Field(default_factory=list)
    distribution: list[StreakBucket] = Field(default_factory=list)


# --------------------------------------------------------------------------- #
# Normalización de fuentes
# --------------------------------------------------------------------------- #
def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def point_from_db(trade: "TradeRecord") -> TradePoint:
    """Normaliza un TradeRecord de CouchDB (duck-typing: no importa db en runtime)."""
    settled = (
        datetime.fromtimestamp(float(trade.exit_epoch), UTC)
        if trade.exit_epoch is not None
        else _as_utc(trade.created_at)
    )
    return TradePoint(
        trade_id=trade.id,
        symbol=trade.symbol,
        strategy=trade.strategy,
        round_id=trade.round_id,
        result=trade.result,
        stake=float(trade.stake),
        pnl=float(trade.profit),
        is_cooldown=bool(getattr(trade, "is_cooldown", False)),
        settled_at=settled,
    )


def _first_present(row: dict[str, Any], *keys: str) -> Any:
    for k in keys:
        v = row.get(k)
        if v is not None and v != "":
            return v
    return None


def point_from_row(
    row: dict[str, Any],
    default_symbol: str = "UNKNOWN",
    default_strategy: str = "unknown",
) -> TradePoint:
    """Normaliza una fila de archivo JSONL/CSV.

    Soporta ambos esquemas del repo:
      - Export CouchDB (`DbTradeExporter`): `profit`, `_id`, `created_at`, ...
      - Export backtest (`TradeExporter`/`BacktestTrade`): `pnl`, `exit_epoch`, ...
        (sin symbol/strategy: se toman de los argumentos CLI o de los defaults).
    Lanza ValueError si la fila no tiene resultado o tiempo resoluble.
    """
    result = str(row.get("result", "")).strip().lower()
    if result not in ("win", "loss", "draw"):
        raise ValueError(f"resultado inválido: {row.get('result')!r}")

    epoch = _first_present(row, "exit_epoch")
    created = _first_present(row, "created_at")
    if epoch is not None:
        settled = datetime.fromtimestamp(float(epoch), UTC)
    elif created is not None:
        settled = _as_utc(datetime.fromisoformat(str(created).replace("Z", "+00:00")))
    else:
        raise ValueError("fila sin exit_epoch ni created_at")

    pnl = _first_present(row, "pnl", "profit")
    stake = _first_present(row, "stake")
    trade_id = _first_present(row, "_id", "id", "contract_id")
    round_id = _first_present(row, "round_id")

    return TradePoint(
        trade_id=str(trade_id) if trade_id is not None else None,
        symbol=str(_first_present(row, "symbol") or default_symbol),
        strategy=str(_first_present(row, "strategy") or default_strategy),
        round_id=str(round_id) if round_id is not None else None,
        result=result,  # type: ignore[arg-type]
        stake=float(stake) if stake is not None else 0.0,
        pnl=float(pnl) if pnl is not None else 0.0,
        settled_at=settled,
    )


# --------------------------------------------------------------------------- #
# Orden y agrupación
# --------------------------------------------------------------------------- #
def sort_points(points: Sequence[TradePoint]) -> list[TradePoint]:
    """Orden determinista por liquidación; desempate por trade_id."""
    return sorted(points, key=lambda p: (p.settled_at, p.trade_id or ""))


def group_key(p: TradePoint, group_by: GroupBy) -> str:
    if group_by == "global":
        return "ALL"
    if group_by == "symbol":
        return p.symbol
    if group_by == "strategy":
        return p.strategy
    if group_by == "symbol_strategy":
        return f"{p.symbol}|{p.strategy}"
    return p.round_id or "NO_ROUND"  # round


def group_points(points: Sequence[TradePoint], group_by: GroupBy) -> dict[str, list[TradePoint]]:
    """Agrupa preservando el orden de primera aparición (determinista)."""
    groups: dict[str, list[TradePoint]] = {}
    for p in points:
        groups.setdefault(group_key(p, group_by), []).append(p)
    return groups


# --------------------------------------------------------------------------- #
# Algoritmo de rachas
# --------------------------------------------------------------------------- #
def compute_runs(
    points: Sequence[TradePoint],
    group_by: str,
    group: str,
    draws: DrawPolicy = "ignore",
) -> list[StreakRun]:
    """Extrae rachas maximales de un grupo ya ordenado.

    Política de draws:
      - ignore: transparentes (no rompen ni extienden; no consumen ordinal).
      - break:  cierran la racha vigente (el draw actúa como separador).
      - loss:   se tratan como derrota (conservador para riesgo).
    """
    runs: list[StreakRun] = []
    buf: list[TradePoint] = []
    kind: str | None = None
    streak_index = 0
    decisive_no = 0
    run_start_no = 0

    def flush(open_at_end: bool = False) -> None:
        nonlocal buf, kind, streak_index
        if not buf:
            return
        streak_index += 1
        first, last = buf[0], buf[-1]
        runs.append(StreakRun(
            group_by=group_by,
            group=group,
            streak_index=streak_index,
            result=kind,  # type: ignore[arg-type]
            length=len(buf),
            start_trade_no=run_start_no,
            end_trade_no=run_start_no + len(buf) - 1,
            start_trade_id=first.trade_id,
            end_trade_id=last.trade_id,
            start_time=first.settled_at.isoformat(),
            end_time=last.settled_at.isoformat(),
            elapsed_seconds=round((last.settled_at - first.settled_at).total_seconds(), 3),
            stake_total=round(sum(p.stake for p in buf), 4),
            pnl_total=round(sum(p.pnl for p in buf), 4),
            open_at_end=open_at_end,
        ))
        buf = []
        kind = None

    for p in points:
        result = p.result
        if result == "draw":
            if draws == "ignore":
                continue
            if draws == "break":
                flush()
                continue
            result = "loss"  # draws == "loss"
        decisive_no += 1
        if result != kind:
            flush()
            kind = result
            run_start_no = decisive_no
        buf.append(p)
    flush(open_at_end=True)
    return runs


def summarize_runs(
    runs: Sequence[StreakRun],
    points: Sequence[TradePoint],
    group_by: str,
    group: str,
) -> list[StreakStats]:
    """Agregados por resultado para un grupo (muestra completa, sin filtrar)."""
    wins = sum(1 for p in points if p.result == "win")
    losses = sum(1 for p in points if p.result == "loss")
    decisive = wins + losses
    wr = round(wins / decisive, 4) if decisive else None

    out: list[StreakStats] = []
    for kind in ("win", "loss"):
        kr = [r for r in runs if r.result == kind]
        lengths = [r.length for r in kr]
        longest = max(kr, key=lambda r: r.length) if kr else None  # 1er máx. cronológico
        out.append(StreakStats(
            group_by=group_by,
            group=group,
            result=kind,  # type: ignore[arg-type]
            decisive_trades=decisive,
            wins=wins,
            losses=losses,
            win_rate_decisive=wr,
            streaks=len(kr),
            trades_in_streaks=sum(lengths),
            max_length=max(lengths) if lengths else 0,
            mean_length=round(mean(lengths), 3) if lengths else 0.0,
            median_length=float(median(lengths)) if lengths else 0.0,
            longest_start_time=longest.start_time if longest else None,
            longest_end_time=longest.end_time if longest else None,
            longest_pnl=longest.pnl_total if longest else 0.0,
            pnl_total=round(sum(r.pnl_total for r in kr), 4),
        ))
    return out


def length_distribution(
    runs: Sequence[StreakRun],
    group_by: str,
    group: str,
) -> list[StreakBucket]:
    """Histograma de longitudes por resultado (orden: win, loss; luego longitud)."""
    counts: Counter[tuple[str, int]] = Counter((r.result, r.length) for r in runs)
    totals: Counter[str] = Counter(r.result for r in runs)
    return [
        StreakBucket(
            group_by=group_by,
            group=group,
            result=kind,  # type: ignore[arg-type]
            length=length,
            count=count,
            pct_of_streaks=round(100.0 * count / totals[kind], 2),
        )
        for (kind, length), count in sorted(
            counts.items(), key=lambda kv: (_KIND_ORDER[kv[0][0]], kv[0][1])
        )
    ]


def analyze(
    points: Sequence[TradePoint],
    group_by: GroupBy = "symbol_strategy",
    draws: DrawPolicy = "ignore",
) -> StreakAnalysis:
    """Pipeline completo: ordena, agrupa y calcula detalle + agregados + histograma."""
    ordered = sort_points(points)
    runs: list[StreakRun] = []
    summary: list[StreakStats] = []
    distribution: list[StreakBucket] = []
    for group, pts in group_points(ordered, group_by).items():
        gruns = compute_runs(pts, group_by, group, draws)
        runs.extend(gruns)
        summary.extend(summarize_runs(gruns, pts, group_by, group))
        distribution.extend(length_distribution(gruns, group_by, group))
    return StreakAnalysis(runs=runs, summary=summary, distribution=distribution)