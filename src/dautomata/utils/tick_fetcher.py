"""Descarga de histórico de ticks de Deriv (últimos N, rango por epoch, o intervalo).

Uso CLI:  dauto fetch -s 1HZ100V -n 5000
          dauto fetch -s 1HZ100V --to-epoch 1700000000 -n 3000
          dauto fetch -s 1HZ100V --from-epoch 1700000000 -n 3000
          dauto fetch -s 1HZ100V --from-epoch 1700000000 --to-epoch 1700003600

Requiere .env con DERIV_TOKEN y DERIV_APP_ID.
"""
from __future__ import annotations

import argparse
import asyncio
import logging
from datetime import datetime
from pathlib import Path
from typing import Final, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, model_validator

from derivpy import DerivAPIError, DerivConnectionError, MarketDataClient, Tick

from dautomata.exporters.ticks import TickExporter

logger = logging.getLogger(__name__)

DEFAULT_COUNT: Final[int] = 5000
BATCH_SIZE: Final[int] = 1000
HARD_CAP: Final[int] = 500_000

FetchMode = Literal["last_n", "backward_from", "forward_from", "interval"]


class _TicksClient(Protocol):
    """Contrato mínimo del cliente (permite inyección en tests sin red)."""

    async def connect(self) -> None: ...
    async def disconnect(self) -> None: ...
    async def get_ticks(
        self, symbol: str, *, count: int, end: str | int = "latest", start: int | None = None
    ) -> tuple[list[Tick], int]: ...


class TickRangeSpec(BaseModel):
    """Resuelve y valida la combinación (--count, --from-epoch, --to-epoch).

    Fail-fast: el CLI no arranca una descarga con una combinación ambigua.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    count: int | None = Field(default=None, ge=1, le=HARD_CAP)
    from_epoch: int | None = Field(default=None, ge=1)
    to_epoch: int | None = Field(default=None, ge=1)
    max_ticks: int = Field(default=HARD_CAP, ge=1, le=HARD_CAP)

    @model_validator(mode="after")
    def _validate_combination(self) -> TickRangeSpec:
        if self.from_epoch is not None and self.to_epoch is not None:
            if self.from_epoch > self.to_epoch:
                raise ValueError(
                    f"--from-epoch ({self.from_epoch}) no puede ser mayor que "
                    f"--to-epoch ({self.to_epoch})."
                )
            if self.count is not None:
                raise ValueError(
                    "Combinación ambigua: --from-epoch + --to-epoch ya delimitan el rango; "
                    "no añadas --count/-n. Elige: (a) --to-epoch + --count (N hacia atrás), "
                    "(b) --from-epoch + --count (N hacia adelante), o (c) --from-epoch + --to-epoch."
                )
        return self

    @property
    def mode(self) -> FetchMode:
        if self.from_epoch is not None and self.to_epoch is not None:
            return "interval"
        if self.from_epoch is not None:
            return "forward_from"
        if self.to_epoch is not None:
            return "backward_from"
        return "last_n"

    @property
    def target(self) -> int:
        """Número de ticks a pedir (en intervalo, actúa como tope de seguridad)."""
        if self.mode == "interval":
            return self.max_ticks
        return self.count if self.count is not None else DEFAULT_COUNT

_TRANSIENT_CODES: Final[frozenset[str]] = frozenset({
    "InternalServerError", "InternalError", "ServerError",
    "RateLimit", "ServiceUnavailable", "Timeout", "UnknownError",
})


def _is_transient(exc: BaseException) -> bool:
    """Errores reintentables: red/timeouts y fallos internos del backend de Deriv."""
    if isinstance(exc, (DerivConnectionError, asyncio.TimeoutError, ConnectionError)):
        return True
    if isinstance(exc, DerivAPIError):
        blob = f"{getattr(exc, 'code', '')} {exc}"
        return any(code in blob for code in _TRANSIENT_CODES)
    return False


async def _get_ticks_retry(
    client: _TicksClient,
    *,
    symbol: str,
    count: int,
    end: str | int = "latest",
    start: int | None = None,
    attempts: int = 4,
    base_delay: float = 1.0,
) -> list[Tick]:
    """get_ticks con backoff exponencial SOLO ante errores transitorios.

    Errores de configuración (símbolo inválido, token, permisos) se propagan de
    inmediato: reintentarlos no los arregla y oculta el problema real.
    """
    for i in range(attempts):
        try:
            ts, _pip = await client.get_ticks(
                symbol=symbol, count=count, end=end, start=start
            )
            return ts
        except Exception as exc:
            if not _is_transient(exc) or i == attempts - 1:
                raise
            delay = base_delay * (2 ** i)
            logger.warning(
                "get_ticks falló (transitorio): %s — reintento %d/%d en %.1fs",
                exc, i + 1, attempts - 1, delay,
            )
            await asyncio.sleep(delay)
    raise RuntimeError("agotados los reintentos de get_ticks")  # inalcanzable

async def _fetch_backward(
    client: _TicksClient, symbol: str, spec: TickRangeSpec, pause: float
) -> list[Tick]:
    """Pagina hacia atrás desde `to_epoch` (o 'latest'). Sirve last_n/backward_from/interval."""
    target = spec.target
    floor = spec.from_epoch
    end: str | int = spec.to_epoch if spec.to_epoch is not None else "latest"
    acc: list[Tick] = []
    seen: set[int] = set()
    max_iters = target // BATCH_SIZE + 10

    for _ in range(max_iters):
        if len(acc) >= target:
            break
        batch = min(BATCH_SIZE, target - len(acc))
        ts = await _get_ticks_retry(client, symbol=symbol, count=batch, end=end)
        if not ts:
            break
        new = [t for t in ts if t.epoch not in seen]
        if not new:
            logger.warning("Paginación sin progreso (epochs repetidos); cortando descarga.")
            break
        seen.update(t.epoch for t in new)
        acc = new + acc
        oldest = min(t.epoch for t in new)
        if floor is not None and oldest <= floor:
            break
        end = oldest - 1
        await asyncio.sleep(pause)
    return acc


async def _fetch_forward(
    client: _TicksClient, symbol: str, spec: TickRangeSpec, pause: float
) -> list[Tick]:
    """Pagina hacia adelante desde `from_epoch` usando el parámetro `start` de la API."""
    start = spec.from_epoch
    if start is None:  # pragma: no cover - invariante del modo
        raise ValueError("forward_from requiere from_epoch")
    target = spec.target
    acc: list[Tick] = []
    seen: set[int] = set()
    max_iters = target // BATCH_SIZE + 10

    for _ in range(max_iters):
        if len(acc) >= target:
            break
        batch = min(BATCH_SIZE, target - len(acc))
        ts = await _get_ticks_retry(client, symbol=symbol, count=batch, start=start)
        if not ts:
            break
        new = [t for t in ts if t.epoch not in seen and t.epoch >= start]
        if not new:
            logger.warning("Paginación hacia adelante sin progreso; cortando descarga.")
            break
        seen.update(t.epoch for t in new)
        acc = acc + new
        start = max(t.epoch for t in new) + 1
        await asyncio.sleep(pause)
    return acc


def _normalize(ticks: list[Tick], spec: TickRangeSpec) -> list[Tick]:
    """Deduplica por epoch, ordena ascendente y recorta al rango/objetivo pedido."""
    uniq = {t.epoch: t for t in ticks}
    out = [uniq[e] for e in sorted(uniq)]
    if spec.from_epoch is not None:
        out = [t for t in out if t.epoch >= spec.from_epoch]
    if spec.to_epoch is not None:
        out = [t for t in out if t.epoch <= spec.to_epoch]
    if spec.mode == "forward_from":
        return out[: spec.target]
    return out[-spec.target :]


async def fetch_ticks(
    symbol: str,
    count: int | None = None,
    pause: float = 0.3,
    *,
    from_epoch: int | None = None,
    to_epoch: int | None = None,
    max_ticks: int = HARD_CAP,
    client: _TicksClient | None = None,
) -> list[Tick]:
    """Descarga histórico paginado. Retrocompatible: fetch_ticks(sym, 5000, 0.3).

    `client` permite inyectar un doble de pruebas (sin red ni credenciales).
    """
    spec = TickRangeSpec(
        count=count, from_epoch=from_epoch, to_epoch=to_epoch, max_ticks=max_ticks
    )
    owns_client = client is None
    cli: _TicksClient = client if client is not None else MarketDataClient()
    try:
        if owns_client:
            await cli.connect()
        logger.info(
            "Descarga %s | modo=%s | objetivo=%d | from=%s to=%s",
            symbol, spec.mode, spec.target, spec.from_epoch, spec.to_epoch,
        )
        raw = (
            await _fetch_forward(cli, symbol, spec, pause)
            if spec.mode == "forward_from"
            else await _fetch_backward(cli, symbol, spec, pause)
        )
        return _normalize(raw, spec)
    finally:
        if owns_client:
            await cli.disconnect()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    ap = argparse.ArgumentParser(description="Descarga ticks de Deriv y los exporta a JSONL/CSV")
    ap.add_argument("--symbol", default="1HZ10V")
    ap.add_argument("-c", "-n", "--count", type=int, default=None)
    ap.add_argument("--from-epoch", "--start-epoch", dest="from_epoch", type=int, default=None)
    ap.add_argument("--to-epoch", "--end-epoch", dest="to_epoch", type=int, default=None)
    ap.add_argument("--max-ticks", type=int, default=200_000)
    ap.add_argument("--out-dir", default=None)
    ap.add_argument("--pause", type=float, default=0.3)
    args = ap.parse_args()

    run_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(args.out_dir or f"exports/{args.symbol}_{run_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    ticks = asyncio.run(
        fetch_ticks(
            args.symbol, args.count, args.pause,
            from_epoch=args.from_epoch, to_epoch=args.to_epoch, max_ticks=args.max_ticks,
        )
    )
    if not ticks:
        logger.error("❌ No se obtuvieron ticks. Verifica DERIV_TOKEN en .env y el símbolo.")
        return

    TickExporter.to_jsonl(ticks, out_dir / f"ticks_{args.symbol}.jsonl")
    TickExporter.to_csv(ticks, out_dir / f"ticks_{args.symbol}.csv")
    logger.info("✅ %d ticks | rango %s → %s", len(ticks), ticks[0].epoch, ticks[-1].epoch)


if __name__ == "__main__":
    main()