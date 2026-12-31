from __future__ import annotations

import asyncio

import pytest
from derivpy import Tick
from pydantic import ValidationError

from dautomata.utils.tick_fetcher import TickRangeSpec, fetch_ticks

E0 = 1_700_000_000


def universe(n: int) -> list[Tick]:
    return [Tick(symbol="1HZ100V", epoch=E0 + i, quote=100.0 + i * 0.01) for i in range(n)]


class FakeClient:
    def __init__(self, ticks: list[Tick], frozen: bool = False) -> None:
        self.u = ticks
        self.frozen = frozen          # ignora end/start -> simula API sin progreso
        self.calls: list[dict[str, object]] = []
        self.connected = False
        self.disconnected = False

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.disconnected = True

    async def get_ticks(self, symbol: str, *, count: int = 10,
                        end: str | int = "latest", start: int | None = None):
        self.calls.append({"count": count, "end": end, "start": start})
        if self.frozen:
            return self.u[:count], 2
        if start is not None:
            return [t for t in self.u if t.epoch >= start][:count], 2
        hi = self.u[-1].epoch if end == "latest" else int(end)
        return [t for t in self.u if t.epoch <= hi][-count:], 2


def run(coro):
    return asyncio.run(coro)


# --------------------- resolución / validación ---------------------

def test_defaults_legacy():
    s = TickRangeSpec()
    assert s.mode == "last_n" and s.target == 5000


def test_modos():
    assert TickRangeSpec(to_epoch=E0).mode == "backward_from"
    assert TickRangeSpec(from_epoch=E0).mode == "forward_from"
    assert TickRangeSpec(from_epoch=E0, to_epoch=E0 + 10).mode == "interval"


def test_from_mayor_que_to_rechazado():
    with pytest.raises(ValidationError, match="no puede ser mayor"):
        TickRangeSpec(from_epoch=E0 + 10, to_epoch=E0)


def test_triple_combinacion_rechazada():
    with pytest.raises(ValidationError, match="ambigua"):
        TickRangeSpec(from_epoch=E0, to_epoch=E0 + 10, count=5)


@pytest.mark.parametrize("bad", [0, -1])
def test_count_invalido(bad):
    with pytest.raises(ValidationError):
        TickRangeSpec(count=bad)


# --------------------- descarga ---------------------

def test_legacy_posicional_sigue_funcionando():
    c = FakeClient(universe(2500))
    t = run(fetch_ticks("1HZ100V", 5000, 0.0, client=c))
    assert len(t) == 2500 and t[0].epoch == E0 and t[-1].epoch == E0 + 2499


def test_last_n_pagina():
    c = FakeClient(universe(4000))
    t = run(fetch_ticks("1HZ100V", 1500, 0.0, client=c))
    assert len(t) == 1500
    assert t[-1].epoch == E0 + 3999 and t[0].epoch == E0 + 2500
    assert [x["count"] for x in c.calls] == [1000, 500]


def test_backward_from_to_epoch():
    c = FakeClient(universe(3000))
    t = run(fetch_ticks("1HZ100V", 300, 0.0, to_epoch=E0 + 1200, client=c))
    assert len(t) == 300
    assert t[0].epoch == E0 + 901 and t[-1].epoch == E0 + 1200


def test_forward_from_from_epoch():
    c = FakeClient(universe(3000))
    t = run(fetch_ticks("1HZ100V", 250, 0.0, from_epoch=E0 + 100, client=c))
    assert len(t) == 250
    assert t[0].epoch == E0 + 100 and t[-1].epoch == E0 + 349


def test_forward_pagina_hacia_adelante():
    c = FakeClient(universe(3000))
    t = run(fetch_ticks("1HZ100V", 1500, 0.0, from_epoch=E0 + 100, client=c))
    assert len(t) == 1500 and t[0].epoch == E0 + 100 and t[-1].epoch == E0 + 1599
    assert [x["count"] for x in c.calls] == [1000, 500]


def test_intervalo_cerrado_inclusivo():
    c = FakeClient(universe(1000))
    t = run(fetch_ticks("1HZ100V", None, 0.0,
                        from_epoch=E0 + 50, to_epoch=E0 + 150, max_ticks=10_000, client=c))
    assert len(t) == 101
    assert t[0].epoch == E0 + 50 and t[-1].epoch == E0 + 150


def test_intervalo_respeta_max_ticks():
    c = FakeClient(universe(5000))
    t = run(fetch_ticks("1HZ100V", None, 0.0,
                        from_epoch=E0, to_epoch=E0 + 4999, max_ticks=200, client=c))
    assert len(t) == 200 and t[-1].epoch == E0 + 4999


def test_sin_progreso_no_cuelga():
    c = FakeClient(universe(4000), frozen=True)
    t = run(fetch_ticks("1HZ100V", 3000, 0.0, client=c))
    assert len(t) == 1000 and len(c.calls) == 2


def test_client_inyectado_no_se_desconecta():
    c = FakeClient(universe(100))
    run(fetch_ticks("1HZ100V", 50, 0.0, client=c))
    assert c.connected is False and c.disconnected is False


def test_orden_ascendente_y_sin_duplicados():
    c = FakeClient(universe(3000))
    t = run(fetch_ticks("1HZ100V", 2500, 0.0, client=c))
    ep = [x.epoch for x in t]
    assert ep == sorted(set(ep))


# --------------------- parser CLI ---------------------

def test_cli_alias_n_y_epochs():
    from dautomata.cli import build_parser
    a = build_parser().parse_args(
        ["fetch", "-s", "1HZ100V", "-n", "100", "--to-epoch", str(E0)]
    )
    assert a.count == 100 and a.to_epoch == E0 and a.from_epoch is None


def test_cli_alias_start_end_epoch():
    from dautomata.cli import build_parser
    a = build_parser().parse_args(
        ["fetch", "--start-epoch", str(E0), "--end-epoch", str(E0 + 10)]
    )
    assert a.from_epoch == E0 and a.to_epoch == E0 + 10 and a.count is None

def test_reintenta_ante_error_transitorio(monkeypatch):
    import dautomata.utils.tick_fetcher as tf
    from derivpy.exceptions import DerivAPIError

    class Flaky(FakeClient):
        def __init__(self, ticks, fails):
            super().__init__(ticks)
            self.fails = fails

        async def get_ticks(self, symbol, *, count=10, end="latest", start=None):
            if self.fails > 0:
                self.fails -= 1
                raise DerivAPIError("InternalServerError", "internal server error")
            return await super().get_ticks(symbol, count=count, end=end, start=start)

    async def _no_sleep(_): return None
    monkeypatch.setattr(tf.asyncio, "sleep", _no_sleep)

    c = Flaky(universe(2000), fails=2)
    t = run(fetch_ticks("1HZ100V", 1500, 0.0, client=c))
    assert len(t) == 1500 and c.fails == 0


def test_error_no_transitorio_no_se_reintenta(monkeypatch):
    import dautomata.utils.tick_fetcher as tf
    from derivpy.exceptions import DerivAPIError

    class BadSymbol(FakeClient):
        async def get_ticks(self, symbol, *, count=10, end="latest", start=None):
            self.calls.append({})
            raise DerivAPIError("InvalidSymbol", "unknown symbol")

    c = BadSymbol(universe(100))
    with pytest.raises(DerivAPIError):
        run(fetch_ticks("NOPE", 100, 0.0, client=c))
    assert len(c.calls) == 1        # un solo intento, sin backoff


def test_backtest_fetch_delega_al_compartido(monkeypatch):
    import dautomata.utils.tick_fetcher as tf
    from dautomata.backtest.data import fetch_ticks as bt_fetch

    seen = {}

    async def fake(symbol, count, pause, **kw):
        seen.update(symbol=symbol, count=count, pause=pause)
        return universe(10)

    monkeypatch.setattr(tf, "fetch_ticks", fake)
    out = run(bt_fetch("1HZ100V", None, 0.0))
    assert len(out) == 10 and seen["count"] == 5000   # None => 5000 preservado


def test_backtest_fetch_count_invalido():
    from dautomata.backtest.data import fetch_ticks as bt_fetch
    with pytest.raises(ValueError):
        run(bt_fetch("1HZ100V", 0, 0.0))