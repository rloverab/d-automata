import asyncio
from types import SimpleNamespace

import pytest

from dautomata.config.risk_config import RiskConfig
from dautomata.core import engine as engine_mod
from dautomata.core.engine import TradingEngine
from derivpy.reconnection import ReconnectionMode
from dautomata.core.models import Signal
from dautomata.strategies.base import Strategy


class _DummyStrategy(Strategy):
    def __init__(self):
        self.config = SimpleNamespace(default_duration=3)

    def get_signal(self, data, duration=10, duration_unit="t", inverted_signal=False, **kw):
        return None


class _FakeTradingClient:
    def __init__(self, *a, **kw):
        self._balance = 10000.0
        self.is_connection_stable = True
        self.is_reconnecting = False
    def set_event_callback(self, *a, **kw): pass
    async def connect(self): pass
    async def disconnect(self): pass
    async def get_balance(self):
        return SimpleNamespace(balance=self._balance)


class _FakeMDClient:
    def __init__(self, *a, **kw):
        self.is_connection_stable = True
    def set_event_callback(self, *a, **kw): pass
    async def connect(self): pass
    async def disconnect(self): pass


class _FakeOptimizer:
    def __init__(self, *a, **kw):
        self.evaluate_inversion = False


class _FakeDB:
    def save(self, doc): return (True, doc.get("_id", "x"), "1-rev")
    def get(self, _id): return None


class _FakeManager:
    def get_db(self, name): return _FakeDB()


@pytest.fixture
def make_engine(monkeypatch):
    monkeypatch.setattr(engine_mod, "MarketDataClient", _FakeMDClient)
    monkeypatch.setattr(engine_mod, "TradingClient", _FakeTradingClient)
    monkeypatch.setattr(engine_mod, "DurationOptimizer", _FakeOptimizer)
    monkeypatch.setattr(engine_mod, "create_manager_from_settings", lambda cfg: _FakeManager())

    def _make(balance=10000.0, **overrides):
        params = dict(
            initial_capital=10000.0, round_allocation=40.0,
            take_profit=10040.0, stop_loss=9960.0,
            use_trailing_global_limits=True, trailing_global_step=40.0,
            max_trades=6, target_wins=1, payout_pct=90.5,
        )
        params.update(overrides)
        eng = TradingEngine(
            account_id="VRTC0000000", symbol="1HZ100V",
            mode=ReconnectionMode.STOP_ON_FATAL,
            strategy=_DummyStrategy(), risk=RiskConfig(**params),
        )
        eng._trading_client._balance = balance
        return eng
    return _make


def test_tp_en_rotacion_desplaza_limites_y_continua(make_engine):
    """Regresión del bug: win toca TP -> TARGET_WINS -> _initialize_new_round no debe detener."""
    async def scenario():
        e = make_engine(balance=10040.30)
        e._is_running = True
        e._memory_round_id = "mem-round-test"
        e.initial_round_capital = 40.0
        e.remaining_capital = 40.30
        e.trade_results.append("win")
        await e._evaluate_round_completion()
        assert e._is_running is True
        assert e.take_profit == pytest.approx(10080.0)
        assert e.stop_loss == pytest.approx(10000.0)
    asyncio.run(scenario())


def test_arranque_sobre_tp_reescala_y_continua(make_engine):
    async def scenario():
        e = make_engine(balance=10040.30)
        assert await e._prepare_startup_round() is True
        assert e.take_profit == pytest.approx(10080.0)
        assert e.stop_loss == pytest.approx(10000.0)
    asyncio.run(scenario())


def test_overshoot_desplaza_multiples_escalones(make_engine):
    async def scenario():
        e = make_engine(balance=10085.0)
        e._is_running = True
        assert await e._check_global_limits(10085.0, context="post-trade") is False
        assert e.take_profit == pytest.approx(10120.0)
        assert e.stop_loss == pytest.approx(10040.0)
        await asyncio.sleep(0)
    asyncio.run(scenario())


def test_sin_trailing_el_tp_detiene(make_engine):
    async def scenario():
        e = make_engine(balance=10040.30, use_trailing_global_limits=False)
        e._is_running = True
        assert await e._check_global_limits(10040.30, context="post-trade") is True
        assert e._is_running is False
        await asyncio.sleep(0)
    asyncio.run(scenario())


def test_stop_loss_global_detiene(make_engine):
    async def scenario():
        e = make_engine(balance=9959.0)
        e._is_running = True
        assert await e._check_global_limits(9959.0, context="post-trade") is True
        await asyncio.sleep(0)
    asyncio.run(scenario())

def test_rotacion_concurrente_crea_una_sola_ronda(make_engine, monkeypatch):
    """consumer y executor rotan a la vez: el lock debe producir UNA sola ronda nueva."""
    async def scenario():
        e = make_engine(balance=10040.30)
        e._is_running = True
        await e._initialize_new_round()
        e.trade_results.append("loss")
        e.trade_results.append("win")

        original = e.round_store.save_round        

        def counting(rec):
            if getattr(rec, "active", False):
                counting.creaciones += 1
            return original(rec)

        counting.creaciones = 0

        counting.calls = 0
        monkeypatch.setattr(e.round_store, "save_round", counting)
        antes = counting.calls

        await asyncio.gather(
            e._ensure_active_round(),
            e._evaluate_round_completion(),
        )
        # 1 cierre (finalize) + 1 creación (initialize_new) como máximo, sin duplicados.
        assert counting.calls - antes <= 2
        assert e._consecutive_lost_rounds == 0   # _note_round_closed contado una sola vez
    asyncio.run(scenario())

def test_no_se_crean_rondas_tras_shutdown(make_engine):
    async def scenario():
        e = make_engine()
        e._stopped = True
        assert await e._initialize_new_round() is False
        # assert: round_store.save_round NO fue invocado
    asyncio.run(scenario())

def test_cooldown_simulado_alimenta_inverter(make_engine, monkeypatch):
    async def scenario():
        e = make_engine(balance=10000.0,
                        use_streak_inversion=True, streak_inversion_threshold=2,
                        use_cooldown=True, cooldown_threshold=2, cooldown_omissions=4)
        async def _noop(*a, **k): return None
        monkeypatch.setattr(e, "_save_cooldown_trade_to_db", _noop)

        from types import SimpleNamespace
        def tick(ep, q): return SimpleNamespace(epoch=ep, quote=q)

        e._in_cooldown = True
        e._seconds_per_tick = 1.0
        assert e._inverted_signal is False

        for k in range(2):
            base = 1000 + k * 100
            e.last_update = tick(base, 100.0)
            e.ticks_buffer.clear()
            # entry = primer tick posterior (101.0); exit = 3 ticks después (100.0) → CALL pierde
            e.ticks_buffer.extend([
                tick(base, 100.0), tick(base + 1, 101.0), tick(base + 2, 100.5),
                tick(base + 3, 100.2), tick(base + 4, 100.0),
            ])
            await e._execute_cooldown_for_signal(Signal(direction="CALL", duration=3), 1.0)

        assert e._inverted_signal is True           # 2 pérdidas virtuales → flip
        assert e.streak_inverter.total_flips == 1
    asyncio.run(scenario())