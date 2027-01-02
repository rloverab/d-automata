import pytest
from derivpy import Tick

from dautomata.cli import build_parser
from dautomata.core.ensemble import build_ensemble, load_ensemble_config
from dautomata.filters.factory import load_filters

E0 = 1_700_000_000
PROFILE = "v100_test_4"


def test_cli_trade_acepta_comas():
    a = build_parser().parse_args(["trade", "--strategy", "z_score_reversion,momentum_pullback_five", "--profile", PROFILE])
    assert a.strategy == "z_score_reversion,momentum_pullback_five"


def test_cli_backtest_acepta_comas():
    a = build_parser().parse_args(["backtest", "--strategy", "z_score_reversion,momentum_pullback_five", "--profile", PROFILE])
    assert "," in a.strategy


def test_cli_duplicadas_fail_fast():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["trade", "--strategy", "z_score_reversion,z_score_reversion"])


def test_perfil_4_ensemble_y_filtros():
    cfg = load_ensemble_config(profile=PROFILE)
    assert cfg is not None and [s.name for s in cfg.strategies] == ["z_score_reversion", "momentum_pullback_five"]
    assert cfg.tie_policy == "priority" and cfg.duration_policy == "median"
    assert [f.__class__.__name__ for f in load_filters(profile=PROFILE, strategy="shannon_entropy")] == ["SaturatedProbGate"]
    assert [f.__class__.__name__ for f in load_filters(profile=PROFILE, strategy="z_score_reversion")] == ["MomentumConfirmationGate"]
    assert load_filters(profile=PROFILE, strategy="tick_imbalance") == []


def test_ensemble_determinismo_secuencial():
    cfg = load_ensemble_config(profile=PROFILE)
    ens = build_ensemble(cfg, profile=PROFILE)
    snap = tuple(Tick(symbol="1HZ100V", epoch=E0 + i, quote=100.0 + i * 0.01) for i in range(300))
    a = ens.evaluate(snap, ctx={"round_step": 0, "consecutive_lost_rounds": 0, "in_cooldown": False}, inverted_signal=False)
    b = ens.evaluate(snap, ctx={"round_step": 0, "consecutive_lost_rounds": 0, "in_cooldown": False}, inverted_signal=False)
    assert (a is None) == (b is None)
    if a is not None:
        assert (a.direction, a.duration) == (b.direction, b.duration)
    ens.close()