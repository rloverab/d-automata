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
    """Valida estructura y resolución, no los nombres concretos (que son knobs de tuning)."""
    cfg = load_ensemble_config(profile=PROFILE)
    assert cfg is not None and len(cfg.strategies) >= 1
    assert cfg.tie_policy in ("veto", "priority", "confidence", "last_known")
    assert cfg.duration_policy in ("winner", "min", "max", "median", "mode", "reject_spread")
    for entry in cfg.strategies:
        assert isinstance(load_filters(profile=PROFILE, strategy=entry.name), list)
    # Cadena propia estable en el perfil (no depende del ensemble elegido).
    names = [type(f).__name__ for f in load_filters(profile=PROFILE, strategy="shannon_entropy")]
    assert "SaturatedProbGate" in names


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