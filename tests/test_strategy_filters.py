import pytest
from pydantic import ValidationError

from dautomata.filters.config import FilterSpec, FiltersConfig, StrategyFilterChain


def _cfg():
    return FiltersConfig(
        global_chain=[FilterSpec(name="trend_regime")],
        per_strategy={
            "shannon_entropy": StrategyFilterChain(mode="replace",
                chain=[FilterSpec(name="saturated_prob_gate", params={"max_prob": 0.95})]),
            "z_score_reversion": StrategyFilterChain(mode="extend",
                chain=[FilterSpec(name="momentum_confirmation_gate")]),
        },
    )


def test_fallback_global_sin_estrategia():
    assert [s.name for s in _cfg().resolve(None)] == ["trend_regime"]


def test_replace_solo_cadena_propia():
    assert [s.name for s in _cfg().resolve("shannon_entropy")] == ["saturated_prob_gate"]


def test_extend_compone_global_mas_propia():
    assert [s.name for s in _cfg().resolve("z_score_reversion")] == ["trend_regime", "momentum_confirmation_gate"]


def test_estrategia_sin_cadena_propia_usa_global():
    assert [s.name for s in _cfg().resolve("tick_imbalance")] == ["trend_regime"]


def test_mode_invalido_fail_fast():
    with pytest.raises(ValidationError):
        StrategyFilterChain(mode="merge", chain=[])


def test_factory_estrategia_desconocida_fail_fast(tmp_path):
    from dautomata.filters.factory import load_filters_config
    (tmp_path / "engine.yaml").write_text("strategy_filters:\n  no_existe:\n    chain: []\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="desconocidas"):
        load_filters_config(config_root=tmp_path)