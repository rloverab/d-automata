# src/strategies/__init__.py
"""Registro canónico de estrategias: clave YAML → (Strategy, Config)."""
from pydantic import BaseModel

from dautomata.strategies.base import Strategy
from dautomata.strategies.shannon_entropy_strategy import ShannonEntropyConfig, ShannonEntropyStrategy
from dautomata.strategies.tick_imbalance_strategy import TickImbalanceConfig, TickImbalanceStrategy
from dautomata.strategies.volatility_squeeze_strategy import VolatilitySqueezeConfig, VolatilitySqueezeStrategy
from dautomata.strategies.z_score_reversion_strategy import ZScoreReversionConfig, ZScoreReversionStrategy
from dautomata.strategies.markov_tick_strategy import MarkovTickConfig, MarkovTickStrategy
from dautomata.strategies.markov_regime_strategy import MarkovRegimeConfig, MarkovRegimeStrategy
from dautomata.strategies.momentum_pullback_five_strategy import MomentumPullbackFiveConfig, MomentumPullbackFiveStrategy
from dautomata.strategies.momentum_pullback_adaptive_strategy import MomentumPullbackAdaptiveConfig, MomentumPullbackAdaptiveStrategy
from dautomata.strategies.momentum_pullback_velocity_strategy import MomentumPullbackVelocityConfig, MomentumPullbackVelocityStrategy
from dautomata.strategies.rise_fall_montecarlo_strategy import RiseFallMontecarloConfig, RiseFallMontecarloStrategy
from dautomata.strategies.experimental_strategy import ExperimentalConfig, ExperimentalStrategy

STRATEGY_REGISTRY: dict[str, tuple[type[Strategy], type[BaseModel]]] = {
    "shannon_entropy": (ShannonEntropyStrategy, ShannonEntropyConfig),
    "tick_imbalance": (TickImbalanceStrategy, TickImbalanceConfig),
    "volatility_squeeze": (VolatilitySqueezeStrategy, VolatilitySqueezeConfig),
    "z_score_reversion": (ZScoreReversionStrategy, ZScoreReversionConfig),
    "markov_tick": (MarkovTickStrategy, MarkovTickConfig),
    "markov_regime": (MarkovRegimeStrategy, MarkovRegimeConfig),
    "momentum_pullback_five": (MomentumPullbackFiveStrategy, MomentumPullbackFiveConfig),
    "momentum_pullback_adaptive": (MomentumPullbackAdaptiveStrategy, MomentumPullbackAdaptiveConfig),
    "momentum_pullback_velocity": (MomentumPullbackVelocityStrategy, MomentumPullbackVelocityConfig),
    "rise_fall_montecarlo": (RiseFallMontecarloStrategy, RiseFallMontecarloConfig),
    "experimental": (ExperimentalStrategy, ExperimentalConfig),
}