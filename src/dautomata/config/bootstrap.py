"""Genera config/strategies/*.yaml desde los defaults del registro (idempotente)."""
from __future__ import annotations
import yaml
from dautomata.config.strategies_config import CONFIG_ROOT
from dautomata.strategies import STRATEGY_REGISTRY


def init_strategies_config() -> None:
    sdir = CONFIG_ROOT / "strategies"
    sdir.mkdir(parents=True, exist_ok=True)
    for key, (_, config_cls) in STRATEGY_REGISTRY.items():
        path = sdir / f"{key}.yaml"
        if path.exists():
            print(f"= {path.name} (existe, no se toca)")
            continue
        doc = {"strategy": key, "version": "1.0.0", "params": config_cls().model_dump(mode="json")}
        path.write_text(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
        print(f"+ {path.name}")


def init_engine_config() -> None:
    from dautomata.config.risk_config import RiskConfig
    path = CONFIG_ROOT / "engine.yaml"
    if path.exists():
        print("= engine.yaml (existe, no se toca)")
        return
    doc = {"version": "1.0.0", "risk": RiskConfig().model_dump(mode="json")}
    path.write_text(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
    print("+ engine.yaml")