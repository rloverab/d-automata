"""Carga de configuración de estrategias: YAML → Pydantic → Strategy.

Orden de precedencia de parámetros: defaults del Config < YAML de la
estrategia < overlay del perfil de entorno < overrides explícitos (CLI/sweep).
"""
from pathlib import Path
from typing import Any
import os

import yaml
from pydantic import ValidationError

from dautomata.strategies import STRATEGY_REGISTRY
from dautomata.strategies.base import Strategy

# config/ en la raíz del repo; sobreescribible por entorno (Docker/CI).
CONFIG_ROOT = Path(os.environ.get("DAUTOMATA_CONFIG_DIR", Path(__file__).resolve().parents[3] / "config"))


def _read_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def build_strategy(name: str, params: dict[str, Any] | None = None) -> Strategy:
    """Instancia desde dict ya validable (útil para sweeps y tests)."""
    strategy_cls, config_cls = STRATEGY_REGISTRY[name]
    return strategy_cls(config_cls.model_validate(params or {}))


def load_strategy(
    name: str,
    *,
    profile: str | None = None,
    overrides: dict[str, Any] | None = None,
    config_root: Path = CONFIG_ROOT,
) -> Strategy:
    """Carga config/strategies/<name>.yaml + overlay config/profiles/<profile>.yaml.

    Falla ruidosamente ante YAML inválido o claves desconocidas (extra='forbid'):
    el bot no arranca con configuración rota.
    """
    path = config_root / "strategies" / f"{name}.yaml"
    if not path.exists():
        raise RuntimeError(
            f"No existe config/strategies/{name}.yaml. "
            f"Genera los YAML desde los defaults del registro con: dauto config init"
        )
    raw = _read_yaml(path)
    key = raw.get("strategy", name)
    params: dict[str, Any] = dict(raw.get("params") or {})

    if profile:
        prof = _read_yaml(config_root / "profiles" / f"{profile}.yaml")
        params.update((prof.get("strategies") or {}).get(key) or {})

    params.update(overrides or {})

    try:
        return build_strategy(key, params)
    except ValidationError as e:
        raise RuntimeError(f"Configuración inválida para '{key}' ({path}, perfil={profile}): {e}") from e