"""Fuente única de capital/riesgo compartida por TradingEngine y BacktestEngine.

Jerarquía (igual que load_strategy): defaults de RiskConfig < config/engine.yaml
< overlay config/profiles/<perfil>.yaml (sección risk) < overrides explícitos.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

logger = logging.getLogger(__name__)

CONFIG_ROOT = Path(os.environ.get("DAUTOMATA_CONFIG_DIR", Path(__file__).resolve().parents[3] / "config"))


class RiskConfig(BaseModel):
    """Capital/riesgo/ejecución compartidos. Defaults = valores del vivo (fallback).

    Para calibrar, edita config/engine.yaml, no esta clase.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    payout_pct: float = Field(default=90.5, gt=0)
    initial_capital: float = Field(default=40.0, gt=0)
    round_allocation: float = Field(default=10.0, gt=0)
    max_trades: int = Field(default=2, ge=1, le=10)
    target_wins: int = Field(default=1, ge=1)
    min_bet: float = Field(default=0.35, gt=0)
    take_profit: Optional[float] = Field(default=None, description="Take profit global")
    stop_loss: Optional[float] = Field(default=None, ge=0, description="Stop loss global")
    filters: List[Dict[str, Any]] = []
    max_concurrent_trades: int = Field(default=1, ge=1, le=10)

    use_early_exit: bool = False
    early_exit_threshold: float = Field(default=0.70, gt=0, le=1)
    use_trailing_stop: bool = False
    trailing_stop_pct: float = Field(default=0.50, gt=0, le=1)

    inverted_signal: bool = False
    invert_signal: bool = False
    use_streak_inversion: bool = False
    streak_inversion_threshold: int = Field(default=1, ge=1)
    streak_inversion_reset_on_flip: bool = True

    use_cooldown: bool = False
    cooldown_threshold: int = Field(default=3, ge=1)
    cooldown_omissions: int = Field(default=2, ge=1)

    use_trailing_global_limits: bool = Field(
        default=False, 
        description="Activa el desplazamiento de SL/TP globales al alcanzar TP"
    )
    trailing_global_step: Optional[float] = Field(
        default=None, ge=0,
        description="Monto a desplazar SL/TP cuando se alcanza el TP global. "
                    "Si None, usa round_allocation como step."
    )

    @model_validator(mode="after")
    def _validate(self) -> "RiskConfig":
        if 0 < self.payout_pct < 1:
            logger.warning("payout_pct=%s decimal; normalizando x100", self.payout_pct)
            object.__setattr__(self, "payout_pct", self.payout_pct * 100)
        if self.payout_pct > 100:
            raise ValueError("payout_pct debe estar en (0, 100]")
        if self.target_wins > self.max_trades:
            raise ValueError("target_wins no puede exceder max_trades")
        if self.stop_loss is not None and self.stop_loss >= self.initial_capital:
            raise ValueError(f"stop_loss ({self.stop_loss}) debe ser estrictamente menor que initial_capital ({self.initial_capital})")
        if self.round_allocation > self.initial_capital:
            raise ValueError(f"round_allocation ({self.round_allocation}) no puede exceder initial_capital ({self.initial_capital})")
        return self


def _read_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def load_risk_config(
    *,
    profile: str | None = None,
    overrides: dict[str, Any] | None = None,
    config_root: Path = CONFIG_ROOT,
) -> RiskConfig:
    """Carga config/engine.yaml (sección risk) + overlay de perfil + overrides."""
    path = config_root / "engine.yaml"
    if not path.exists():
        raise RuntimeError(
            "No existe config/engine.yaml. Genera la config base con: dauto config init"
        )
    raw = _read_yaml(path)
    params: dict[str, Any] = dict(raw.get("risk") or {})

    if profile:
        prof_path = config_root / "profiles" / f"{profile}.yaml"
        if prof_path.exists():
            params.update(_read_yaml(prof_path).get("risk") or {})

    params.update(overrides or {})

    try:
        return RiskConfig.model_validate(params)
    except ValidationError as e:
        raise RuntimeError(f"Config de riesgo inválida ({path}, perfil={profile}): {e}") from e