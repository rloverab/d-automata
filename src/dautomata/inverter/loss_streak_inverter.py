from dataclasses import dataclass
import logging
from typing import Literal

logger = logging.getLogger(__name__)

TradeOutcome = Literal["win", "loss", "draw"]


@dataclass
class LossStreakInverter:
    """
    Controla la inversión opcional de polaridad de señal tras rachas
    de pérdidas consecutivas, de forma parametrizable y reutilizable.
    """

    enabled: bool = False
    loss_threshold: int = 4
    reset_on_flip: bool = True
    consecutive_losses: int = 0
    total_flips: int = 0

    def __post_init__(self) -> None:
        if self.loss_threshold < 1:
            raise ValueError("loss_threshold debe ser mayor o igual a 1")

    def reset_state(self) -> None:
        self.consecutive_losses = 0
        self.total_flips = 0

    def record_outcome(self, outcome: TradeOutcome, current_inverted: bool) -> bool:
        """
        Registra el resultado de un trade y devuelve la nueva polaridad
        (`current_inverted` o invertida) si se cumple el umbral.
        """
        if outcome == "loss":
            self.consecutive_losses += 1
        elif outcome == "win":
            self.consecutive_losses = 0

        if not self.enabled:
            return current_inverted

        if self.consecutive_losses >= self.loss_threshold:
            new_inverted = not current_inverted
            self.total_flips += 1
            # logger.info(
            #     "🔀 Inversión por racha de %d losses consecutivos (#%d): inverted %s → %s",
            #     self.consecutive_losses,
            #     self.total_flips,
            #     current_inverted,
            #     new_inverted,
            # )
            if self.reset_on_flip:
                self.consecutive_losses = 0
            return new_inverted

        return current_inverted