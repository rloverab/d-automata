import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import sys


class _NoiseFilter(logging.Filter):
    """Omite mensajes repetitivos de alta frecuencia en consola y archivo."""

    BLOCKED = (
        "Cola de ticks llena",
        "Métricas (60s)",
        "Esperando estabilización de WebSockets",
    )

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        return not any(token in msg for token in self.BLOCKED)


class _ConsoleOpsFilter(logging.Filter):
    """Muestra WARNING/ERROR/CRITICAL y solo INFO operativos relevantes en consola."""

    OPS_TOKENS = (
        "Ejecutando trade",
        "Trade completado",
        "Ronda completada",
        "Ronda finalizada",
        "DURACIÓN ACTUALIZADA",
        "INVERSIÓN DE SEÑAL ACTUALIZADA",
        "Desconexión",
        "reconect",
        "Reconect",
        "zombie",
        "Take Profit",
        "Stop Loss",
        "Early Exit",
        "Trailing Stop",
    )

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            return True
        if record.levelno == logging.INFO:
            msg = record.getMessage()
            return any(tok in msg for tok in self.OPS_TOKENS)
        return False


def setup_logger(
    log_level: int = logging.INFO,
    file_level: int = logging.INFO,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
) -> None:
    """
    Configura el sistema de logging global para toda la aplicación.
    Debe llamarse una sola vez al arrancar el programa (ej. en main.py).
    """
    log_dir = Path("logs")
    log_dir.mkdir(exist_ok=True)

    log_format = "%(asctime)s | %(levelname)-8s | %(name)s:%(funcName)s:%(lineno)d - %(message)s"
    formatter = logging.Formatter(log_format)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)

    if root_logger.handlers:
        root_logger.handlers.clear()

    noise_filter = _NoiseFilter()

    # 1. Consola: eventos operativos clave + advertencias/errores
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(log_level)
    console_handler.setFormatter(formatter)
    console_handler.addFilter(_ConsoleOpsFilter())
    console_handler.addFilter(noise_filter)
    root_logger.addHandler(console_handler)

    # 2. Archivo rotativo: evita crecimiento indefinido y filtra ruido repetitivo
    file_handler = RotatingFileHandler(
        log_dir / "bot_execution.log",
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )
    file_handler.setLevel(file_level)
    file_handler.setFormatter(formatter)
    file_handler.addFilter(noise_filter)
    root_logger.addHandler(file_handler)

    # Silenciar librerías HTTP ruidosas
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)