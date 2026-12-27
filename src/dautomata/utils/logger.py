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
    """Consola: eventos operativos clave + advertencias/errores graves.
    El ruido rutinario de reconexión se oculta en consola pero SÍ va al archivo."""

    OPS_TOKENS = (
        "Ejecutando trade",
        "Trade completado",
        "Ronda completada",
        "Ronda finalizada",
        "DURACIÓN ACTUALIZADA",
        "INVERSIÓN DE SEÑAL ACTUALIZADA",
        "COOLDOWN",                 # activación / omisión / fin
        "Cooldown",
        "TRAILING GLOBAL LIMITS",   # desplazamiento de límites globales
        "TAKE PROFIT GLOBAL",
        "STOP LOSS GLOBAL",
        "Take Profit",
        "Stop Loss",
        "Early Exit",
        "Trailing Stop",
        "zombie",
        "ALERTA",
        "supervivencia",
        "fallo fatal",
        "Deteniendo motor",
        "Desconexión",
    )

    # Reconexión rutinaria y exitosa: se oculta en consola (cualquier nivel),
    # pero el RotatingFileHandler la conserva íntegra para auditoría.
    ROUTINE_NOISE = (
        "Intento de reconexión",
        "Intentando reconexión",
        "Reconexión exitosa",
        "Conexión cerrada por el servidor",
        "Conexión caída",
        "HEALTH_CHECK_PASSED",
        "Recuperación completa",
    )

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        if any(tok in msg for tok in self.ROUTINE_NOISE):
            return False
        if record.levelno >= logging.WARNING:
            return True
        if record.levelno == logging.INFO:
            return any(tok in msg for tok in self.OPS_TOKENS)
        return False

class _ConsoleFormatter(logging.Formatter):
    """Formatter de consola: una línea por evento, sin traceback.

    logging.Formatter siempre anexa exc_info/stack_info al mensaje.
    Aquí se suprimen SOLO durante el formateo de consola y se restauran
    en finally, de modo que el RotatingFileHandler reciba el record intacto
    (trazabilidad completa para auditoría).
    """

    def __init__(self, fmt=None, datefmt=None, max_msg: int = 200):
        super().__init__(fmt, datefmt)
        self.max_msg = max_msg  # 0 = sin truncado

    def format(self, record: logging.LogRecord) -> str:
        saved_exc = (record.exc_info, record.exc_text, record.stack_info)
        saved_msg, saved_args = record.msg, record.args
        record.exc_info = record.exc_text = record.stack_info = None
        try:
            if self.max_msg:
                msg = record.getMessage()
                if len(msg) > self.max_msg:
                    record.msg = msg[: self.max_msg].rstrip() + " …[detalle completo en logs/bot_execution.log]"
                    record.args = ()
            return super().format(record)
        finally:
            record.msg, record.args = saved_msg, saved_args
            record.exc_info, record.exc_text, record.stack_info = saved_exc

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
    console_handler.setFormatter(_ConsoleFormatter(log_format, max_msg=0))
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