"""
CLI Entry Point - Trading Bot para Deriv
=========================================

Soporta tres modos de reconexión:
  - conservative (STOP_ON_FATAL): Se detiene ante fallos. Recomendado para desarrollo.
  - balanced (LIMITED_RETRY): Reintenta hasta N veces. Paper trading.
  - aggressive (INFINITE_RETRY): Nunca se detiene. Solo real money supervisado.
"""

import argparse
import asyncio
from datetime import UTC, datetime
import logging
from pathlib import Path
import signal
import sys
from typing import Literal

from derivpy import RestClient
from derivpy.reconnection import ReconnectionMode

from config.config import settings
from core.engine import TradingEngine
from db.manager import create_manager_from_settings
from db.round_store import RoundStore
from db.schema import initialize_database_schema
from db.trade_store import TradeStore
from utils.db_round_exporter import DbRoundExporter
from utils.db_trade_exporter import DbTradeExporter
from utils.logger import setup_logger

logger = logging.getLogger(__name__)

# Mapeo de nombres amigables a Enum
MODE_MAPPING = {
    "conservative": ReconnectionMode.STOP_ON_FATAL,
    "balanced": ReconnectionMode.LIMITED_RETRY,
    "aggressive": ReconnectionMode.INFINITE_RETRY,
}


def _confirm_action(prompt_text: str, assume_yes: bool = False) -> bool:
    if assume_yes:
        return True
    reply = input(f"{prompt_text} (escribe 'SI' para confirmar): ").strip()
    return reply == "SI"


def handle_db_command(
    init_db: bool = False,
    update_schema: bool = False,
    reset_db: bool = False,
    assume_yes: bool = False,
) -> None:
    """Gestiona creación, actualización de esquema o vaciado de la base en CouchDB."""
    manager = create_manager_from_settings(settings)
    db_name = settings.DB_NAME

    if reset_db:
        print("\n" + "=" * 70)
        print("⚠️  ADVERTENCIA: VACIAR BASE DE DATOS (RESET)")
        print("=" * 70)
        print(f"Se eliminará y recreará por completo la base de datos '{db_name}'.")
        print("Todos los rounds, trades y contadores almacenados se perderán.")
        print("=" * 70)

        if not _confirm_action("\n¿Confirmas que deseas vaciar la base de datos?", assume_yes=assume_yes):
            logger.info("Operación --reset-db cancelada por el usuario.")
            return

        deleted = manager.delete_db(db_name)
        if deleted:
            logger.info("🗑️ Base de datos '%s' eliminada.", db_name)
        else:
            logger.info("ℹ️ Base de datos '%s' no existía; se creará una nueva.", db_name)

        db = manager.get_db(db_name)
        initialize_database_schema(db=db, manager=manager, cfg=settings)
        logger.info("✅ Base de datos '%s' recreada y esquema inicializado.", db_name)
        return

    if init_db or update_schema:
        db = manager.get_db(db_name)
        initialize_database_schema(db=db, manager=manager, cfg=settings)
        if init_db:
            logger.info("✅ Base de datos '%s' verificada/creada y esquema desplegado.", db_name)
        else:
            logger.info("🔄 Esquema actualizado en '%s' conservando todos los datos.", db_name)

def handle_export_command(
    symbol: str | None = None,
    fmt: Literal["both", "jsonl", "csv"] = "both",
    output_dir: str = "exports",
) -> None:
    """Exporta rounds y trades almacenados en CouchDB a JSONL y/o CSV."""
    manager = create_manager_from_settings(settings)
    round_store = RoundStore(db_name=settings.DB_NAME, manager=manager)
    trade_store = TradeStore(db_name=settings.DB_NAME, manager=manager)

    filter_symbol = symbol if symbol and symbol != "ALL" else None
    rounds = round_store.get_all_rounds(symbol=filter_symbol)
    trades = trade_store.get_all_trades(symbol=filter_symbol)

    out_dir = Path(output_dir)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    sym_suffix = f"_{filter_symbol}" if filter_symbol else ""

    if fmt in ("both", "jsonl"):
        r_jsonl = out_dir / f"rounds{sym_suffix}_{stamp}.jsonl"
        t_jsonl = out_dir / f"trades{sym_suffix}_{stamp}.jsonl"
        DbRoundExporter.to_jsonl(rounds, r_jsonl)
        DbTradeExporter.to_jsonl(trades, t_jsonl)
        logger.info("📄 JSONL exportados: %s (%d rounds) | %s (%d trades)", r_jsonl, len(rounds), t_jsonl, len(trades))

    if fmt in ("both", "csv"):
        r_csv = out_dir / f"rounds{sym_suffix}_{stamp}.csv"
        t_csv = out_dir / f"trades{sym_suffix}_{stamp}.csv"
        DbRoundExporter.to_csv(rounds, r_csv)
        DbTradeExporter.to_csv(trades, t_csv)
        logger.info("📊 CSV exportados: %s (%d rounds) | %s (%d trades)", r_csv, len(rounds), t_csv, len(trades))
        
async def run_trading(
    symbol: str,
    mode_name: Literal["conservative", "balanced", "aggressive"],
    account_mode: Literal["real", "demo"] = "demo",
) -> None:
    """Función encargada de inicializar y arrancar el motor de trading."""
    logger.info("Preparando entorno de trading para el activo: %s", symbol)
    logger.info("Modo de reconexión: %s (%s)", mode_name, MODE_MAPPING[mode_name].name)
    logger.info("Tipo de cuenta: %s", account_mode)

    # Garantizar que exista la DB y el esquema antes de operar
    handle_db_command(init_db=True)

    # Advertencias de riesgo según el modo
    if mode_name == "aggressive" and account_mode == "real":
        logger.warning(
            "🚨 ADVERTENCIA: Estás ejecutando en modo AGRESSIVE con cuenta REAL. "
            "Asegúrate de tener sistema de alertas activo y kill switch disponible."
        )
    elif mode_name == "aggressive" and account_mode == "demo":
        logger.info(
            "ℹ️ Modo AGRESSIVE en cuenta DEMO: ideal para validar estabilidad "
            "del sistema de reconexión antes de pasar a real."
        )

    # Obtener cuenta del broker
    rest_client = RestClient(token=settings.DERIV_TOKEN, app_id=settings.DERIV_APP_ID)
    accounts = await rest_client.list_accounts()
    accounts_type = {account.account_type: account for account in accounts}
    account = accounts_type.get(account_mode)

    if not account:
        logger.error("❌ No se encontró cuenta de tipo '%s'", account_mode)
        return

    reconnection_mode = MODE_MAPPING[mode_name]

    engine = TradingEngine(
        account_id=account.account_id,
        symbol=symbol,
        mode=reconnection_mode,
    )

    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _signal_handler():
        logger.info("🛑 Señal de apagado recibida. Deteniendo motor...")
        shutdown_event.set()
        asyncio.create_task(engine.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal_handler)
        except NotImplementedError:
            pass

    try:
        await engine.start()
    except asyncio.CancelledError:
        logger.info("⏹️ Motor cancelado por el event loop")
    except KeyboardInterrupt:
        logger.info("⏹️ Interrupción manual (Ctrl+C)")
        await engine.stop()
    except Exception as e:
        logger.error("❌ Error fatal en motor: %s", e, exc_info=True)
        await engine.stop()
        raise


def build_parser() -> argparse.ArgumentParser:
    """Configuración del parser de argumentos CLI."""
    parser = argparse.ArgumentParser(
        description="CLI Trading Bot para Deriv - Automatización y análisis de contratos.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ejemplos de uso:
  # Crear DB y desplegar esquema
  python main.py --init-db

  # Actualizar vistas/design docs sin borrar datos
  python main.py --update-schema

  # Vaciar y recrear DB en demo (con confirmación)
  python main.py --reset-db

  # Operar en cuenta demo
  python main.py -t -s 1HZ100V --reconnection-mode balanced --account demo
        """,
    )

    parser.add_argument(
        "-t",
        "--trade",
        action="store_true",
        help="Inicia el bucle de trading en vivo con el broker.",
    )
    parser.add_argument(
        "-s",
        "--symbol",
        type=str,
        default="R_100",
        help="Símbolo del activo a operar (por defecto: R_100).",
    )
    parser.add_argument(
        "--reconnection-mode",
        type=str,
        choices=list(MODE_MAPPING.keys()),
        default="balanced",
        help="Estrategia de reconexión ante fallos (por defecto: balanced).",
    )
    parser.add_argument(
        "--account",
        type=str,
        choices=["real", "demo"],
        default="demo",
        help="Tipo de cuenta a usar (por defecto: demo).",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Activa logging detallado (DEBUG).",
    )
    parser.add_argument(
        "--metrics",
        type=str,
        metavar="TIPO",
        help="Muestra una tabla de estadísticas en consola (ej. --metrics winrate).",
    )
    parser.add_argument(
        "--init-db",
        action="store_true",
        help="Crea la base de datos si no existe y despliega los design docs.",
    )
    parser.add_argument(
        "--update-schema",
        action="store_true",
        help="Actualiza el esquema (design docs) sin eliminar los datos registrados.",
    )
    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="Elimina, recrea e inicializa el esquema de la base de datos (borra datos).",
    )
    parser.add_argument(
        "-y",
        "--yes",
        action="store_true",
        help="Confirma automáticamente acciones destructivas como --reset-db.",
    )
    parser.add_argument(
        "--export",
        action="store_true",
        help="Exporta rounds y trades desde CouchDB para análisis.",
    )
    parser.add_argument(
        "--export-format",
        type=str,
        choices=["both", "jsonl", "csv"],
        default="both",
        help="Formato de exportación (por defecto: both).",
    )
    parser.add_argument(
        "--export-dir",
        type=str,
        default="exports",
        help="Carpeta destino de los archivos exportados (por defecto: exports).",
    )

    return parser


def parse_arguments() -> argparse.Namespace:
    return build_parser().parse_args()


def main() -> None:
    args = parse_arguments()

    # log_level = logging.DEBUG if args.verbose else logging.INFO
    # setup_logger(log_level=log_level)
    file_level = logging.DEBUG if args.verbose else logging.INFO
    setup_logger(log_level=logging.INFO, file_level=file_level)

    if args.reset_db or args.init_db or args.update_schema:
        try:
            handle_db_command(
                init_db=args.init_db,
                update_schema=args.update_schema,
                reset_db=args.reset_db,
                assume_yes=args.yes,
            )
            return
        except Exception as e:
            logger.critical("Error gestionando base de datos: %s", e, exc_info=True)
            sys.exit(1)
    elif args.export:
        try:
            handle_export_command(
                symbol=args.symbol if "-s" in sys.argv or "--symbol" in sys.argv else None,
                fmt=args.export_format,
                output_dir=args.export_dir,
            )
            return
        except Exception as e:
            logger.critical("Error exportando datos de CouchDB: %s", e, exc_info=True)
            sys.exit(1)

    if args.trade:
        try:
            if args.reconnection_mode == "aggressive" and args.account == "real":
                print("\n" + "=" * 70)
                print("⚠️  ADVERTENCIA DE SEGURIDAD")
                print("=" * 70)
                print("Vas a ejecutar en modo AGRESSIVE con cuenta REAL.")
                print("Este modo NUNCA se detiene automáticamente ante fallos.")
                print("\nAsegúrate de:")
                print("  ✓ Tener sistema de alertas configurado (Telegram/email)")
                print("  ✓ Haber probado previamente en modo 'balanced' con demo")
                print("  ✓ Disponer de kill switch remoto")
                print("  ✓ Monitorear activamente durante las primeras horas")
                print("=" * 70)

                if not _confirm_action("\n¿Confirmas que deseas continuar?", assume_yes=args.yes):
                    logger.info("Operación cancelada por el usuario.")
                    sys.exit(0)
                print()

            asyncio.run(
                run_trading(
                    symbol=args.symbol,
                    mode_name=args.reconnection_mode,
                    account_mode=args.account,
                )
            )

        except KeyboardInterrupt:
            logger.info("Aplicación detenida manualmente por el usuario.")
            sys.exit(0)
        except Exception as e:
            logger.critical("Error no manejado: %s", e, exc_info=True)
            sys.exit(1)

    elif args.metrics:
        logger.warning("Módulo de métricas aún no implementado")

    else:
        build_parser().print_help()


if __name__ == "__main__":
    main()