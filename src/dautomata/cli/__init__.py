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
from pydantic import ValidationError
import yaml

from dautomata.config.settings import settings
from dautomata.core.engine import TradingEngine
from dautomata.db.manager import create_manager_from_settings
from dautomata.db.round_store import RoundStore
from dautomata.db.schema import initialize_database_schema
from dautomata.db.trade_query import TIME_FIELD_CHOICES, TradeRangeSpec
from dautomata.db.trade_store import TradeStore
from dautomata.exporters.db_rounds import DbRoundExporter
from dautomata.exporters.db_trades import DbTradeExporter
from dautomata.exporters.raw_trades import RawTradeExporter
from dautomata.utils.logger import setup_logger

from dautomata.backtest import cli as backtest_cli
from dautomata.backtest.cli import _resolve_strategy as resolve_strategy
from dautomata.metrics import cli as metrics_cli
from dautomata.strategies import STRATEGY_REGISTRY
from dautomata.exporters.ticks import TickExporter
from dautomata.exporters.json_formats import JSON_FORMAT_CHOICES, normalize_format
from dautomata.utils.tick_fetcher import TickRangeSpec, fetch_ticks

logger = logging.getLogger(__name__)

# Mapeo de nombres amigables a Enum
MODE_MAPPING = {
    "conservative": ReconnectionMode.STOP_ON_FATAL,
    "balanced": ReconnectionMode.LIMITED_RETRY,
    "aggressive": ReconnectionMode.INFINITE_RETRY,
}

def _strategy_list(value: str) -> str:
    """Acepta 'a' o 'a,b,c'; valida cada nombre/alias y devuelve cadena canónica unida por comas."""
    names = [n.strip() for n in value.split(",") if n.strip()]
    if not names:
        raise argparse.ArgumentTypeError("--strategy vacío")
    resolved = [resolve_strategy(n) for n in names]
    if len(resolved) != len(set(resolved)):
        raise argparse.ArgumentTypeError(f"estrategias duplicadas: {value}")
    return ",".join(resolved)

class _StrategyListAction(argparse.Action):
    """Igual que 'store', pero marca que --strategy fue provisto explícitamente.

    No altera el default ('shannon_entropy'); solo registra la intención del usuario
    para poder omitir el ensemble del perfil YAML de forma explícita y auditada.
    """

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: object,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, values)
        setattr(namespace, "strategy_explicit", True)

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
    fmt: str = "both",
    output_dir: str = "exports",
) -> None:
    """Exporta rounds/trades de CouchDB. jsonl/csv/both intactos; json/json-min nuevos."""
    fmt = normalize_format(fmt)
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
        logger.info("📄 JSONL: %s (%d rounds) | %s (%d trades)", r_jsonl, len(rounds), t_jsonl, len(trades))

    if fmt in ("both", "csv"):
        r_csv = out_dir / f"rounds{sym_suffix}_{stamp}.csv"
        t_csv = out_dir / f"trades{sym_suffix}_{stamp}.csv"
        DbRoundExporter.to_csv(rounds, r_csv)
        DbTradeExporter.to_csv(trades, t_csv)
        logger.info("📊 CSV: %s (%d rounds) | %s (%d trades)", r_csv, len(rounds), t_csv, len(trades))

    if fmt in ("json", "json-min"):
        mini = fmt == "json-min"
        r_json = out_dir / f"rounds{sym_suffix}_{stamp}.json"
        t_json = out_dir / f"trades{sym_suffix}_{stamp}.json"
        DbRoundExporter.to_json(rounds, r_json, minified=mini)
        DbTradeExporter.to_json(trades, t_json, minified=mini)
        logger.info("🧾 JSON%s: %s (%d rounds) | %s (%d trades)",
                    "-min" if mini else "", r_json, len(rounds), t_json, len(trades))

def handle_export_trades_command(
    symbol: str | None = None,
    *,
    from_bound: str | None = None,
    to_bound: str | None = None,
    time_field: str = "created_at",
    tz: str = "UTC",
    fmt: str = "json",
    output_dir: str = "exports",
    exclude_cooldown: bool = False,
    cooldown_only: bool = False,
) -> None:
    """Exporta documentos COMPLETOS de trades (crudos, sin truncar) a json/jsonl/json-min."""
    fmt = normalize_format(fmt)
    if fmt not in ("json", "json-min", "jsonl"):
        raise ValueError(f"Formato no soportado en export-trades: {fmt!r} (usa json, json-min o jsonl)")

    spec = TradeRangeSpec.from_cli(
        from_bound=from_bound, to_bound=to_bound, tz=tz, time_field=time_field  # type: ignore[arg-type]
    )

    manager = create_manager_from_settings(settings)
    store = TradeStore(db_name=settings.DB_NAME, manager=manager)
    filter_symbol = symbol if symbol and symbol != "ALL" else None

    docs = store.iter_raw_trades(
        symbol=filter_symbol,
        include_cooldown=not exclude_cooldown,
        cooldown_only=cooldown_only,
        time_range=spec,
    )

    out_dir = Path(output_dir)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    sym_suffix = f"_{filter_symbol}" if filter_symbol else ""
    ext = "jsonl" if fmt == "jsonl" else "json"
    target = out_dir / f"trades_full{sym_suffix}_{stamp}.{ext}"

    logger.info("🔎 Selección: %s | símbolo=%s", spec.describe(), filter_symbol or "ALL")
    if fmt == "jsonl":
        RawTradeExporter.to_jsonl(docs, target)
    else:
        RawTradeExporter.to_json(docs, target, minified=(fmt == "json-min"))

    logger.info("🧾 %s: %s (%d trades, documentos completos)", fmt, target, len(docs))
    if not docs:
        logger.warning("⚠️ 0 documentos: revisa el rango, el símbolo o los flags de cooldown.")
    logger.info("📁 Directorio: %s", out_dir.resolve())

async def run_trading(
    symbol: str,
    mode_name: Literal["conservative", "balanced", "aggressive"],
    account_mode: Literal["real", "demo"] = "demo",
    strategy_name: str = "shannon_entropy",
    profile: str = "live",
    strategy_explicit: bool = False,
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

    if strategy_explicit:
        logger.info(
            "🎯 --strategy explícito (%s): se omite el ensemble del perfil '%s'.",
            strategy_name, profile,
        )
    engine = TradingEngine(
        account_id=account.account_id,
        symbol=symbol,
        mode=reconnection_mode,
        strategy_name=strategy_name,
        profile=profile,
        persist_rounds=True,
        ignore_profile_ensemble=strategy_explicit,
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
    parser = argparse.ArgumentParser(prog="dauto", description="CLI Trading Bot para Deriv.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Logging detallado a archivo (DEBUG).")
    sub = parser.add_subparsers(dest="command")

    c = sub.add_parser("config", help="Gestión de archivos de configuración YAML.")
    c.add_argument("--init", action="store_true", help="Genera los YAML de estrategias que falten desde sus defaults.")

    t = sub.add_parser("trade", help="Trading en vivo/paper con el broker.")
    t.add_argument("-s", "--symbol", default="1HZ10V", help="Símbolo del subyacente (ej: 1HZ10V, R_100)")
    t.add_argument("--strategy", type=_strategy_list, action=_StrategyListAction,
                   default="shannon_entropy",
                   help="Estrategia o lista separada por comas (ensemble ad-hoc). "
                        "Si se pasa explícitamente, PRECEDE al ensemble del perfil. "
                        "Ej: z_score_reversion,momentum_pullback_five")
    t.set_defaults(strategy_explicit=False)
    t.add_argument("--profile", default="live", help="Perfil en config/profiles/ (default: live).")
    t.add_argument("--reconnection-mode", choices=list(MODE_MAPPING), default="balanced")
    t.add_argument("--account", choices=["real", "demo"], default="demo")
    t.add_argument("-y", "--yes", action="store_true")

    b = sub.add_parser("backtest", help="Backtesting determinista (paridad TradingEngine).")
    backtest_cli.add_arguments(b)

    d = sub.add_parser("db", help="Gestión de la base de datos CouchDB.")
    g = d.add_mutually_exclusive_group(required=True)
    g.add_argument("--init", action="store_true", help="Crea/verifica DB y despliega esquema.")
    g.add_argument("--update-schema", action="store_true", help="Actualiza design docs sin borrar datos.")
    g.add_argument("--reset", action="store_true", help="Elimina y recrea la DB (borra datos).")
    d.add_argument("-y", "--yes", action="store_true")

    x = sub.add_parser("export", help="Exporta rounds/trades de CouchDB a JSONL/CSV.")
    x.add_argument("-s", "--symbol", default=None, help="Filtra por símbolo (default: todos).")
    x.add_argument("--format", choices=list(JSON_FORMAT_CHOICES), default="both")
    x.add_argument("--dir", default="exports")

    xt = sub.add_parser(
        "export-trades",
        help="Exporta trades COMPLETOS (docs crudos) a json/jsonl/json-min, con rango temporal.",
    )
    xt.add_argument("-s", "--symbol", default=None, help="Filtra por símbolo (default: todos).")
    xt.add_argument("--from", dest="from_bound", default=None, metavar="T",
                    help="Inicio inclusivo: epoch, YYYY, YYYY-MM, YYYY-MM-DD o ISO 8601.")
    xt.add_argument("--to", dest="to_bound", default=None, metavar="T",
                    help="Fin inclusivo (parcial cubre el periodo completo). Mismos formatos.")
    xt.add_argument("--time-field", choices=list(TIME_FIELD_CHOICES), default="created_at",
                    help="Campo temporal a filtrar (default: created_at).")
    xt.add_argument("--tz", default="UTC",
                    help="Zona para fechas naive: UTC, '+02:00' o IANA. Default: UTC.")
    xt.add_argument("--format", choices=["json", "jsonl", "json-min", "json-compact"], default="json",
                    help="Formato de salida. Default: json (array legible).")
    xt.add_argument("--dir", default="exports")
    cd = xt.add_mutually_exclusive_group()
    cd.add_argument("--exclude-cooldown", action="store_true",
                    help="Omite los trades virtuales de cooldown (por defecto se incluyen TODOS).")
    cd.add_argument("--cooldown-only", action="store_true",
                    help="Exporta SOLO los trades virtuales de cooldown.")

    mt = sub.add_parser("metrics", help="Métricas derivadas del historial de trades.")
    mt_sub = mt.add_subparsers(dest="metric", required=True)
    st = mt_sub.add_parser("streaks", help="Rachas de victorias/derrotas consecutivas (tabla + CSV/JSONL).")
    metrics_cli.add_arguments(st)

    rd = sub.add_parser("reset-demo", help="Restaura el balance de la cuenta DEMO a $10,000.")
    rd.add_argument("-y", "--yes", action="store_true", help="Omitir confirmación interactiva.")

    f = sub.add_parser(
        "fetch", 
        help="Descarga histórico de ticks de Deriv a archivos locales (JSONL/CSV)."
    )
    f.add_argument(
        "-s", "--symbol", 
        default="1HZ10V", 
        choices=["1HZ10V", "1HZ25V", "1HZ50V", "1HZ75V", "1HZ100V", "R_10", "R_25", "R_50", "R_75", "R_100"],
        help="Símbolo del subyacente (ej: 1HZ10V, R_100). Default: 1HZ10V"
    )
    f.add_argument(
        "-c", "-n", "--count",
        type=int,
        default=None,
        metavar="N",
        help="Cantidad de ticks. Sin anchors: últimos N (default 5000). "
             "Con --to-epoch: N hacia atrás desde ese tick. "
             "Con --from-epoch: N hacia adelante. No combinar con ambos anchors."
    )
    f.add_argument(
        "--from-epoch", "--start-epoch",
        dest="from_epoch", type=int, default=None, metavar="EPOCH",
        help="Primer tick del rango (epoch UNIX, inclusivo)."
    )
    f.add_argument(
        "--to-epoch", "--end-epoch",
        dest="to_epoch", type=int, default=None, metavar="EPOCH",
        help="Último tick del rango (epoch UNIX, inclusivo)."
    )
    f.add_argument(
        "--max-ticks",
        type=int, default=200_000, metavar="N",
        help="Tope de seguridad para --from-epoch + --to-epoch. Default: 200000"
    )
    f.add_argument(
        "--format",
        choices=list(JSON_FORMAT_CHOICES),
        default="jsonl",
        help="jsonl (default, rápido para backtest), csv, both, json, json-min/json-compact.",
    )
    f.add_argument(
        "--out-dir", 
        default=None, 
        metavar="DIR",
        help="Directorio de salida. Default: exports/<symbol>_<YYYYMMDD_HHMMSS>"
    )
    f.add_argument(
        "--pause", 
        type=float, 
        default=0.3, 
        metavar="SEC",
        help="Pausa en segundos entre batches de 1000 ticks para evitar rate limits de la API. Default: 0.3"
    )
    return parser


def parse_arguments() -> argparse.Namespace:
    return build_parser().parse_args()


def main() -> None:
    args = build_parser().parse_args()
    setup_logger(log_level=logging.INFO, file_level=logging.DEBUG if args.verbose else logging.INFO)
    try:
        if args.command == "db":
            handle_db_command(init_db=args.init, update_schema=args.update_schema,
                              reset_db=args.reset, assume_yes=args.yes)
        elif args.command == "export":
            handle_export_command(symbol=args.symbol, fmt=args.format, output_dir=args.dir)
        elif args.command == "export-trades":
            handle_export_trades_command(
                symbol=args.symbol,
                from_bound=args.from_bound,
                to_bound=args.to_bound,
                time_field=args.time_field,
                tz=args.tz,
                fmt=args.format,
                output_dir=args.dir,
                exclude_cooldown=args.exclude_cooldown,
                cooldown_only=args.cooldown_only,
            )            
        elif args.command == "metrics":
            metrics_cli.run(args)
        elif args.command == "backtest":
            backtest_cli.run(args)
        elif args.command == "trade":
            if args.reconnection_mode == "aggressive" and args.account == "real":
                print("\n" + "=" * 70)
                print("🚨 ADVERTENCIA: MODO AGGRESSIVE + CUENTA REAL")
                print("=" * 70)
                print("• El motor NUNCA se detendrá ante fallos (INFINITE_RETRY).")
                print("• Se operará con DINERO REAL sin parada automática.")
                print("• Requiere alertas activas y kill switch manual disponible.")
                print("• Riesgo de pérdida continua ante un bug o régimen adverso.")
                print("=" * 70)
                if not _confirm_action("\n¿Confirmas que deseas continuar?", assume_yes=args.yes):
                    logger.info("Operación cancelada por el usuario.")
                    sys.exit(0)
            asyncio.run(run_trading(symbol=args.symbol, mode_name=args.reconnection_mode,
                                    account_mode=args.account, strategy_name=args.strategy,
                                    profile=args.profile,
                                    strategy_explicit=getattr(args, "strategy_explicit", False)))
        elif args.command == "fetch":
            run_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
            out_dir = Path(args.out_dir or f"exports/{args.symbol}_{run_tag}")
            out_dir.mkdir(parents=True, exist_ok=True)
            
            spec = TickRangeSpec(
                count=args.count, from_epoch=args.from_epoch,
                to_epoch=args.to_epoch, max_ticks=args.max_ticks,
            )
            logger.info(
                "⏳ Descargando ticks de %s | modo=%s | objetivo=%d",
                args.symbol, spec.mode, spec.target,
            )
            ticks = asyncio.run(
                fetch_ticks(
                    args.symbol, args.count, args.pause,
                    from_epoch=args.from_epoch, to_epoch=args.to_epoch,
                    max_ticks=args.max_ticks,
                )
            )
            
            if not ticks:
                logger.error("❌ No se obtuvieron ticks. Verifica DERIV_TOKEN en .env y el símbolo.")
                sys.exit(1)
                
            logger.info("✅ Descargados %d ticks exitosamente", len(ticks))
            
            fmt = normalize_format(args.format)
            if fmt in ("jsonl", "both"):
                p = out_dir / f"ticks_{args.symbol}.jsonl"
                TickExporter.to_jsonl(ticks, p)
                logger.info("📄 Guardado: %s", p.name)
            if fmt in ("csv", "both"):
                p = out_dir / f"ticks_{args.symbol}.csv"
                TickExporter.to_csv(ticks, p)
                logger.info("📄 Guardado: %s", p.name)
            if fmt in ("json", "json-min"):
                p = out_dir / f"ticks_{args.symbol}.json"
                TickExporter.to_json(ticks, p, minified=(fmt == "json-min"))
                logger.info("🧾 Guardado: %s", p.name)
                
            logger.info("📁 Directorio: %s", out_dir.resolve())
            logger.info("   Rango temporal: %s → %s", ticks[0].epoch, ticks[-1].epoch)
            logger.info("   Duración real de mercado: %.1f minutos", (ticks[-1].epoch - ticks[0].epoch) / 60)
        elif args.command == "config":
            if args.init:
                from dautomata.config.bootstrap import init_strategies_config, init_engine_config
                init_strategies_config()
                init_engine_config()
            else:
                build_parser().parse_args(["config", "-h"])
        elif args.command == "reset-demo":
            if not _confirm_action(
                "⚠️  Esto restaurará el balance DEMO a $10,000. ¿Continuar?", 
                assume_yes=args.yes
            ):
                logger.info("Operación cancelada.")
                sys.exit(0)
            
            async def _do_reset():
                rest = RestClient(token=settings.DERIV_TOKEN, app_id=settings.DERIV_APP_ID)
                accounts = await rest.list_accounts()
                demo = next((a for a in accounts if a.is_demo), None)
                if not demo:
                    logger.error("❌ No se encontró ninguna cuenta DEMO asociada al token.")
                    sys.exit(1)
                await rest.reset_demo_balance(demo.account_id)
                logger.info("✅ Balance DEMO restaurado exitosamente para cuenta %s", demo.account_id)
            
            asyncio.run(_do_reset())
        else:
            build_parser().print_help()
    except KeyboardInterrupt:
        logger.info("Aplicación detenida manualmente por el usuario.")
        sys.exit(0)
    # --- ERRORES ESPERADOS (Validación, Uso, Configuración) ---
    except SystemExit:
        raise  # Dejar que argparse o validaciones propias manejen su propia salida
    except ValidationError as e:
        logger.error("Error de validación en la configuración:\n%s", e)
        sys.exit(2)  # Código estándar para error de configuración/uso
    except yaml.YAMLError as e:
        logger.error("El archivo de configuración YAML tiene un formato inválido: %s", e)
        sys.exit(2)
    except ValueError as e:
        logger.error("Parámetro inválido proporcionado: %s", e)
        sys.exit(2)
    except RuntimeError as e:
        logger.error("Error de configuración: %s", e)  # <-- Captura los errores de load_risk_config / load_strategy
        sys.exit(2)
        
    # --- ERRORES INESPERADOS (Bugs, Fallos de Red, Lógica) ---
    except Exception as e:
        # Aquí SÍ usamos CRITICAL y mostramos el traceback completo para debugging
        logger.critical("Error no manejado en el núcleo de la aplicación", exc_info=True)
        sys.exit(1)  # Código estándar para fallo interno del programa


if __name__ == "__main__":
    main()