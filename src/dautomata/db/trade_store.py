from datetime import UTC, datetime
import logging

from dautomata.db.counter_store import CounterStore
from dautomata.db.models import TradeRecord
from dautomata.db.trade_query import TradeRangeSpec

logger = logging.getLogger(__name__)
logger.setLevel(logging.WARNING)


class TradeStore(CounterStore):
    def save_trade(self, trade_doc: TradeRecord) -> TradeRecord:
        if (
            isinstance(trade_doc.id, bool)
            or not isinstance(trade_doc.id, str)
            or not trade_doc.id.strip()
        ):
            trade_doc.id = None
            now = datetime.now(UTC)
            seq = self.get_next_id(f"counter:trade:{now.year:04d}:{now.month:02d}")
            trade_doc.id = f"trade-{now.year:04d}-{now.month:02d}-{seq:04d}"

        return self._save_model(trade_doc)

    def get_recent_trades(self, limit: int = 200) -> list[TradeRecord]:
        rows = self._db.view(
            "trades",
            "by-date",
            include_docs=True,
            descending=True,
            limit=limit,
        ).rows
        out: list[TradeRecord] = []
        for row in rows:
            if row.doc:
                out.append(TradeRecord.model_validate(row.doc))
        return out

    def get_all_trades(
        self,
        symbol: str | None = None,
        include_cooldown: bool = False,
        cooldown_only: bool = False,
    ) -> list[TradeRecord]:
        result = self._db.all_docs(include_docs=True)
        rows = result.get("rows", []) if isinstance(result, dict) else getattr(result, "rows", [])
        trades: list[TradeRecord] = []
        for row in rows:
            doc = row.get("doc") if isinstance(row, dict) else getattr(row, "doc", None)
            if not doc or doc.get("docType") != "trade":
                continue
            if symbol and doc.get("symbol") != symbol:
                continue
            is_cd = bool(doc.get("is_cooldown", False))
            if cooldown_only and not is_cd:
                continue
            if not include_cooldown and not cooldown_only and is_cd:
                continue
            trades.append(TradeRecord.model_validate(doc))
        trades.sort(key=lambda t: t.created_at)
        return trades

    def iter_raw_trades(
        self,
        symbol: str | None = None,
        *,
        include_cooldown: bool = True,
        cooldown_only: bool = False,
        time_range: TradeRangeSpec | None = None,
    ) -> list[dict]:
        """Documentos CRUDOS de trades, sin round-trip por Pydantic (cero truncamiento).

        A diferencia de get_all_trades(), aquí include_cooldown=True por defecto:
        "todos los documentos almacenados". Conserva _id, _rev y cualquier campo
        no declarado en TradeRecord (p.ej. añadidos por versiones futuras).
        """
        result = self._db.all_docs(include_docs=True)
        rows = result.get("rows", []) if isinstance(result, dict) else getattr(result, "rows", [])
        out: list[dict] = []
        for row in rows:
            doc = row.get("doc") if isinstance(row, dict) else getattr(row, "doc", None)
            if not isinstance(doc, dict) or doc.get("docType") != "trade":
                continue
            if symbol and doc.get("symbol") != symbol:
                continue
            is_cd = bool(doc.get("is_cooldown", False))
            if cooldown_only and not is_cd:
                continue
            if not include_cooldown and not cooldown_only and is_cd:
                continue
            if time_range is not None and not time_range.matches(doc):
                continue

            # --- NUEVO: Eliminar metadatos de CouchDB innecesarios para exportación ---
            clean_doc = dict(doc)          # Copia superficial para no mutar el objeto original de couchdb3
            clean_doc.pop("_rev", None)    # Elimina _rev si existe; no hace nada si no existe (seguro)

            out.append(clean_doc)

        def _key(d: dict) -> datetime:
            from dautomata.db.trade_query import doc_timestamp
            return doc_timestamp(d, "created_at") or datetime.min.replace(tzinfo=UTC)

        out.sort(key=_key)
        return out
    
    def get_stats_by_symbol(self) -> list[dict]:
        rows = self._db.view("trades", "stats-by-symbol", group=True).rows
        return [{"symbol": row.key, **row.value} for row in rows]