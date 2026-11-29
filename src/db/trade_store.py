from datetime import UTC, datetime

from db.counter_store import CounterStore
from db.models import TradeRecord


class TradeStore(CounterStore):
    def save_trade(self, trade_doc: TradeRecord) -> TradeRecord:
        now = datetime.now(UTC)
        if not trade_doc.id:
            seq = self.get_next_id(f"counter:trade:{now.year:04d}:{now.month:02d}")
            trade_doc.id = f"trade-{now.year:04d}-{now.month:02d}-{seq:04d}"

        trade_doc.updated_at = now
        payload = trade_doc.model_dump(mode="json", by_alias=True, exclude_none=True)
        _id, _rev = self._db.save(payload)
        trade_doc.id = _id
        trade_doc.rev = _rev
        return trade_doc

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

    def get_stats_by_symbol(self) -> list[dict]:
        rows = self._db.view("trades", "stats-by-symbol", group=True).rows
        return [{"symbol": row.key, **row.value} for row in rows]