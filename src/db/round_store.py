from datetime import UTC, datetime

from db.counter_store import CounterStore
from db.models import RoundRecord


class RoundStore(CounterStore):
    def save_round(self, round_doc: RoundRecord) -> RoundRecord:
        now = datetime.now(UTC)
        if not round_doc.id:
            seq = self.get_next_id(f"counter:round:{now.year:04d}:{now.month:02d}")
            round_doc.id = f"round-{now.year:04d}-{now.month:02d}-{seq:04d}"

        round_doc.updated_at = now
        payload = round_doc.model_dump(mode="json", by_alias=True, exclude_none=True)
        _id, _rev = self._db.save(payload)
        round_doc.id = _id
        round_doc.rev = _rev
        return round_doc

    def get_active_round(self) -> RoundRecord | None:
        rows = self._db.view("rounds", "by-active-and-id").rows
        if not rows:
            return None
        return RoundRecord.model_validate(rows[-1].value)

    def close_all_active_rounds(self, reason: str = "SESSION_STOP") -> int:
        rows = self._db.view("rounds", "by-active-and-id").rows
        closed = 0
        now_dt = datetime.now(UTC)
        now_iso = now_dt.isoformat()
        for row in rows:
            r = RoundRecord.model_validate(row.value)
            r.active = False
            r.close_reason = reason
            r.closed_at = now_iso
            r.updated_at = now_dt
            if r.final_capital is None:
                r.final_capital = r.initial_capital + r.net_pnl
            self.save_round(r)
            closed += 1
        return closed

    def get_summary_by_symbol(self) -> list[dict]:
        rows = self._db.view("rounds", "summary-by-symbol", group=True).rows
        return [{"symbol": row.key, **row.value} for row in rows]