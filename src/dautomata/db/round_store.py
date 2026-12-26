from datetime import UTC, datetime
import logging

from dautomata.db.counter_store import CounterStore
from dautomata.db.models import RoundRecord

logger = logging.getLogger(__name__)
logger.setLevel(logging.WARNING)


class RoundStore(CounterStore):
    def save_round(self, round_doc: RoundRecord) -> RoundRecord:
        if isinstance(round_doc.id, bool) or not isinstance(round_doc.id, str) or not round_doc.id.strip():
            round_doc.id = None
            now = datetime.now(UTC)
            seq = self.get_next_id(f"counter:round:{now.year:04d}:{now.month:02d}")
            round_doc.id = f"round-{now.year:04d}-{now.month:02d}-{seq:04d}"

        return self._save_model(round_doc)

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

    def get_all_rounds(self, symbol: str | None = None) -> list[RoundRecord]:
        result = self._db.all_docs(include_docs=True)
        rows = result.get("rows", []) if isinstance(result, dict) else getattr(result, "rows", [])
        rounds: list[RoundRecord] = []
        for row in rows:
            doc = row.get("doc") if isinstance(row, dict) else getattr(row, "doc", None)
            if not doc or doc.get("docType") != "round":
                continue
            doc_id = doc.get("_id")
            if isinstance(doc_id, bool) or not isinstance(doc_id, str):
                continue
            if symbol and doc.get("symbol") != symbol:
                continue
            rounds.append(RoundRecord.model_validate(doc))
        rounds.sort(key=lambda r: r.created_at)
        return rounds

    def get_summary_by_symbol(self) -> list[dict]:
        rows = self._db.view("rounds", "summary-by-symbol", group=True).rows
        return [{"symbol": row.key, **row.value} for row in rows]