import time
from pydantic import BaseModel

from config.config import settings
from db.manager import CouchDBManager, create_manager_from_settings


class CounterDoc(BaseModel):
    id: str
    rev: str | None = None
    doc_type: str = "counter"
    last_id: int = 0

    def to_couch_doc(self) -> dict:
        doc = self.model_dump(mode="json", exclude={"id", "rev"})
        doc["_id"] = self.id
        if self.rev:
            doc["_rev"] = self.rev
        return doc


class CounterStore:
    def __init__(self, db_name: str, manager: CouchDBManager | None = None) -> None:
        self._manager = manager or create_manager_from_settings(settings)
        self._db = self._manager.get_db(db_name)

    def get_next_id(self, counter_id: str, max_retries: int = 8) -> int:
        if not counter_id:
            raise ValueError("counter_id no puede estar vacío")

        for attempt in range(max_retries):
            raw = self._db.get(counter_id)
            if raw:
                counter = CounterDoc(
                    id=raw["_id"],
                    rev=raw.get("_rev"),
                    last_id=int(raw.get("last_id", 0)) + 1,
                )
            else:
                counter = CounterDoc(id=counter_id, last_id=1)

            try:
                _id, _rev = self._db.save(counter.to_couch_doc())
                if _id:
                    return counter.last_id
            except Exception as exc:
                if "conflict" in str(exc).lower() and attempt < max_retries - 1:
                    time.sleep(0.02 * (attempt + 1))
                    continue
                raise

        raise RuntimeError(f"No se pudo incrementar contador '{counter_id}' tras {max_retries} intentos")