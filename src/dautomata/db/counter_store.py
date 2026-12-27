from datetime import UTC, datetime
import logging
import time
from typing import TypeVar
from pydantic import BaseModel

from dautomata.config.settings import settings
from dautomata.db.manager import CouchDBManager, create_manager_from_settings

ModelT = TypeVar("ModelT", bound=BaseModel)

logger = logging.getLogger(__name__)
logger.setLevel(logging.WARNING)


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

    @staticmethod
    def _unpack_save_result(save_result) -> tuple[str, str]:
        if isinstance(save_result, tuple) and len(save_result) == 3:
            doc_id, ok, rev = save_result
            if not ok or not doc_id:
                raise RuntimeError(f"CouchDB no confirmó el guardado: {save_result!r}")
            return str(doc_id), str(rev)

        if isinstance(save_result, tuple) and len(save_result) == 2:
            doc_id, rev = save_result
            return str(doc_id), str(rev)

        raise RuntimeError(f"Respuesta inesperada de db.save(): {save_result!r}")

    def _save_model(self, model: ModelT, payload: dict | None = None, max_retries: int = 3) -> ModelT:
        if hasattr(model, "updated_at"):
            setattr(model, "updated_at", datetime.now(UTC))

        for attempt in range(max_retries):
            doc_payload = (
                payload
                if payload is not None
                else model.model_dump(mode="json", by_alias=True, exclude_none=True)
            )
            try:
                doc_id, rev = self._unpack_save_result(self._db.save(doc_payload))
                if hasattr(model, "id"):
                    setattr(model, "id", doc_id)
                if hasattr(model, "rev"):
                    setattr(model, "rev", rev)
                return model
            except Exception as exc:
                doc_id = doc_payload.get("_id")
                if "conflict" in str(exc).lower() and doc_id and attempt < max_retries - 1:
                    latest = self._db.get(str(doc_id))
                    if latest and "_rev" in latest:
                        if hasattr(model, "rev"):
                            setattr(model, "rev", latest["_rev"])
                        if payload is None:
                            continue
                raise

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
                self._save_model(counter, payload=counter.to_couch_doc())
                return counter.last_id
            except Exception as exc:
                if "conflict" in str(exc).lower() and attempt < max_retries - 1:
                    time.sleep(0.02 * (attempt + 1))
                    continue
                raise

        raise RuntimeError(
            f"No se pudo incrementar contador '{counter_id}' tras {max_retries} intentos"
        )