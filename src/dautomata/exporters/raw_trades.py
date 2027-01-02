"""Exportación de documentos CRUDOS de trades (dict) a json / json-min / jsonl.

No pasa por Pydantic: preserva _id, _rev y todo campo presente en CouchDB.
Reutiliza json_formats (UTF-8, ensure_ascii=False, NaN/Inf -> null).
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable, Sequence

from dautomata.exporters.json_formats import sanitize, write_json_array


class RawTradeExporter:
    """Serialización sin estado de dicts crudos de CouchDB."""

    @staticmethod
    def _prepare(filepath: str | Path) -> Path:
        target = Path(filepath)
        target.parent.mkdir(parents=True, exist_ok=True)
        return target

    @staticmethod
    def to_json(
        docs: Iterable[dict[str, Any]],
        filepath: str | Path,
        *,
        minified: bool = False,
    ) -> Path:
        """Array JSON estándar. minified=True => json-min."""
        rows: Sequence[dict[str, Any]] = [dict(d) for d in docs]
        return write_json_array(rows, filepath, minified=minified)

    @staticmethod
    def to_jsonl(docs: Iterable[dict[str, Any]], filepath: str | Path) -> Path:
        """Una línea JSON por documento, sin truncar campos."""
        target = RawTradeExporter._prepare(filepath)
        with open(target, "w", encoding="utf-8", newline="\n") as f:
            for doc in docs:
                f.write(json.dumps(sanitize(doc), ensure_ascii=False, allow_nan=False) + "\n")
        return target