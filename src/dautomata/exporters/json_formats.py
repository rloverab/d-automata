"""Formatos JSON estándar (json / json-min) compartidos por todos los exporters.

jsonl y csv NO cambian. json = array JSON legible (indent=2);
json-min (alias json-compact) = array JSON minificado.
UTF-8 sin BOM, ensure_ascii=False, allow_nan=False (NaN/Inf -> null).
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Any, Final, Iterable
from uuid import UUID

JSON_FORMAT_CHOICES: Final[tuple[str, ...]] = (
    "both", "jsonl", "csv", "json", "json-min", "json-compact",
)


def normalize_format(fmt: str) -> str:
    """json-compact es alias histórico de json-min."""
    return "json-min" if fmt == "json-compact" else fmt


def sanitize(obj: Any) -> Any:
    """Convierte recursivamente a tipos JSON estrictos (sin NaN/Inf)."""
    if obj is None or isinstance(obj, (str, bool, int)):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, Decimal):
        return str(obj)  # preserva precisión exacta (documentado)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Enum):
        return sanitize(obj.value)
    if isinstance(obj, UUID):
        return str(obj)
    if isinstance(obj, dict):
        return {str(k): sanitize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [sanitize(v) for v in obj]
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    return str(obj)  # último recurso explícito (equivale al default=str previo)


def dumps_json_array(rows: Iterable[dict[str, Any]], *, minified: bool = False) -> str:
    payload = [sanitize(r) for r in rows]
    if minified:
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False)


def write_json_array(
    rows: Iterable[dict[str, Any]], filepath: str | Path, *, minified: bool = False
) -> Path:
    target = Path(filepath)
    target.parent.mkdir(parents=True, exist_ok=True)
    text = dumps_json_array(rows, minified=minified)
    with open(target, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
        f.write("\n")
    return target