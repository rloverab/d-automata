"""Exportación genérica de filas de métricas (modelos Pydantic v2) a CSV/JSONL.

Mismas convenciones que `utils.DbTradeExporter`: métodos estáticos sin estado,
creación automática de directorios padre, cabeceras CSV como unión ordenada de
claves y JSONL con una línea JSON por registro.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence, Set

from pydantic import BaseModel


class MetricsExporter:
    """Serialización de cualquier BaseModel de métricas (StreakRun, StreakStats, ...)."""

    _DEFAULT_EXCLUDED_FIELDS: Set[str] = set()

    @staticmethod
    def _prepare_filepath(filepath: str | Path) -> Path:
        path = Path(filepath)
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @staticmethod
    def _get_dump_data(
        row: BaseModel,
        exclude_fields: Optional[Iterable[str]] = None,
    ) -> dict[str, Any]:
        final_exclude = (
            MetricsExporter._DEFAULT_EXCLUDED_FIELDS.union(set(exclude_fields))
            if exclude_fields
            else MetricsExporter._DEFAULT_EXCLUDED_FIELDS
        )
        return row.model_dump(mode="json", exclude=final_exclude)

    @staticmethod
    def to_jsonl(
        rows: Iterable[BaseModel],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
    ) -> None:
        """Exporta una colección de filas a JSONL (una línea por registro)."""
        target = MetricsExporter._prepare_filepath(filepath)
        with open(target, "w", encoding="utf-8") as f:
            for row in rows:
                data = MetricsExporter._get_dump_data(row, exclude_fields=exclude_fields)
                f.write(json.dumps(data, ensure_ascii=False, default=str) + "\n")

    @staticmethod
    def to_json(
        rows: Iterable[BaseModel],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
        minified: bool = False,
    ) -> None:
        from dautomata.exporters.json_formats import write_json_array
        dumped = [MetricsExporter._get_dump_data(r, exclude_fields=exclude_fields) for r in rows]
        write_json_array(dumped, filepath, minified=minified)
        
    @staticmethod
    def to_csv(
        rows: Sequence[BaseModel],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
    ) -> None:
        """Exporta una secuencia de filas a CSV (cabecera = unión ordenada de claves)."""
        if not rows:
            return

        target = MetricsExporter._prepare_filepath(filepath)
        dumped = [
            MetricsExporter._get_dump_data(row, exclude_fields=exclude_fields)
            for row in rows
        ]

        headers: list[str] = []
        seen: set[str] = set()
        for row in dumped:
            for key in row.keys():
                if key not in seen:
                    seen.add(key)
                    headers.append(key)

        with open(target, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(dumped)