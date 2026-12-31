import csv
import json
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence, Set

from dautomata.db.models import TradeRecord


class DbTradeExporter:
    """
    Clase utilitaria para la serialización de TradeRecord (persistidos en CouchDB).
    Utiliza métodos estáticos para operaciones de I/O sin estado.
    """

    _DEFAULT_EXCLUDED_FIELDS: Set[str] = set()

    @staticmethod
    def _prepare_filepath(filepath: str | Path) -> Path:
        """Convierte a Path y crea los directorios padre si no existen."""
        path = Path(filepath)
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @staticmethod
    def _get_dump_data(
        trade: TradeRecord,
        exclude_fields: Optional[Iterable[str]] = None,
        flatten_extras: bool = False,
        by_alias: bool = True,
    ) -> dict[str, Any]:
        """Serializa un TradeRecord aplicando exclusiones y aplanado opcional de extras."""
        final_exclude = (
            DbTradeExporter._DEFAULT_EXCLUDED_FIELDS.union(set(exclude_fields))
            if exclude_fields
            else DbTradeExporter._DEFAULT_EXCLUDED_FIELDS
        )
        data: dict[str, Any] = trade.model_dump(
            mode="json",
            by_alias=by_alias,
            exclude=final_exclude,
        )

        if flatten_extras and "extras" in data and isinstance(data["extras"], dict):
            extras_dict: dict[str, Any] = data.pop("extras")
            for key, value in extras_dict.items():
                data[f"extra_{key}"] = value

        return data

    @staticmethod
    def to_jsonl(
        trades: Iterable[TradeRecord],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
        by_alias: bool = True,
    ) -> None:
        """Exporta una colección de TradeRecord a formato JSONL."""
        target = DbTradeExporter._prepare_filepath(filepath)
        with open(target, "w", encoding="utf-8") as f:
            for trade in trades:
                data = DbTradeExporter._get_dump_data(
                    trade,
                    exclude_fields=exclude_fields,
                    flatten_extras=False,
                    by_alias=by_alias,
                )
                f.write(json.dumps(data, ensure_ascii=False, default=str) + "\n")

    @staticmethod
    def to_json(
        trades: Iterable[TradeRecord],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
        by_alias: bool = True,
        minified: bool = False,
    ) -> None:
        """JSON estándar (array). minified=True => json-min. jsonl/csv intactos."""
        from dautomata.exporters.json_formats import write_json_array
        rows = [
            DbTradeExporter._get_dump_data(t, exclude_fields=exclude_fields, by_alias=by_alias)
            for t in trades
        ]
        write_json_array(rows, filepath, minified=minified)
        
    @staticmethod
    def to_csv(
        trades: Sequence[TradeRecord],
        filepath: str | Path,
        exclude_fields: Optional[Iterable[str]] = None,
        flatten_extras: bool = True,
        by_alias: bool = True,
    ) -> None:
        """Exporta una secuencia de TradeRecord a formato CSV."""
        if not trades:
            return

        target = DbTradeExporter._prepare_filepath(filepath)
        rows = [
            DbTradeExporter._get_dump_data(
                trade,
                exclude_fields=exclude_fields,
                flatten_extras=flatten_extras,
                by_alias=by_alias,
            )
            for trade in trades
        ]

        headers: list[str] = []
        seen: set[str] = set()
        for row in rows:
            for key in row.keys():
                if key not in seen:
                    seen.add(key)
                    headers.append(key)

        with open(target, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)