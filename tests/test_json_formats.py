import json
import math
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum

from dautomata.exporters.json_formats import dumps_json_array, normalize_format, sanitize, write_json_array


class Color(Enum):
    RED = "red"


def test_sanitize_tipos():
    obj = {"d": Decimal("1.23"), "t": datetime(2026, 1, 1, tzinfo=UTC),
           "e": Color.RED, "nan": float("nan"), "inf": float("inf"), "s": {1, 2}}
    out = sanitize(obj)
    assert out["d"] == "1.23" and out["t"].startswith("2026-01-01T")
    assert out["e"] == "red" and out["nan"] is None and out["inf"] is None
    assert sorted(out["s"]) == [1, 2]


def test_json_legible_y_minificado_utf8():
    rows = [{"sym": "1HZ100V", "nota": "señal", "x": 1}]
    pretty = dumps_json_array(rows)
    mini = dumps_json_array(rows, minified=True)
    assert "\n" in pretty and "señal" in pretty
    assert "\n" not in mini and " " not in mini and "señal" in mini
    assert json.loads(pretty) == json.loads(mini) == rows


def test_write_json_array_roundtrip(tmp_path):
    p = write_json_array([{"a": 1}], tmp_path / "x.json", minified=True)
    assert json.loads(p.read_text(encoding="utf-8")) == [{"a": 1}]


def test_alias_compact():
    assert normalize_format("json-compact") == "json-min"
    assert normalize_format("jsonl") == "jsonl"


def test_cli_export_acepta_nuevos_formatos():
    from dautomata.cli import build_parser
    for f in ("json", "json-min", "json-compact", "jsonl", "both", "csv"):
        a = build_parser().parse_args(["export", "--format", f])
        assert a.format == f