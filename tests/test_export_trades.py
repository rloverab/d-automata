from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from dautomata.db.trade_query import TradeRangeSpec, doc_timestamp, parse_bound, resolve_tz
from dautomata.exporters.raw_trades import RawTradeExporter

E0 = 1_798_861_416  # 2027-01-02T03:43:36Z aprox


def _doc(i: int, **kw) -> dict:
    d = {
        "_id": f"trade-{i:04d}",
        "_rev": f"1-abc{i}",
        "docType": "trade",
        "symbol": "1HZ100V",
        "strategy": "VolatilitySqueezeStrategy",
        "direction": "CALL",
        "duration": 3,
        "stake": 1.98,
        "payout": 3.76,
        "profit": -1.98,
        "result": "loss",
        "remaining_capital": 13.02,
        "created_at": datetime(2027, 1, 2, 3, 43, 41, tzinfo=UTC).isoformat(),
        "entry_epoch": E0,
        "exit_epoch": E0 + 4,
        "is_cooldown": False,
        "extras": {"ensemble": {"winner_strategy": "volatility_squeeze"}},
        "campo_futuro_no_declarado": {"a": [1, 2, 3]},   # ← debe sobrevivir
    }
    d.update(kw)
    return d


# ---------------- parsing de bounds ----------------

def test_anio_parcial_from_y_to():
    s = TradeRangeSpec.from_cli(from_bound="2027", to_bound="2027")
    assert s.start == datetime(2027, 1, 1, tzinfo=UTC)
    assert s.end == datetime(2028, 1, 1, tzinfo=UTC)      # año completo incluido


def test_mes_parcial_incluye_todo_el_mes():
    s = TradeRangeSpec.from_cli(from_bound="2027-01", to_bound="2027-01")
    assert s.start == datetime(2027, 1, 1, tzinfo=UTC)
    assert s.end == datetime(2027, 2, 1, tzinfo=UTC)


def test_diciembre_rodia_al_anio_siguiente():
    s = TradeRangeSpec.from_cli(to_bound="2027-12")
    assert s.end == datetime(2028, 1, 1, tzinfo=UTC)


def test_dia_parcial_cubre_24h():
    s = TradeRangeSpec.from_cli(from_bound="2027-01-02", to_bound="2027-01-02")
    assert s.start == datetime(2027, 1, 2, tzinfo=UTC)
    assert s.end == datetime(2027, 1, 3, tzinfo=UTC)


def test_epoch_segundos_y_milisegundos():
    a = TradeRangeSpec.from_cli(from_bound=str(E0))
    b = TradeRangeSpec.from_cli(from_bound=str(E0 * 1000))
    assert a.start == b.start == datetime.fromtimestamp(E0, UTC)


def test_iso_con_z_y_offset_equivalentes():
    a = TradeRangeSpec.from_cli(from_bound="2027-01-02T03:43:41Z")
    b = TradeRangeSpec.from_cli(from_bound="2027-01-02T05:43:41+02:00")
    assert a.start == b.start


def test_naive_usa_tz_indicada():
    s = TradeRangeSpec.from_cli(from_bound="2027-01-02T00:00:00", tz="-04:00")
    assert s.start == datetime(2027, 1, 2, 4, 0, tzinfo=UTC)


def test_to_instante_es_inclusivo():
    s = TradeRangeSpec.from_cli(to_bound="2027-01-02T03:43:41Z")
    assert s.matches(_doc(1, created_at="2027-01-02T03:43:41+00:00")) is True


def test_tz_iana_valida():
    try:
        zone = resolve_tz("America/Caracas")
    except ValueError:
        pytest.skip("tzdata no instalado: nombres IANA no disponibles en este entorno")
    assert zone is not None
    with pytest.raises(ValueError):
        resolve_tz("Marte/Olympus")


# ---------------- bordes abiertos y validación ----------------

def test_sin_rango_todo_pasa():
    s = TradeRangeSpec.from_cli()
    assert s.is_unbounded and s.matches(_doc(1)) and s.matches(_doc(2, created_at=None))


def test_solo_inicio():
    s = TradeRangeSpec.from_cli(from_bound="2027-01-02")
    assert s.end is None
    assert s.matches(_doc(1)) is True
    assert s.matches(_doc(2, created_at="2027-01-01T23:59:59+00:00")) is False


def test_solo_fin():
    s = TradeRangeSpec.from_cli(to_bound="2027-01-02")
    assert s.start is None
    assert s.matches(_doc(1, created_at="2027-01-02T23:59:59+00:00")) is True
    assert s.matches(_doc(2, created_at="2027-01-03T00:00:00+00:00")) is False


def test_rango_invertido_rechazado():
    with pytest.raises(ValidationError, match="invertido"):
        TradeRangeSpec.from_cli(from_bound="2027-02", to_bound="2027-01")


def test_rango_vacio_mismo_instante_rechazado():
    with pytest.raises(ValidationError):
        TradeRangeSpec(start=datetime(2027, 1, 1, tzinfo=UTC),
                         end=datetime(2027, 1, 1, tzinfo=UTC))


def test_bound_ilegible_rechazado():
    with pytest.raises(ValueError, match="Bound inválido"):
        parse_bound("no-es-fecha", is_end=False, tz=UTC)


def test_naive_en_modelo_rechazado():
    with pytest.raises(ValidationError):
        TradeRangeSpec(start=datetime(2027, 1, 1))


def test_doc_sin_timestamp_excluido_solo_con_rango():
    s = TradeRangeSpec.from_cli(from_bound="2027-01")
    assert s.matches(_doc(1, created_at=None)) is False
    assert TradeRangeSpec.from_cli().matches(_doc(1, created_at=None)) is True


def test_time_field_entry_epoch():
    s = TradeRangeSpec.from_cli(from_bound=str(E0), to_bound=str(E0 + 10),
                                time_field="entry_epoch")
    assert s.matches(_doc(1)) is True
    assert s.matches(_doc(2, entry_epoch=E0 - 1)) is False


def test_doc_timestamp_ilegible():
    assert doc_timestamp({"entry_epoch": "abc"}, "entry_epoch") is None
    assert doc_timestamp({"created_at": "nope"}, "created_at") is None


# ---------------- formatos y completitud ----------------

def test_json_por_defecto_preserva_campos_no_declarados(tmp_path):
    p = RawTradeExporter.to_json([_doc(1)], tmp_path / "t.json")
    data = json.loads(p.read_text(encoding="utf-8"))
    assert isinstance(data, list) and len(data) == 1
    d = data[0]
    assert d["_id"] == "trade-0001" and d["_rev"] == "1-abc1"
    assert d["campo_futuro_no_declarado"] == {"a": [1, 2, 3]}
    assert d["extras"]["ensemble"]["winner_strategy"] == "volatility_squeeze"


def test_json_legible_vs_minificado_equivalentes(tmp_path):
    docs = [_doc(1), _doc(2)]
    pretty = RawTradeExporter.to_json(docs, tmp_path / "p.json").read_text(encoding="utf-8")
    mini = RawTradeExporter.to_json(docs, tmp_path / "m.json", minified=True).read_text(encoding="utf-8")
    assert "\n  " in pretty
    assert "\n" not in mini.strip() and ": " not in mini
    assert json.loads(pretty) == json.loads(mini)


def test_jsonl_una_linea_por_doc_sin_truncar(tmp_path):
    p = RawTradeExporter.to_jsonl([_doc(1), _doc(2)], tmp_path / "t.jsonl")
    lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 2
    assert json.loads(lines[0])["campo_futuro_no_declarado"] == {"a": [1, 2, 3]}


def test_utf8_sin_escapar(tmp_path):
    p = RawTradeExporter.to_json([_doc(1, nota="señal")], tmp_path / "u.json")
    assert "señal" in p.read_text(encoding="utf-8")


def test_nan_se_convierte_a_null(tmp_path):
    p = RawTradeExporter.to_json([_doc(1, raro=float("nan"))], tmp_path / "n.json")
    assert json.loads(p.read_text(encoding="utf-8"))[0]["raro"] is None


def test_coleccion_vacia_json_es_array_vacio(tmp_path):
    p = RawTradeExporter.to_json([], tmp_path / "e.json")
    assert json.loads(p.read_text(encoding="utf-8")) == []


# ---------------- CLI ----------------

def test_cli_export_trades_default_json():
    from dautomata.cli import build_parser
    a = build_parser().parse_args(["export-trades"])
    assert a.format == "json" and a.from_bound is None and a.to_bound is None
    assert a.time_field == "created_at" and a.tz == "UTC"
    assert a.exclude_cooldown is False and a.cooldown_only is False


def test_cli_export_trades_rangos_y_formatos():
    from dautomata.cli import build_parser
    for f in ("json", "jsonl", "json-min", "json-compact"):
        a = build_parser().parse_args(
            ["export-trades", "--from", "2027-01", "--to", "2027-01-02", "--format", f]
        )
        assert a.format == f and a.from_bound == "2027-01" and a.to_bound == "2027-01-02"


def test_cli_export_legacy_intacto():
    from dautomata.cli import build_parser
    a = build_parser().parse_args(["export"])
    assert a.format == "both"          # retrocompatibilidad preserved


def test_cli_cooldown_flags_mutuamente_exclusivos():
    from dautomata.cli import build_parser
    with pytest.raises(SystemExit):
        build_parser().parse_args(["export-trades", "--exclude-cooldown", "--cooldown-only"])