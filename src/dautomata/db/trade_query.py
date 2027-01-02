"""Selección temporal de trades: epoch o fecha (completa/parcial), bordes abiertos.

Semántica: intervalo semiabierto [start, end) en UTC.
  --from parcial  -> inicio del periodo (inclusivo)
  --to   parcial  -> inicio del periodo SIGUIENTE (exclusivo) => periodo completo incluido
  --to   instante -> instante + 1µs (exclusivo) => instante incluido
Naive se interpreta en `tz`; offsets explícitos/Z se respetan.
"""
from __future__ import annotations

import re
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

TimeField = Literal["created_at", "entry_epoch", "exit_epoch"]
TIME_FIELD_CHOICES: tuple[str, ...] = ("created_at", "entry_epoch", "exit_epoch")

_YEAR = re.compile(r"^\d{4}$")
_MONTH = re.compile(r"^\d{4}-\d{2}$")
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DIGITS = re.compile(r"^\d+$")


def resolve_tz(name: str) -> tzinfo:
    """'UTC', 'Z', offset '+02:00'/'-0500', o IANA ('America/Caracas')."""
    s = name.strip()
    if s.upper() in ("UTC", "Z", "GMT"):
        return UTC
    m = re.fullmatch(r"([+-])(\d{2}):?(\d{2})", s)
    if m:
        sign, hh, mm = m.groups()
        delta = timedelta(hours=int(hh), minutes=int(mm))
        from datetime import timezone
        return timezone(-delta if sign == "-" else delta)
    try:
        return ZoneInfo(s)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(
            f"Zona horaria desconocida o no disponible: {name!r}. "
            f"Usa UTC, un offset ('-04:00'), o instala el paquete 'tzdata' "
            f"para nombres IANA (pip install tzdata)."
        ) from exc


def _next_month(d: date, tz: tzinfo) -> datetime:
    y, m = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
    return datetime.combine(date(y, m, 1), time.min, tzinfo=tz)


def parse_bound(text: str, *, is_end: bool, tz: tzinfo) -> datetime:
    """Convierte un bound (epoch, fecha parcial o ISO) a datetime aware UTC.

    Precedencia explícita: YYYY (4 dígitos) es AÑO, no epoch.
    Epoch requiere != 4 dígitos (>=13 => milisegundos, si no segundos).
    `is_end=True` devuelve límite exclusivo (parcial: periodo siguiente; instante: +1µs).
    """
    s = text.strip()
    if not s:
        raise ValueError("Bound vacío")

    # 1) Año parcial PRIMERO: "2027" es un año, no 2027 segundos desde epoch.
    if _YEAR.fullmatch(s):
        y = int(s)
        start = datetime.combine(date(y, 1, 1), time.min, tzinfo=tz)
        out = datetime.combine(date(y + 1, 1, 1), time.min, tzinfo=tz) if is_end else start
        return out.astimezone(UTC)

    # 2) Epoch puro (cualquier longitud salvo 4, que ya se trató como año).
    if _DIGITS.fullmatch(s):
        n = int(s)
        secs = n / 1000.0 if len(s) >= 13 else float(n)
        dt = datetime.fromtimestamp(secs, UTC)
        return dt + timedelta(microseconds=1) if is_end else dt

    if _MONTH.fullmatch(s):
        y, m = (int(x) for x in s.split("-"))
        start = datetime.combine(date(y, m, 1), time.min, tzinfo=tz)
        out = _next_month(start.date(), tz) if is_end else start
        return out.astimezone(UTC)

    if _DAY.fullmatch(s):
        y, m, d = (int(x) for x in s.split("-"))
        start = datetime.combine(date(y, m, d), time.min, tzinfo=tz)
        nxt = datetime.combine(start.date() + timedelta(days=1), time.min, tzinfo=tz)
        return (nxt if is_end else start).astimezone(UTC)

    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"Bound inválido: {text!r}. Usa epoch, YYYY, YYYY-MM, YYYY-MM-DD o ISO 8601."
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    dt = dt.astimezone(UTC)
    return dt + timedelta(microseconds=1) if is_end else dt

def doc_timestamp(doc: dict[str, Any], field: TimeField) -> datetime | None:
    """Extrae el timestamp del doc crudo. None si falta o es ilegible."""
    raw = doc.get(field)
    if raw is None:
        return None
    if field == "created_at":
        if isinstance(raw, datetime):
            dt = raw
        elif isinstance(raw, str):
            try:
                dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except ValueError:
                return None
        else:
            return None
    else:
        try:
            dt = datetime.fromtimestamp(float(raw), UTC)
        except (TypeError, ValueError, OSError, OverflowError):
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


class TradeRangeSpec(BaseModel):
    """Rango temporal validado. `end` es exclusivo. None => borde abierto."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    start: datetime | None = None
    end: datetime | None = None
    time_field: TimeField = "created_at"

    @field_validator("start", "end")
    @classmethod
    def _aware_utc(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        if v.tzinfo is None:
            raise ValueError("Los límites deben ser timezone-aware")
        return v.astimezone(UTC)

    @model_validator(mode="after")
    def _ordered(self) -> TradeRangeSpec:
        if self.start is not None and self.end is not None and self.start >= self.end:
            raise ValueError(
                f"Rango vacío o invertido: start={self.start.isoformat()} >= end={self.end.isoformat()}"
            )
        return self

    @property
    def is_unbounded(self) -> bool:
        return self.start is None and self.end is None

    @classmethod
    def from_cli(
        cls,
        *,
        from_bound: str | None = None,
        to_bound: str | None = None,
        tz: str = "UTC",
        time_field: TimeField = "created_at",
    ) -> TradeRangeSpec:
        zone = resolve_tz(tz)
        return cls(
            start=parse_bound(from_bound, is_end=False, tz=zone) if from_bound else None,
            end=parse_bound(to_bound, is_end=True, tz=zone) if to_bound else None,
            time_field=time_field,
        )

    def matches(self, doc: dict[str, Any]) -> bool:
        """Sin rango => todo pasa. Con rango, docs sin timestamp legible se excluyen."""
        if self.is_unbounded:
            return True
        ts = doc_timestamp(doc, self.time_field)
        if ts is None:
            return False
        if self.start is not None and ts < self.start:
            return False
        if self.end is not None and ts >= self.end:
            return False
        return True

    def describe(self) -> str:
        lo = self.start.isoformat() if self.start else "-inf"
        hi = self.end.isoformat() if self.end else "+inf"
        return f"{self.time_field} en [{lo}, {hi})"