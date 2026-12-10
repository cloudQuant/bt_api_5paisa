"""Instrument rules projection from official 5paisa `ScripMaster/segment/{segment}` CSV/JSON.

Grounded in official 5paisa ScripMaster endpoint:
- Public dump URL (no authentication required):
  `https://openapi.5paisa.com/VendorsAPI/Service1.svc/ScripMaster/segment/All`
  (also supports `nse_eq`, `bse_eq`, `nse_fo`, `bse_fo`, `mcx_fo`, `ncdex_fo`)
- CSV columns:
  `Exch`, `ExchType`, `ScripCode`, `Name`, `Series` (or `ScripType`), `Expiry`, `CpType`,
  `StrikeRate`, `WireCat`, `ISIN`, `FullName`, `LotSize`, `AllowedToTrade`, `QtyLimit`,
  `Multiplier`, `Underlyer`, `Root` (`SymbolRoot`), `TickSize`, `COBOAllowed`
- Note: Unlike Angel One's paise-scaled ScripMaster, 5paisa `ScripMaster` reports `TickSize`
  and `StrikeRate` directly in **INR Rupees** (e.g. `TickSize=0.05`, `StrikeRate=45000.00`).
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_5paisa.normalization import to_decimal
from bt_api_5paisa.symbol_codec import VALID_5PAISA_SEGMENTS

__all__ = [
    "parse_5paisa_scrip_master_csv",
    "project_5paisa_instrument_rules",
]

_DERIVATIVE_EXCH_TYPES: frozenset[str] = frozenset({"D", "U", "M"})
_NON_OPTION_CP_TYPES: frozenset[str] = frozenset(
    {
        "XX",
        "EQ",
        "BE",
        "BL",
        "BZ",
        "FUT",
        "FUTIDX",
        "FUTSTK",
        "FUTCOM",
        "FUTCUR",
        "FUTIRC",
        "INDEX",
        "UND",
    }
)


def parse_5paisa_scrip_master_csv(csv_text: str) -> list[dict[str, str]]:
    """Parse official 5paisa ScripMaster CSV text into normalized row dicts."""
    stripped = csv_text.strip()
    if not stripped:
        return []
    reader = csv.DictReader(io.StringIO(stripped))
    out: list[dict[str, str]] = []
    for raw_row in reader:
        clean_row = {
            str(k).strip(): str(v).strip()
            for k, v in raw_row.items()
            if k is not None and v is not None
        }
        if clean_row:
            out.append(clean_row)
    return out


def _extract_scrip_rows(payload: Any) -> Sequence[Mapping[str, Any]]:
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    if isinstance(payload, str):
        stripped = payload.strip()
        if not stripped:
            return ()
        if stripped.startswith(("[", "{")):
            return _extract_scrip_rows(json.loads(stripped))
        return parse_5paisa_scrip_master_csv(stripped)
    if isinstance(payload, list | tuple):
        return [r for r in payload if isinstance(r, Mapping)]
    if isinstance(payload, Mapping):
        for key in ("Data", "data", "scrips"):
            val = payload.get(key)
            if isinstance(val, list | tuple):
                return [r for r in val if isinstance(r, Mapping)]
        if any(k in payload for k in ("ScripCode", "scripcode", "scrip_code")):
            return [payload]
    return ()


def _get_field(row: Mapping[str, Any], *names: str) -> Any:
    lower = {str(k).lower(): v for k, v in row.items()}
    for name in names:
        if name in row:
            return row[name]
        low = name.lower()
        if low in lower:
            return lower[low]
    return None


def _normalize_expiry(raw_expiry: Any) -> str | None:
    if raw_expiry is None:
        return None
    text = str(raw_expiry).strip()
    if not text or text in {"0", "-1", "1980-01-01", "01 Jan 1980"}:
        return None
    # Strip trailing time like `"2026-03-26 14:30:00"` -> `"2026-03-26"`
    date_part = text.split(" ")[0].split("T")[0]
    for fmt in ("%Y-%m-%d", "%d %b %Y", "%d-%b-%Y", "%d/%m/%Y"):
        try:
            dt = datetime.strptime(date_part, fmt)
            if dt.year <= 1980:
                return None
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    return text


def _detect_option_right(
    row: Mapping[str, Any],
    name: str,
    *,
    exch_type: str,
) -> Literal["C", "P"] | None:
    """Detect Call (`'C'`) or Put (`'P'`) option right strictly on derivative segments."""
    if exch_type not in _DERIVATIVE_EXCH_TYPES:
        return None

    cp_primary = str(_get_field(row, "CpType") or "").strip().upper()
    if cp_primary in {"CE", "CALL", "CA"}:
        return "C"
    if cp_primary in {"PE", "PUT", "PA"}:
        return "P"
    if cp_primary in _NON_OPTION_CP_TYPES:
        return None

    series_val = str(_get_field(row, "ScripType", "Series") or "").strip().upper()
    if series_val in {"CE", "CALL", "CA"}:
        return "C"
    if series_val in {"PE", "PUT", "PA"}:
        return "P"
    if series_val in _NON_OPTION_CP_TYPES:
        return None

    if not cp_primary and not series_val:
        up_name = name.strip().upper()
        if up_name.endswith(" CE"):
            return "C"
        if up_name.endswith(" PE"):
            return "P"
    return None


def project_5paisa_instrument_rules(
    payload: Any,
    *,
    market_type: str = "STK",
) -> tuple[InstrumentSpec, ...]:
    """Project 5paisa ScripMaster CSV/JSON rows into frozen `InstrumentSpec` tuples."""
    norm_mkt = str(market_type or "STK").strip().upper()
    rows = _extract_scrip_rows(payload)
    specs: list[InstrumentSpec] = []

    for row in rows:
        allowed = str(_get_field(row, "AllowedToTrade") or "Y").strip().upper()
        if allowed in {"N", "FALSE", "0"}:
            continue

        exch = str(_get_field(row, "Exch", "Exchange") or "").strip().upper()
        exch_type = str(_get_field(row, "ExchType", "ExchangeType") or "").strip().upper()
        if (exch, exch_type) not in VALID_5PAISA_SEGMENTS:
            continue

        raw_code = _get_field(row, "ScripCode", "Token")
        code_dec = to_decimal(raw_code, "0")
        if code_dec <= Decimal("0") or code_dec != code_dec.to_integral_value():
            continue
        scrip_code = int(code_dec)

        lot_dec = to_decimal(_get_field(row, "LotSize", "MarketLot"), "1")
        if lot_dec <= Decimal("0"):
            lot_dec = Decimal("1")

        default_tick = Decimal("0.0025") if exch_type == "U" else Decimal("0.05")
        tick_raw = _get_field(row, "TickSize")
        tick_dec = (
            to_decimal(tick_raw, str(default_tick)) if tick_raw not in (None, "") else default_tick
        )
        if tick_dec <= Decimal("0"):
            tick_dec = default_tick

        max_qty_raw = to_decimal(_get_field(row, "QtyLimit"), "0")
        max_qty = max_qty_raw if max_qty_raw > Decimal("0") else None

        mult_dec = to_decimal(_get_field(row, "Multiplier"), "1")
        if mult_dec <= Decimal("0"):
            mult_dec = Decimal("1")

        name_str = str(
            _get_field(row, "Name", "SymbolRoot", "Root", "Symbol") or scrip_code
        ).strip()
        opt_right = _detect_option_right(row, name_str, exch_type=exch_type)
        strike_raw = to_decimal(_get_field(row, "StrikeRate"), "0")
        strike_dec = strike_raw if (opt_right is not None and strike_raw > Decimal("0")) else None

        canon = f"{exch}:{exch_type}:{scrip_code}"
        iid = InstrumentId(
            venue="5PAISA",
            market_type=norm_mkt,
            canonical_symbol=canon,
            native_symbol=canon,
            base_ccy=name_str or str(scrip_code),
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=f"{exch}:{exch_type}",
            conid=scrip_code,
            expiry=_normalize_expiry(_get_field(row, "Expiry")),
            option_right=opt_right,
            strike=strike_dec,
        )
        specs.append(
            InstrumentSpec(
                instrument_id=iid,
                native_quantity_unit="shares",
                tick_size=tick_dec,
                lot_size=lot_dec,
                min_qty=lot_dec,
                max_qty=max_qty,
                contract_multiplier=mult_dec,
            )
        )

    return tuple(specs)
