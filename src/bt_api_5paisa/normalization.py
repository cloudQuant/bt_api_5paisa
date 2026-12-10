"""Decimal normalization, WCF `/Date(...)` & IST timestamps, intervals, and `RemoteOrderID` rules.

Grounded in official 5paisa Xstream API specifications (`https://xstream.5paisa.com/dev-docs`):
1. Price unit:
   - All 5paisa REST (`V1/MarketFeed`, `MarketSnapshot`, `V2/MarketDepth`, `V2/historical`,
     `V1/PlaceOrderRequest`, `V4/OrderBook`, `V1/TradeBook`, `V3/Holding`, `V3/NetPositionNetWise`,
     `V4/Margin`) and WebSocket (`MarketFeedV3`, `MarketDepthService`) fields report prices in
     **INR Rupees** (`Decimal`).
2. Timestamps:
   - WCF endpoints return `/Date(1706956047000+0530)/` or `/Date(1706956047000)/` (epoch ms).
   - WebSocket feeds occasionally emit negative WCF sentinel `/Date(-62135596800000)/` (`.NET`
     `DateTime.MinValue` `0001-01-01`), which MUST fall back cleanly rather than raising `OSError`
     or producing year-0001 timestamps.
   - V2 Historical Candles return IST ISO strings `"2022-07-19T09:15:00"` (`Asia/Kolkata`).
3. Historical candle intervals (`GET /V2/historical/{Exch}/{ExchType}/{ScripCode}/{Interval}`):
   - Official intervals: `1m`, `3m`, `5m`, `10m`, `15m`, `30m`, `60m` (`1h`), `1d`.
   - Intraday max lookback: 180 days (6 months); `1d` has unlimited history.
   - Unsupported intervals (e.g. `'1W'`) fail closed with `ContractError`.
4. `RemoteOrderID`:
   - 5paisa `V1/PlaceOrderRequest` accepts `RemoteOrderID` (client-correlated order tag) and
     `V3/OrderStatus` resolves `(Exch, RemoteOrderID)` -> `ExchOrderID`.
"""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from bt_api_base.contracts.errors import (
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import InstrumentSpec, OrderRequest
from bt_api_base.contracts.plugins import VenueNormalizationSpec

_IST = ZoneInfo("Asia/Kolkata")
_WCF_DATE_RE = re.compile(r"/Date\(\s*(-?\d+)(?:[+-]\d{4})?\s*\)/")
_REMOTE_OID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_TIME_ONLY_RE = re.compile(r"^(\d{1,2}):(\d{2}):(\d{2})$")

FIVEPAISA_MAX_REMOTE_ORDER_ID_LEN = 32
MAX_DECIMAL_STR_LEN = 64
MAX_DECIMAL_ABS_EXPONENT = 28
ALLOWED_5PAISA_QUANTITY_UNITS: frozenset[str] = frozenset({"shares", "lots", "base"})

# Official V2 Historical intervals -> `(api_interval, interval_seconds, max_days)`
TIMEFRAME_TO_5PAISA_INTERVAL: dict[str, tuple[str, int, int]] = {
    "1m": ("1m", 60, 30),
    "1min": ("1m", 60, 30),
    "3m": ("3m", 180, 60),
    "3min": ("3m", 180, 60),
    "5m": ("5m", 300, 90),
    "5min": ("5m", 300, 90),
    "10m": ("10m", 600, 120),
    "10min": ("10m", 600, 120),
    "15m": ("15m", 900, 180),
    "15min": ("15m", 900, 180),
    "30m": ("30m", 1800, 180),
    "30min": ("30m", 1800, 180),
    "60m": ("60m", 3600, 180),
    "1h": ("60m", 3600, 180),
    "1hour": ("60m", 3600, 180),
    "1d": ("1d", 86400, 3650),
    "d": ("1d", 86400, 3650),
    "day": ("1d", 86400, 3650),
}

_IST_DATETIME_FORMATS: tuple[str, ...] = (
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%d-%b-%Y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%Y-%m-%d",
    "%d-%b-%Y",
)

__all__ = [
    "ALLOWED_5PAISA_QUANTITY_UNITS",
    "FIVEPAISA_MAX_REMOTE_ORDER_ID_LEN",
    "MAX_DECIMAL_ABS_EXPONENT",
    "MAX_DECIMAL_STR_LEN",
    "TIMEFRAME_TO_5PAISA_INTERVAL",
    "build_5paisa_normalization_spec",
    "derive_5paisa_remote_order_id",
    "fill_cursor_sort_key",
    "format_5paisa_date_ist",
    "is_fill_after_cursor",
    "parse_5paisa_fills_cursor",
    "parse_5paisa_timestamp_utc",
    "parse_strict_bool",
    "parse_strict_int",
    "parse_wcf_epoch_ms",
    "resolve_5paisa_candle_interval",
    "resolve_order_quantity_shares",
    "to_decimal",
    "validate_5paisa_quantity_unit",
]


def build_5paisa_normalization_spec() -> VenueNormalizationSpec:
    """Declarative normalization spec for `5PAISA___STK`."""
    return VenueNormalizationSpec(
        venue="5PAISA",
        market_type="STK",
        default_quantity_unit="shares",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def _check_decimal_bounds(dec: Decimal, *, raw: Any) -> Decimal:
    if not dec.is_finite():
        raise ContractError(f"[5PAISA] Non-finite numeric value {raw!r}")
    exp = dec.as_tuple().exponent
    if not isinstance(exp, int) or abs(exp) > MAX_DECIMAL_ABS_EXPONENT:
        raise ContractError(f"[5PAISA] Numeric exponent out of bounds in {raw!r}")
    if dec != Decimal("0") and abs(dec.adjusted()) > MAX_DECIMAL_ABS_EXPONENT:
        raise ContractError(f"[5PAISA] Numeric magnitude out of bounds in {raw!r}")
    return dec


def to_decimal(raw: Any, default: str | None = "0") -> Decimal:
    """Convert numeric/string input to exact bounded finite `Decimal`."""
    if raw is None or isinstance(raw, bool):
        if default is None:
            raise ContractError(f"[5PAISA] Cannot convert {raw!r} to Decimal")
        return Decimal(default)
    if isinstance(raw, Decimal):
        return _check_decimal_bounds(raw, raw=raw)
    if isinstance(raw, int):
        if abs(raw) >= 10 ** (MAX_DECIMAL_ABS_EXPONENT + 1):
            raise ContractError(f"[5PAISA] Integer magnitude out of bounds: {raw!r}")
        return Decimal(raw)
    text = str(raw) if isinstance(raw, float) else str(raw).strip()
    if text.startswith("- ") or text.startswith("+ "):
        text = text[0] + text[2:].strip()
    text = text.replace(",", "")
    if not text:
        if default is None:
            raise ContractError("[5PAISA] Empty string cannot convert to Decimal")
        return Decimal(default)
    if len(text) > MAX_DECIMAL_STR_LEN:
        raise ContractError(
            f"[5PAISA] Numeric string length ({len(text)}) exceeds {MAX_DECIMAL_STR_LEN} limit"
        )
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[5PAISA] Invalid Decimal text {raw!r}") from exc
        return Decimal(default)
    return _check_decimal_bounds(dec, raw=raw)


def parse_strict_bool(value: Any, *, field_name: str = "boolean") -> bool:
    """Parse boolean strictly without `bool('false') == True` trap."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value in (0, 1):
            return bool(value)
        raise ContractError(f"[5PAISA] {field_name} must be boolean, got {value!r}")
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in {"true", "1", "yes", "y"}:
            return True
        if norm in {"false", "0", "no", "n"}:
            return False
    raise ContractError(f"[5PAISA] {field_name} must be boolean, got {value!r}")


def parse_strict_int(value: Any, *, field_name: str = "integer") -> int:
    """Parse exact integer while rejecting `bool`, floats with fractions, and exponent bombs."""
    if value is None or isinstance(value, bool):
        raise ContractError(f"[5PAISA] {field_name} must be an integer, got {value!r}")
    dec = to_decimal(value, default=None)
    if dec != dec.to_integral_value():
        raise ContractError(f"[5PAISA] {field_name} must be an exact integer, got {value!r}")
    return int(dec)


def parse_wcf_epoch_ms(raw_ts: Any) -> int | None:
    """Extract positive epoch ms from WCF `/Date(...+0530)/`, or None for `.NET` MinValue."""
    if not isinstance(raw_ts, str):
        return None
    match = _WCF_DATE_RE.search(raw_ts)
    if not match:
        return None
    ms = int(match.group(1))
    # `/Date(-62135596800000)/` or `<= 0` is WCF sentinel for unset DateTime
    return ms if ms > 0 else None


def parse_5paisa_timestamp_utc(
    raw_ts: Any,
    *,
    reference_ist_date: date | None = None,
    default_utc: datetime | None = None,
) -> datetime:
    """Parse 5paisa WCF `/Date(...)`, IST ISO strings, `HH:MM:SS`, or epoch ms to UTC."""
    fallback = default_utc if default_utc is not None else datetime.now(UTC)
    if isinstance(raw_ts, datetime):
        if raw_ts.tzinfo is None:
            return raw_ts.replace(tzinfo=_IST).astimezone(UTC)
        return raw_ts.astimezone(UTC)

    if isinstance(raw_ts, int | float) and not isinstance(raw_ts, bool):
        val = float(raw_ts)
        if val <= 0:
            return fallback
        if val > 10_000_000_000:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    text = str(raw_ts or "").strip()
    if not text or text == "0":
        return fallback

    if "/Date(" in text:
        wcf_ms = parse_wcf_epoch_ms(text)
        if wcf_ms is None:
            return fallback
        return datetime.fromtimestamp(wcf_ms / 1000.0, tz=UTC)

    if text.isdigit():
        val = float(text)
        if val <= 0:
            return fallback
        if val > 10_000_000_000:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    time_match = _TIME_ONLY_RE.match(text)
    if time_match:
        ref_day = reference_ist_date or datetime.now(_IST).date()
        hh, mm, ss = (
            int(time_match.group(1)),
            int(time_match.group(2)),
            int(time_match.group(3)),
        )
        if 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            return datetime(
                ref_day.year, ref_day.month, ref_day.day, hh, mm, ss, tzinfo=_IST
            ).astimezone(UTC)

    try:
        iso_dt = datetime.fromisoformat(text)
        if iso_dt.tzinfo is None:
            return iso_dt.replace(tzinfo=_IST).astimezone(UTC)
        return iso_dt.astimezone(UTC)
    except ValueError:
        pass

    for fmt in _IST_DATETIME_FORMATS:
        try:
            naive = datetime.strptime(text, fmt)
            return naive.replace(tzinfo=_IST).astimezone(UTC)
        except ValueError:
            continue

    return fallback


def format_5paisa_date_ist(dt_utc: datetime) -> str:
    """Format a datetime as `YYYY-MM-DD` in IST for `/V2/historical/...?from=...&end=...`."""
    dt_ist = (
        dt_utc.replace(tzinfo=UTC).astimezone(_IST)
        if dt_utc.tzinfo is None
        else dt_utc.astimezone(_IST)
    )
    return dt_ist.strftime("%Y-%m-%d")


def resolve_5paisa_candle_interval(timeframe: str) -> tuple[str, int, int]:
    """Map timeframe (`'1m'`..`'1d'`) to `(api_interval, seconds, max_days)`."""
    key = str(timeframe or "").strip().lower()
    entry = TIMEFRAME_TO_5PAISA_INTERVAL.get(key)
    if entry is None:
        supported = sorted({"1m", "3m", "5m", "10m", "15m", "30m", "60m", "1h", "1d"})
        raise ContractError(
            f"[5PAISA] Unsupported 5paisa V2 Historical candle interval {timeframe!r}; "
            f"official /V2/historical supports only {supported}"
        )
    return entry


def validate_5paisa_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` on `5PAISA___STK` (`shares`, `lots`, or `base`)."""
    if request.quantity_unit not in ALLOWED_5PAISA_QUANTITY_UNITS:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Unsupported quantity_unit={request.quantity_unit!r}; "
            f"expected one of {sorted(ALLOWED_5PAISA_QUANTITY_UNITS)}"
        )


def resolve_order_quantity_shares(
    request: OrderRequest,
    spec: InstrumentSpec | None = None,
) -> int:
    """Resolve `OrderRequest` quantity into 5paisa integer `Qty` (multiple of `LotSize`)."""
    lot_size = spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
    qty = _check_decimal_bounds(request.quantity, raw=request.quantity)
    if qty <= Decimal("0"):
        raise ContractError("[5PAISA] Order quantity must be > 0")

    if request.quantity_unit == "lots":
        if qty != qty.to_integral_value():
            raise ContractError(f"[5PAISA] Lot quantity must be a positive integer, got {qty}")
        shares_dec = qty * lot_size
    else:
        if qty != qty.to_integral_value():
            raise ContractError(f"[5PAISA] Order quantity must be an integer, got {qty}")
        if (qty % lot_size) != Decimal("0"):
            raise ContractError(
                f"[5PAISA] Order quantity {qty} is not a multiple of lot_size {lot_size}"
            )
        shares_dec = qty

    if spec is not None and spec.max_qty is not None and shares_dec > spec.max_qty:
        raise ContractError(f"[5PAISA] Order quantity {shares_dec} exceeds max_qty {spec.max_qty}")
    return int(shares_dec)


def derive_5paisa_remote_order_id(
    client_order_id: str | None,
    *,
    explicit_remote_order_id: str | None = None,
) -> str:
    """Produce a safe 5paisa `RemoteOrderID` (`1..32` alphanumeric/`_`/`-` characters)."""
    if explicit_remote_order_id is not None and str(explicit_remote_order_id).strip():
        cleaned = str(explicit_remote_order_id).strip()
        if not _REMOTE_OID_RE.match(cleaned):
            raise ContractError(
                "[5PAISA] venue_extensions['remote_order_id'] must be 1..32 alphanumeric/'_'/'-' "
                f"characters, got {explicit_remote_order_id!r}"
            )
        return cleaned

    if not client_order_id or not client_order_id.strip():
        return ""
    raw = client_order_id.strip()
    if _REMOTE_OID_RE.match(raw):
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20].upper()
    return f"5P{digest}"


def parse_5paisa_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse `<epoch_ms>:<fill_id>` cursor for monotonic fill pagination."""
    if cursor is None or not cursor.strip():
        return (0, "")
    raw = cursor.strip()
    if ":" not in raw:
        raise ContractError(
            f"[5PAISA] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    ms_part, fid_part = raw.split(":", 1)
    if not ms_part.isdigit() or not fid_part.strip():
        raise ContractError(
            f"[5PAISA] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    return (int(ms_part), fid_part.strip())


def fill_cursor_sort_key(exec_ms: int, fill_id: str) -> tuple[int, int, int, str]:
    """Total-order sort key matching `is_fill_after_cursor` (`'9'` strictly before `'10'`)."""
    clean_fid = fill_id.strip()
    if clean_fid.isdigit():
        return (exec_ms, 0, int(clean_fid), "")
    return (exec_ms, 1, 0, clean_fid)


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if not cursor_fid and cursor_ms == 0:
        return True
    return fill_cursor_sort_key(exec_ms, fill_id) > fill_cursor_sort_key(cursor_ms, cursor_fid)
