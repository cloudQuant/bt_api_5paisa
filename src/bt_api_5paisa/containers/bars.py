"""Frozen-safe 5paisa Xstream V2 Historical Candle container (`/V2/historical/...`).

Official response format (`https://xstream.5paisa.com/dev-docs/market-data-system/historical-candles`):
`{"status": "success", "data": {"candles": [["2022-07-15T00:00:00", 292.0, ...]]}}`
Each row is `[timestamp_ist_iso, open, high, low, close, volume]` (optional 7th element `oi`).
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import BarSnapshot

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_5paisa.normalization import (
    parse_5paisa_timestamp_utc,
    resolve_5paisa_candle_interval,
    to_decimal,
)

__all__ = [
    "FivePaisaBarData",
    "extract_5paisa_candle_rows",
    "project_5paisa_bar_snapshots",
]


def extract_5paisa_candle_rows(raw: Any) -> tuple[Sequence[Any], ...]:
    """Extract raw `[ts, o, h, l, c, v]` rows from `/V2/historical/...` response or single row."""
    if isinstance(raw, Mapping):
        data = raw.get("data")
        if isinstance(data, Mapping):
            candles = data.get("candles")
            if isinstance(candles, list | tuple):
                return tuple(r for r in candles if isinstance(r, list | tuple) and len(r) >= 6)
        if isinstance(data, list | tuple):
            return tuple(r for r in data if isinstance(r, list | tuple) and len(r) >= 6)
        candles_top = raw.get("candles")
        if isinstance(candles_top, list | tuple):
            return tuple(r for r in candles_top if isinstance(r, list | tuple) and len(r) >= 6)
        return ()
    if isinstance(raw, list | tuple):
        if raw and isinstance(raw[0], list | tuple):
            return tuple(r for r in raw if isinstance(r, list | tuple) and len(r) >= 6)
        if len(raw) >= 6 and not isinstance(raw[0], list | tuple | Mapping):
            return (raw,)
    return ()


def project_5paisa_bar_snapshots(
    raw: Any,
    *,
    route: str,
    symbol: str,
    timeframe: str,
) -> tuple[BarSnapshot, ...]:
    """Project `/V2/historical` payload into ascending frozen `BarSnapshot` tuples."""
    rows = extract_5paisa_candle_rows(raw)
    by_ts: dict[datetime, BarSnapshot] = {}
    for row in rows:
        open_dt = parse_5paisa_timestamp_utc(row[0])
        o_px = to_decimal(row[1], "0")
        h_px = to_decimal(row[2], "0")
        l_px = to_decimal(row[3], "0")
        c_px = to_decimal(row[4], "0")
        vol = to_decimal(row[5], "0")
        if min(o_px, h_px, l_px, c_px) <= Decimal("0") or vol < Decimal("0"):
            continue
        by_ts[open_dt] = BarSnapshot(
            route=route,
            symbol=symbol,
            timeframe=timeframe,
            open_time_utc=open_dt,
            open=o_px,
            high=max(h_px, o_px, c_px),
            low=min(l_px, o_px, c_px),
            close=c_px,
            volume=vol,
            is_closed=True,
        )
    return tuple(by_ts[k] for k in sorted(by_ts))


class FivePaisaBarData(BarData):
    """Frozen-safe 5paisa Xstream V2 Historical Candle container."""

    def __init__(
        self,
        bar_info: Any,
        symbol_name: str = "",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        bar_period: str | None = None,
    ) -> None:
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.bar_period: str | None = str(bar_period).strip() if bar_period else None
        self.local_update_time = time.time()
        self.bar_data: Any = isolated if has_been_json_encoded else None
        self.has_been_init_data = False

    def init_data(self) -> FivePaisaBarData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.bar_data = decode_5paisa_json(self.bar_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        rows = extract_5paisa_candle_rows(self.bar_data)
        row = rows[0] if rows else ()
        if len(row) >= 6:
            ts = parse_epoch_seconds(row[0])
            bar_sec = 0
            if self.bar_period:
                with contextlib.suppress(ContractError):
                    _, bar_sec, _ = resolve_5paisa_candle_interval(self.bar_period)
            self.server_time = ts
            self.open_time = ts
            self.close_time = (ts + float(bar_sec)) if (ts is not None and bar_sec > 0) else ts
            o_dec = to_decimal(row[1], "0")
            h_dec = to_decimal(row[2], "0")
            l_dec = to_decimal(row[3], "0")
            c_dec = to_decimal(row[4], "0")
            v_dec = to_decimal(row[5], "0")
            if min(o_dec, h_dec, l_dec, c_dec) > Decimal("0") and v_dec >= Decimal("0"):
                self.open_price = float(o_dec)
                self.high_price = float(max(o_dec, h_dec, l_dec, c_dec))
                self.low_price = float(min(o_dec, h_dec, l_dec, c_dec))
                self.close_price = float(c_dec)
                self.volume = float(v_dec)
                self.base_asset_volume = self.volume
                self.bar_status = True
            else:
                self.open_price = float(o_dec) if o_dec > Decimal("0") else None
                self.high_price = float(h_dec) if h_dec > Decimal("0") else None
                self.low_price = float(l_dec) if l_dec > Decimal("0") else None
                self.close_price = float(c_dec) if c_dec > Decimal("0") else None
                self.volume = float(v_dec) if v_dec >= Decimal("0") else None
                self.base_asset_volume = self.volume
                self.bar_status = False
        self.has_been_init_data = True
        return self
