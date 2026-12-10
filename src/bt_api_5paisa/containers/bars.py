"""Frozen-safe 5paisa Xstream V2 Historical Candle container (`/V2/historical/...`).

Official response format (`https://xstream.5paisa.com/dev-docs/market-data-system/historical-candles`):
`{"status": "success", "data": {"candles": [["2022-07-15T00:00:00", 292.0, ...]]}}`
Each row is `[timestamp_ist_iso, open, high, low, close, volume]` (optional 7th element `oi`).
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.models import BarSnapshot

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_5paisa.normalization import parse_5paisa_timestamp_utc, to_decimal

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
    ) -> None:
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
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
            self.server_time = ts
            self.open_time = ts
            self.close_time = ts
            self.open_price = opt_decimal_float(row[1])
            self.high_price = opt_decimal_float(row[2])
            self.low_price = opt_decimal_float(row[3])
            self.close_price = opt_decimal_float(row[4])
            self.volume = opt_decimal_float(row[5])
            self.base_asset_volume = self.volume
            self.bar_status = True
        self.has_been_init_data = True
        return self
