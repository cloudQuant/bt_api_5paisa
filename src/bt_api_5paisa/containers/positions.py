"""Frozen-safe 5paisa Position & Holding container (`NetPositionNetWise` & `Holding`).

Supports:
1. `POST /VendorsAPI/Service1.svc/V3/NetPositionNetWise` (`body.NetPositionDetail`):
   `{BODPositionPrice, BodQty, BookedPL, BuyAvgRate, BuyQty, BuyValue, Exch, ExchType, LTP, MTOM,
   Multiplier, NetQty, OrderFor, ScripCode, ScripName, SellAvgRate, SellQty, MtfFlag}`
2. `POST /VendorsAPI/Service1.svc/V3/Holding` (`body.Data`):
   `{AvgRate, BseCode, CurrentPrice, DPQty, Exch, ExchType, FullName, NseCode, POASigned, PoolQty,
   Quantity, ScripMultiplier, Symbol}`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    extract_body_mapping,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_5paisa.normalization import to_decimal

__all__ = [
    "FivePaisaPositionData",
    "extract_5paisa_position_row",
]


def extract_5paisa_position_row(
    raw: Any,
    *,
    target_scrip_code: int | None = None,
) -> Mapping[str, Any]:
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        body = extract_body_mapping(raw)
        found_seq = False
        for key in ("NetPositionDetail", "Data", "data"):
            val = body.get(key)
            if isinstance(val, list | tuple):
                rows = [r for r in val if isinstance(r, Mapping)]
                found_seq = True
                break
        if not found_seq and isinstance(body, Mapping):
            rows = [body]

    if not rows:
        return {}
    if target_scrip_code is not None:
        for r in rows:
            codes = (
                int(to_decimal(r.get("ScripCode", 0), "0")),
                int(to_decimal(r.get("NseCode", 0), "0")),
                int(to_decimal(r.get("BseCode", 0), "0")),
            )
            if target_scrip_code in codes:
                return r
        return {}
    return rows[0]


class FivePaisaPositionData(PositionData):
    """Frozen-safe 5paisa Xstream net position & Demat equity holding container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_scrip_code: int | None = None,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_scrip_code = target_scrip_code
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_5paisa_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_5paisa_position_row(
            self.position_data, target_scrip_code=self._target_scrip_code
        )
        exch = str(row.get("Exch") or "N").strip().upper()
        exch_type = str(row.get("ExchType") or "C").strip().upper()

        # Case 1: Demat Holding (`V3/Holding` with `NseCode` / `BseCode` / `DPQty` / `CurrentPrice`)
        if "DPQty" in row or "NseCode" in row or "CurrentPrice" in row:
            nse_code = int(to_decimal(row.get("NseCode", 0), "0"))
            bse_code = int(to_decimal(row.get("BseCode", 0), "0"))
            if exch == "N" and nse_code > 0:
                code = nse_code
            elif bse_code > 0:
                exch = "B"
                code = bse_code
            else:
                code = nse_code
            self.position_symbol_name = (
                f"{exch}:{exch_type}:{code}" if code > 0 else self.symbol_name
            )
            qty = to_decimal(row.get("Quantity"), "0")
            avg_rate = to_decimal(row.get("AvgRate"), "0")
            curr_px = to_decimal(row.get("CurrentPrice"), "0")
            self.position_volume = float(abs(qty))
            if qty > Decimal("0"):
                self.position_side = "LONG"
            elif qty < Decimal("0"):
                self.position_side = "SHORT"
            else:
                self.position_side = "NET"
            self.avg_price = float(avg_rate) if avg_rate > Decimal("0") else None
            self.mark_price = float(curr_px) if curr_px > Decimal("0") else None
            if avg_rate > Decimal("0") and curr_px > Decimal("0"):
                self.position_unrealized_pnl = float((curr_px - avg_rate) * qty)
            else:
                self.position_unrealized_pnl = 0.0
            self.margin_type = "DELIVERY"
            self.position_id = f"{self.position_symbol_name}:HOLDING"
            self.has_been_init_data = True
            return self

        # Case 2: Net-wise Trading Position (`V3/NetPositionNetWise`)
        code = int(to_decimal(row.get("ScripCode", 0), "0"))
        self.position_symbol_name = f"{exch}:{exch_type}:{code}" if code > 0 else self.symbol_name
        order_for = str(row.get("OrderFor") or "I").strip().upper()
        self.margin_type = "DELIVERY" if order_for == "D" else "INTRADAY"
        if row.get("NetQty") is not None:
            net_qty = to_decimal(row.get("NetQty"), "0")
        else:
            net_qty = to_decimal(row.get("BuyQty"), "0") - to_decimal(row.get("SellQty"), "0")

        self.position_volume = float(abs(net_qty))
        if net_qty > Decimal("0"):
            self.position_side = "LONG"
            avg_dec = to_decimal(row.get("BuyAvgRate"), "0")
            self.avg_price = float(avg_dec) if avg_dec > Decimal("0") else 0.0
        elif net_qty < Decimal("0"):
            self.position_side = "SHORT"
            avg_dec = to_decimal(row.get("SellAvgRate"), "0")
            self.avg_price = float(avg_dec) if avg_dec > Decimal("0") else 0.0
        else:
            self.position_side = "NET"
            self.avg_price = 0.0

        self.mark_price = opt_decimal_float(row.get("LTP"))
        self.position_unrealized_pnl = opt_decimal_float(row.get("MTOM"))
        self.position_realized_pnl = opt_decimal_float(row.get("BookedPL"))
        self.position_id = f"{self.position_symbol_name}:{self.margin_type}"
        self.has_been_init_data = True
        return self
