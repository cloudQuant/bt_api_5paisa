"""Frozen-safe 5paisa Xstream Order container (`PlaceOrderRequest`, `V4/OrderBook`, WS).

Eliminates the legacy `gateway/adapter.py` defect that hardcoded `place_order` to `"complete"` /
`FILLED` immediately:
1. Official `V1/PlaceOrderRequest` returns `BrokerOrderID`, `RemoteOrderID`, and `ExchOrderID: "0"`
   (before exchange acknowledgement) with `Status: 0` (`Message: "Success"`). Its lifecycle status
   at placement is `OrderStatus.SUBMITTED` (`executed_qty=0`), NEVER `COMPLETED` / `FILLED`!
2. Official `V4/OrderBook` (`OrderBookDetail`) & `V3/OrderStatus` (`OrdStatusResLst`) statuses:
   - `AH Placed`, `Xmitted` (awaiting exchange confirmation) -> `SUBMITTED`
   - `Pending`, `Modified`, `AH Modified` -> `ACCEPTED` (or `PARTIAL` when `0 < TradedQty < Qty`)
   - `Fully Executed`, `Executed`, `Traded` -> `COMPLETED`
   - `Partially Executed` -> `PARTIAL`
   - `Cancelled`, `AH Cancelled` -> `CANCELED`
   - `Rejected By 5P`, `Rejected by Exch`, `Rejected` -> `REJECTED`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    extract_body_mapping,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_5paisa.normalization import to_decimal

__all__ = [
    "FivePaisaOrderData",
    "ORDER_VALIDITY_MAP",
    "extract_5paisa_order_row",
    "map_5paisa_container_order_status",
]

ORDER_VALIDITY_MAP: dict[str, str] = {
    "0": "DAY",
    "1": "GTD",
    "2": "GTC",
    "3": "IOC",
    "4": "EOS",
    "5": "VTD",
    "6": "FOK",
}

_CONTAINER_STATUS_MAP: dict[str, OrderStatus] = {
    "SUBMITTED": OrderStatus.SUBMITTED,
    "AH PLACED": OrderStatus.SUBMITTED,
    "XMITTED": OrderStatus.SUBMITTED,
    "PENDING": OrderStatus.ACCEPTED,
    "OPEN": OrderStatus.ACCEPTED,
    "MODIFIED": OrderStatus.ACCEPTED,
    "AH MODIFIED": OrderStatus.ACCEPTED,
    "PARTIALLY EXECUTED": OrderStatus.PARTIAL,
    "PARTIAL": OrderStatus.PARTIAL,
    "FULLY EXECUTED": OrderStatus.COMPLETED,
    "EXECUTED": OrderStatus.COMPLETED,
    "COMPLETE": OrderStatus.COMPLETED,
    "COMPLETED": OrderStatus.COMPLETED,
    "TRADED": OrderStatus.COMPLETED,
    "CANCELLED": OrderStatus.CANCELED,
    "CANCELED": OrderStatus.CANCELED,
    "AH CANCELLED": OrderStatus.CANCELED,
    "REJECTED BY 5P": OrderStatus.REJECTED,
    "REJECTED BY EXCH": OrderStatus.REJECTED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
}


def _clean_order_id(raw_val: Any) -> str | None:
    if raw_val is None or isinstance(raw_val, bool):
        return None
    text = str(raw_val).strip()
    if not text or text in {"0", "null", "None"}:
        return None
    return text


def map_5paisa_container_order_status(
    raw_status: Any,
    *,
    traded_qty: Decimal = Decimal("0"),
    total_qty: Decimal = Decimal("0"),
    is_place_ack: bool = False,
) -> OrderStatus:
    """Map 5paisa `OrderStatus` / `Status` string to `bt_api_base` `OrderStatus`."""
    text = str(raw_status or "").strip().upper()
    if not text or text in {"0", "SUCCESS"}:
        return OrderStatus.SUBMITTED if is_place_ack else OrderStatus.UNKNOWN
    mapped = _CONTAINER_STATUS_MAP.get(text, OrderStatus.UNKNOWN)
    if mapped == OrderStatus.ACCEPTED and traded_qty > Decimal("0"):
        if total_qty > Decimal("0") and traded_qty >= total_qty:
            return OrderStatus.COMPLETED
        return OrderStatus.PARTIAL
    return mapped


def extract_5paisa_order_row(
    raw: Any,
    *,
    target_order_id: str | None = None,
) -> Mapping[str, Any]:
    """Extract a single order dict from `PlaceOrderRequest`, `OrderBook`, or WS."""
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        body = extract_body_mapping(raw)
        found_seq = False
        for list_key in ("OrderBookDetail", "OrdStatusResLst", "Data", "data"):
            val = body.get(list_key)
            if isinstance(val, list | tuple):
                rows = [r for r in val if isinstance(r, Mapping)]
                found_seq = True
                break
        if not found_seq:
            if target_order_id and "OrderStatus" in body:
                want_single = target_order_id.strip()
                s_eoid = _clean_order_id(body.get("ExchOrderID"))
                s_boid = _clean_order_id(body.get("BrokerOrderId", body.get("BrokerOrderID")))
                s_roid = _clean_order_id(body.get("RemoteOrderID"))
                present_ids = {i for i in (s_eoid, s_boid, s_roid) if i is not None}
                if present_ids and want_single not in present_ids:
                    return {}
            return body

    if not rows:
        return {}
    if target_order_id:
        want = target_order_id.strip()
        for row in rows:
            exch_oid = _clean_order_id(row.get("ExchOrderID"))
            broker_oid = _clean_order_id(row.get("BrokerOrderId", row.get("BrokerOrderID")))
            remote_oid = _clean_order_id(row.get("RemoteOrderID"))
            if want in {exch_oid, broker_oid, remote_oid}:
                return row
        return {}
    return rows[0]


class FivePaisaOrderData(OrderData):
    """Frozen-safe 5paisa Xstream order container."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self.exch_order_id: str | None = None
        self.broker_order_id: str | None = None
        self.remote_order_id: str | None = None
        self.disclosed_qty: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_5paisa_json(
                self.order_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_5paisa_order_row(self.order_data, target_order_id=self._target_order_id)
        exch = str(row.get("Exch") or row.get("Exchange") or "").strip().upper()
        exch_type = str(row.get("ExchType") or row.get("ExchangeType") or "").strip().upper()
        code = row.get("ScripCode")
        code_dec = Decimal("0") if isinstance(code, bool) else to_decimal(code, "0")
        self.order_exchange_id = exch or None
        if (
            exch
            and exch_type
            and code_dec > Decimal("0")
            and code_dec == code_dec.to_integral_value()
        ):
            self.order_symbol_name = f"{exch}:{exch_type}:{int(code_dec)}"
        else:
            self.order_symbol_name = str(
                row.get("ScripName") or row.get("Symbol") or self.symbol_name
            )

        self.exch_order_id = _clean_order_id(row.get("ExchOrderID"))
        self.broker_order_id = _clean_order_id(
            row.get("BrokerOrderId")
            if row.get("BrokerOrderId") is not None
            else row.get("BrokerOrderID")
        )
        self.remote_order_id = _clean_order_id(row.get("RemoteOrderID"))
        self.order_id = self.exch_order_id or self.broker_order_id or self.remote_order_id
        self.client_order_id = self.remote_order_id

        side_raw = str(row.get("BuySell") or row.get("OrderType") or "").strip().upper()
        if side_raw in {"B", "BUY"}:
            self.order_side = "BUY"
        elif side_raw in {"S", "SELL"}:
            self.order_side = "SELL"
        else:
            self.order_side = None

        at_market = str(row.get("AtMarket") or "").strip().upper() == "Y"
        with_sl = str(row.get("WithSL") or "").strip().upper() == "Y"
        sl_trig = to_decimal(row.get("SLTriggerRate", row.get("StopLossPrice", 0)), "0")
        rate_dec = to_decimal(
            row.get("Rate")
            if row.get("Rate") is not None
            else row.get("OrderRate", row.get("Price", 0)),
            "0",
        )
        if with_sl or sl_trig > Decimal("0"):
            self.order_type = (
                "STOP_MARKET" if (at_market or rate_dec <= Decimal("0")) else "STOP_LIMIT"
            )
        elif at_market:
            self.order_type = "MARKET"
        elif "Rate" in row or "OrderRate" in row or "Price" in row:
            self.order_type = "MARKET" if rate_dec <= Decimal("0") else "LIMIT"
        else:
            self.order_type = None

        delv_intra = str(row.get("DelvIntra") or "").strip().upper()
        self.origin_order_type = delv_intra or None
        val_raw = row.get("OrderValidity", row.get("iOrderValidity"))
        self.order_time_in_force = (
            ORDER_VALIDITY_MAP.get(str(val_raw).strip(), str(val_raw).strip())
            if val_raw is not None
            else None
        )

        qty_raw = row.get("Qty") if row.get("Qty") is not None else row.get("OrderQty")
        traded_raw = row.get("TradedQty")
        avg_raw = row.get("AveragePrice")
        raw_dis = (
            row.get("DisQty") if row.get("DisQty") not in (None, "") else row.get("DisClosedQty")
        )
        self.order_size = opt_decimal_float(qty_raw)
        self.executed_qty = opt_decimal_float(traded_raw) if traded_raw is not None else 0.0
        self.disclosed_qty = opt_decimal_float(raw_dis) if raw_dis not in (None, "") else None
        self.order_price = float(rate_dec) if rate_dec > Decimal("0") else None
        self.order_avg_price = (
            opt_decimal_float(avg_raw)
            if avg_raw is not None and to_decimal(avg_raw, "0") > Decimal("0")
            else None
        )
        self.stop_loss_trigger_price = float(sl_trig) if sl_trig > Decimal("0") else None

        is_place_ack = bool(
            (self.broker_order_id or self.exch_order_id or self.remote_order_id)
            and "OrderStatus" not in row
            and ("RMSResponseCode" in row or "BrokerOrderID" in row or "LocalOrderID" in row)
        )
        raw_st = row.get("OrderStatus") if row.get("OrderStatus") is not None else row.get("Status")
        self.order_status = map_5paisa_container_order_status(
            raw_st,
            traded_qty=to_decimal(traded_raw, "0"),
            total_qty=to_decimal(qty_raw, "0"),
            is_place_ack=is_place_ack,
        )
        self.server_time = parse_epoch_seconds(
            row.get("ExchOrderTime") or row.get("BrokerOrderTime") or row.get("Time")
        )
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["exch_order_id"] = self.exch_order_id
        data["broker_order_id"] = self.broker_order_id
        data["remote_order_id"] = self.remote_order_id
        data["disclosed_qty"] = self.disclosed_qty
        return data
