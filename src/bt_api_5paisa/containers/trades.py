"""Frozen-safe 5paisa Xstream Trade container (`POST /VendorsAPI/Service1.svc/V1/TradeBook`).

Official `V1/TradeBook` response (`https://xstream.5paisa.com/dev-docs/order-tracking-system/trade-book`):
`body.TradeBookDetail[{BuySell, DelvIntra, Exch, ExchOrderID, ExchType, ExchangeTradeID,
ExchangeTradeTime, Qty, Rate, RemoteOrderID, ScripCode, ScripName, TradeType}]`
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    extract_body_mapping,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)

__all__ = [
    "FivePaisaTradeData",
    "extract_5paisa_trade_row",
]


def extract_5paisa_trade_row(
    raw: Any,
    *,
    target_fill_id: str | None = None,
) -> Mapping[str, Any]:
    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        body = extract_body_mapping(raw)
        found_seq = False
        for key in ("TradeBookDetail", "Data", "data"):
            val = body.get(key)
            if isinstance(val, list | tuple):
                rows = [r for r in val if isinstance(r, Mapping)]
                found_seq = True
                break
        if not found_seq and isinstance(body, Mapping):
            rows = [body]

    if not rows:
        return {}
    if target_fill_id:
        want = target_fill_id.strip()
        for row in rows:
            tid = str(row.get("ExchangeTradeID") or row.get("TradeID") or "").strip()
            if tid == want:
                return row
        return {}
    return rows[0]


class FivePaisaTradeData(TradeData):
    """Frozen-safe 5paisa Xstream execution fill/trade container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_fill_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "5PAISA"
        self.local_update_time = time.time()
        self._target_fill_id = target_fill_id
        self.remote_order_id: str | None = None
        self.has_been_init_data = False

    def init_data(self) -> FivePaisaTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_5paisa_json(
                self.trade_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_5paisa_trade_row(self.trade_data, target_fill_id=self._target_fill_id)
        exch = str(row.get("Exch") or "").strip().upper()
        exch_type = str(row.get("ExchType") or "").strip().upper()
        code = row.get("ScripCode")
        self.trade_symbol_name = (
            f"{exch}:{exch_type}:{code}"
            if (exch and exch_type and code not in (None, "", 0, "0"))
            else str(row.get("ScripName") or self.symbol_name or "")
        )
        self.trade_id = str(row.get("ExchangeTradeID") or "").strip() or None
        self.order_id = str(row.get("ExchOrderID") or "").strip() or None
        self.remote_order_id = str(row.get("RemoteOrderID") or "").strip() or None

        side_raw = str(row.get("BuySell") or "").strip().upper()
        if side_raw in {"B", "BUY"}:
            self.trade_side = "BUY"
        elif side_raw in {"S", "SELL"}:
            self.trade_side = "SELL"
        else:
            self.trade_side = None

        delv_intra = str(row.get("DelvIntra") or "").strip().upper()
        self.trade_type = (
            "DELIVERY"
            if delv_intra == "D"
            else ("INTRADAY" if delv_intra == "I" else (delv_intra or None))
        )
        self.trade_price = opt_decimal_float(row.get("Rate"))
        self.trade_volume = opt_decimal_float(row.get("Qty"))
        self.trade_time = parse_epoch_seconds(row.get("ExchangeTradeTime"))
        self.server_time = self.trade_time
        self.trade_fee = 0.0
        self.trade_fee_symbol = "INR"
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        data = dict(super().get_all_data())
        data["remote_order_id"] = self.remote_order_id
        return data
