"""Frozen-safe 5paisa Xstream Level-5 OrderBook container (`V2/MarketDepth` & `MarketDepthService`).

Official `V2/MarketDepth` schema (`xstream.5paisa.com/dev-docs/market-data-system/market-depth`):
- `body.MarketDepthData`: `{BbBuySellFlag, NumberOfOrders, Price, Quantity}` where
  **`66`** (`ord('B')`) is **Buy (Bid)** and **`83`** (`ord('S')`) is **Sell (Ask)**.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    extract_body_mapping,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_5paisa.normalization import to_decimal

__all__ = [
    "BUY_DEPTH_FLAGS",
    "SELL_DEPTH_FLAGS",
    "FivePaisaOrderBookData",
    "parse_5paisa_depth_levels",
]

BUY_DEPTH_FLAGS: frozenset[Any] = frozenset({66, "66", "B", "b", "BUY", "Buy"})
SELL_DEPTH_FLAGS: frozenset[Any] = frozenset({83, "83", "S", "s", "SELL", "Sell"})


def _aggregate_side(
    items: list[tuple[Decimal, Decimal, int]],
    *,
    descending: bool,
) -> tuple[tuple[Decimal, Decimal, int], ...]:
    grouped: dict[Decimal, tuple[Decimal, int]] = {}
    for px, qty, cnt in items:
        if px <= Decimal("0") or qty <= Decimal("0"):
            continue
        prev_q, prev_c = grouped.get(px, (Decimal("0"), 0))
        grouped[px] = (prev_q + qty, prev_c + max(0, cnt))
    ordered = sorted(grouped.keys(), reverse=descending)
    return tuple((px, grouped[px][0], grouped[px][1]) for px in ordered)


def parse_5paisa_depth_levels(
    raw: Any,
) -> tuple[tuple[tuple[Decimal, Decimal, int], ...], tuple[tuple[Decimal, Decimal, int], ...]]:
    """Parse `MarketDepthData` / WS `Details` (`66`=Bid, `83`=Ask) into sorted `(bids, asks)`."""
    body = extract_body_mapping(raw)
    if isinstance(raw, list | tuple):
        entries: Any = raw
    else:
        entries = body.get("MarketDepthData") or body.get("Details") or body.get("details") or ()

    bid_raw: list[tuple[Decimal, Decimal, int]] = []
    ask_raw: list[tuple[Decimal, Decimal, int]] = []

    if isinstance(entries, list | tuple) and entries:
        for row in entries:
            if not isinstance(row, Mapping):
                continue
            px = to_decimal(row.get("Price", row.get("price")), "0")
            qty = to_decimal(row.get("Quantity", row.get("quantity")), "0")
            cnt = int(
                to_decimal(
                    row.get("NumberOfOrders", row.get("Orders", row.get("orders", 0))),
                    "0",
                )
            )
            flag = row.get("BbBuySellFlag", row.get("BuySell"))
            if flag in BUY_DEPTH_FLAGS:
                bid_raw.append((px, qty, cnt))
            elif flag in SELL_DEPTH_FLAGS:
                ask_raw.append((px, qty, cnt))
    else:
        side_pairs = (
            ("Bids", bid_raw),
            ("bids", bid_raw),
            ("Asks", ask_raw),
            ("asks", ask_raw),
        )
        for side_key, target in side_pairs:
            side_list = body.get(side_key)
            if isinstance(side_list, list | tuple):
                for row in side_list:
                    if isinstance(row, Mapping):
                        px = to_decimal(row.get("Price", row.get("price")), "0")
                        qty = to_decimal(row.get("Quantity", row.get("quantity")), "0")
                        cnt = int(to_decimal(row.get("NumberOfOrders", row.get("orders", 0)), "0"))
                        target.append((px, qty, cnt))

    return (
        _aggregate_side(bid_raw, descending=True),
        _aggregate_side(ask_raw, descending=False),
    )


class FivePaisaOrderBookData(OrderBookData):
    """Frozen-safe 5paisa Xstream Level-5 Market Depth container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "5PAISA"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.order_book_data: Any = isolated if has_been_json_encoded else None
        self.sequence: int | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_book_data = decode_5paisa_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        body = extract_body_mapping(self.order_book_data)
        exch = str(body.get("Exch") or body.get("Exchange") or "").strip().upper()
        exch_type = str(body.get("ExchType") or body.get("ExchangeType") or "").strip().upper()
        tok = body.get("Token") if body.get("Token") is not None else body.get("ScripCode")
        tok_dec = Decimal("0") if isinstance(tok, bool) else to_decimal(tok, "0")
        if exch and exch_type and tok_dec > Decimal("0") and tok_dec == tok_dec.to_integral_value():
            self.order_book_symbol_name = f"{exch}:{exch_type}:{int(tok_dec)}"
        else:
            self.order_book_symbol_name = self.symbol_name

        seq_raw = (
            body.get("Sequence")
            if body.get("Sequence") is not None
            else body.get("SeqNo", body.get("sequence"))
        )
        if seq_raw not in (None, "") and not isinstance(seq_raw, bool):
            seq_dec = to_decimal(seq_raw, "-1")
            if seq_dec >= Decimal("0") and seq_dec == seq_dec.to_integral_value():
                self.sequence = int(seq_dec)

        self.server_time = parse_epoch_seconds(body.get("TimeStamp") or body.get("TickDt"))
        bids, asks = parse_5paisa_depth_levels(self.order_book_data)
        self.bid_price_list = [float(px) for px, _qty, _cnt in bids]
        self.bid_volume_list = [float(qty) for _px, qty, _cnt in bids]
        self.bid_trade_nums = [cnt for _px, _qty, cnt in bids]
        self.ask_price_list = [float(px) for px, _qty, _cnt in asks]
        self.ask_volume_list = [float(qty) for _px, qty, _cnt in asks]
        self.ask_trade_nums = [cnt for _px, _qty, cnt in asks]
        self.has_been_init_data = True
        return self

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` tuples in INR `Decimal` without float loss."""
        if not self.has_been_init_data:
            self.init_data()
        bids, asks = parse_5paisa_depth_levels(self.order_book_data)
        return (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
