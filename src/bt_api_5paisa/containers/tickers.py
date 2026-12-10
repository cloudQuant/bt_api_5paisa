"""Frozen-safe 5paisa Ticker container (`V1/MarketFeed`, `MarketSnapshot`, `MarketFeedV3`).

Supports all three official 5paisa quote payloads (all prices in **INR Rupees**):
1. REST `POST /VendorsAPI/Service1.svc/V1/MarketFeed`:
   `body.Data[{Exch, ExchType, High, LastRate, Low, PClose, TickDt, Token, TotalQty}]`
2. REST `POST /VendorsAPI/Service1.svc/MarketSnapshot`:
   `body.Data[{Exchange, ExchangeType, ScripCode, LastRate, BestBuyRate, BestSellRate}]`
3. WebSocket `MarketFeedV3` (`wss://openfeed.5paisa.com/feeds/api/chat?Value1=...`):
   `[{Exch, ExchType, Token, LastRate, BidQty, BidRate, OffQty, OffRate, TickDt}]`
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_5paisa.containers._helpers import (
    decode_5paisa_json,
    extract_body_mapping,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_5paisa.normalization import to_decimal
from bt_api_5paisa.symbol_codec import parse_5paisa_symbol

__all__ = [
    "FivePaisaTickerData",
    "extract_5paisa_quote_row",
]


def extract_5paisa_quote_row(
    raw: Any,
    *,
    target_symbol: str | None = None,
) -> Mapping[str, Any]:
    """Extract the matching quote dictionary from `V1/MarketFeed`, `MarketSnapshot`, or WS array."""
    want_exch: str | None = None
    want_type: str | None = None
    want_code: int | None = None
    if target_symbol:
        try:
            parsed = parse_5paisa_symbol(target_symbol)
            want_exch, want_type, want_code = parsed.exch, parsed.exch_type, parsed.scrip_code
        except Exception:
            want_code = None

    rows: list[Mapping[str, Any]] = []
    if isinstance(raw, list | tuple):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        body = extract_body_mapping(raw)
        data = body.get("Data") if body.get("Data") is not None else body.get("data")
        if isinstance(data, list | tuple):
            rows = [r for r in data if isinstance(r, Mapping)]
        elif isinstance(data, Mapping):
            rows = [data]
        elif isinstance(body, Mapping):
            rows = [body]

    if not rows:
        return {}
    if want_code is not None:
        for r in rows:
            r_code = int(to_decimal(r.get("Token", r.get("ScripCode", 0)), "0"))
            r_exch = str(r.get("Exch") or r.get("Exchange") or "").strip().upper()
            r_type = str(r.get("ExchType") or r.get("ExchangeType") or "").strip().upper()
            if (
                r_code == want_code
                and (not want_exch or not r_exch or r_exch == want_exch)
                and (not want_type or not r_type or r_type == want_type)
            ):
                return r
        return {}
    return rows[0]


class FivePaisaTickerData(TickerData):
    """Frozen-safe 5paisa Xstream REST & WebSocket Ticker container."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "5PAISA"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.all_data: dict[str, Any] | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_5paisa_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        decs = self._compute_decimals()
        row = extract_5paisa_quote_row(self.ticker_data, target_symbol=self.symbol_name)
        exch = str(row.get("Exch") or row.get("Exchange") or "").strip().upper()
        exch_type = str(row.get("ExchType") or row.get("ExchangeType") or "").strip().upper()
        tok = row.get("Token") if row.get("Token") is not None else row.get("ScripCode")
        self.ticker_symbol_name = (
            f"{exch}:{exch_type}:{tok}"
            if (exch and exch_type and tok not in (None, ""))
            else self.symbol_name
        )

        self.server_time = parse_epoch_seconds(
            row.get("TickDt") or row.get("TimeStamp") or row.get("Time")
        )
        self.last_price = float(decs["last_price"]) if decs["last_price"] is not None else None
        self.bid_price = float(decs["bid_price"]) if decs["bid_price"] is not None else None
        self.ask_price = float(decs["ask_price"]) if decs["ask_price"] is not None else None
        self.bid_volume = float(decs["bid_size"]) if decs["bid_size"] is not None else None
        self.ask_volume = float(decs["ask_size"]) if decs["ask_size"] is not None else None
        self.open_24h = float(decs["open"]) if decs["open"] is not None else None
        self.high_24h = float(decs["high"]) if decs["high"] is not None else None
        self.low_24h = float(decs["low"]) if decs["low"] is not None else None
        self.prev_close = float(decs["close"]) if decs["close"] is not None else None
        self.vol_24h = opt_decimal_float(row.get("TotalQty"))
        self.last_volume = opt_decimal_float(row.get("LastQty"))

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
        }
        self.has_been_init_data = True
        return self

    def _compute_decimals(self) -> dict[str, Decimal | None]:
        row = extract_5paisa_quote_row(self.ticker_data, target_symbol=self.symbol_name)

        def _pos_dec(*keys: str) -> Decimal | None:
            for k in keys:
                raw_val = row.get(k)
                if raw_val is not None and str(raw_val).strip() != "":
                    dec = to_decimal(raw_val, "0")
                    if dec > Decimal("0"):
                        return dec
            return None

        last_px = _pos_dec("LastRate", "LastTradedPrice", "LTP")
        bid_px = _pos_dec("BidRate", "BestBuyRate", "BuyPrice")
        ask_px = _pos_dec("OffRate", "BestSellRate", "SellPrice")
        bid_sz = _pos_dec("BidQty", "BestBuyQty", "BuyQty")
        ask_sz = _pos_dec("OffQty", "BestSellQty", "SellQty")

        # Fallback: extract top-of-book BBO from embedded `MarketDepthData` (`66`=Bid, `83`=Ask)
        body = extract_body_mapping(self.ticker_data)
        depth_rows = row.get("MarketDepthData") or body.get("MarketDepthData")
        if (bid_px is None or ask_px is None) and isinstance(depth_rows, list | tuple):
            bids: list[tuple[Decimal, Decimal]] = []
            asks: list[tuple[Decimal, Decimal]] = []
            for d in depth_rows:
                if not isinstance(d, Mapping):
                    continue
                px = to_decimal(d.get("Price"), "0")
                qty = to_decimal(d.get("Quantity"), "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                flag = d.get("BbBuySellFlag")
                if flag in (66, "66", "B", "b", "BUY"):
                    bids.append((px, qty))
                elif flag in (83, "83", "S", "s", "SELL"):
                    asks.append((px, qty))
            if bid_px is None and bids:
                bids.sort(key=lambda it: it[0], reverse=True)
                bid_px, bid_sz = bids[0]
            if ask_px is None and asks:
                asks.sort(key=lambda it: it[0])
                ask_px, ask_sz = asks[0]

        return {
            "last_price": last_px,
            "bid_price": bid_px,
            "ask_price": ask_px,
            "bid_size": bid_sz,
            "ask_size": ask_sz,
            "open": _pos_dec("OpenRate", "Open"),
            "high": _pos_dec("High"),
            "low": _pos_dec("Low"),
            "close": _pos_dec("PClose", "PreviousClose", "Close"),
        }

    def extract_decimals_inr(self) -> dict[str, Decimal | None]:
        """Extract exact `Decimal` INR prices & BBO directly from payload without float drift."""
        if not self.has_been_init_data:
            self.init_data()
        return self._compute_decimals()

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
