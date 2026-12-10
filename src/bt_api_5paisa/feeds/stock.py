"""Complete official 5paisa Xstream REST feed (`FivePaisaRequestDataStock`).

Implements all verified official 5paisa Xstream REST endpoints with zero hardcoded/fake responses:
- Public Instrument Master: `fetch_public_scrip_master` (`ScripMaster/segment/{segment}`)
- Authentication: `get_oauth_login_url`, `totp_login`, `exchange_access_token`,
  `authenticate_totp_session`
- Market Data: `get_market_feed` (`V1/MarketFeed`), `get_market_snapshot` (`MarketSnapshot`),
  `get_market_depth` (`V2/MarketDepth`), `get_tick`, `get_depth`
- Historical Candles: `get_historical_candles`, `get_kline` / `async_get_kline`
  (`GET /V2/historical/{Exch}/{ExchType}/{ScripCode}/{Interval}?from=YYYY-MM-DD&end=YYYY-MM-DD`)
- Funds & Portfolio: `get_margin` (`V4/Margin`), `calculate_multi_order_margin`,
  `get_holdings` (`V3/Holding`), `get_positions` (`V3/NetPositionNetWise`)
- Order Management & Tracking: `place_order` / `make_order` (`V1/PlaceOrderRequest`),
  `modify_order` (`V1/ModifyOrderRequest`), `cancel_order` (`V1/CancelOrderRequest`),
  `get_order_book` / `get_open_orders` (`V4/OrderBook`), `get_order_status` / `query_order`
  (`V3/OrderStatus`), `get_trade_book` / `get_deals` (`V1/TradeBook`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, TypeVar

from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import ContractError

from bt_api_5paisa.auth import validate_no_control_chars
from bt_api_5paisa.containers import (
    FivePaisaAccountData,
    FivePaisaBalanceData,
    FivePaisaBarData,
    FivePaisaOrderBookData,
    FivePaisaOrderData,
    FivePaisaPositionData,
    FivePaisaTickerData,
    FivePaisaTradeData,
    extract_5paisa_candle_rows,
)
from bt_api_5paisa.containers._helpers import extract_body_mapping
from bt_api_5paisa.errors import is_5paisa_payload_success
from bt_api_5paisa.feeds.request_base import FivePaisaRequestData
from bt_api_5paisa.normalization import (
    FIVEPAISA_MAX_REMOTE_ORDER_ID_LEN,
    format_5paisa_date_ist,
    parse_strict_bool,
    parse_strict_int,
    resolve_5paisa_candle_interval,
    to_decimal,
)
from bt_api_5paisa.symbol_codec import parse_5paisa_symbol

__all__ = [
    "FivePaisaRequestDataStock",
]

_ContainerT = TypeVar("_ContainerT", bound=Any)
_VALID_MAKE_ORDER_KINDS: frozenset[str] = frozenset(
    {
        "limit",
        "market",
        "stop-limit",
        "stop_limit",
        "stop-market",
        "stop_market",
    }
)


def _freeze_containers(items: Sequence[_ContainerT]) -> list[_ContainerT]:
    """Initialize and freeze containers before publishing from `RequestData` `normalize_func`."""
    out: list[_ContainerT] = []
    for item in items:
        item.init_data()
        item.freeze()
        out.append(item)
    return out


def _parse_strict_iso_date(raw_value: str, *, field_name: str) -> date:
    checked = validate_no_control_chars(raw_value, field_name=field_name)
    cleaned = checked.strip()
    date_token = cleaned.split("T")[0].split(" ")[0] if len(cleaned) >= 10 else cleaned
    if len(date_token) != 10:
        raise ContractError(
            f"[5PAISA] Historical {field_name} must be YYYY-MM-DD, got {raw_value!r}"
        )
    try:
        return datetime.strptime(date_token, "%Y-%m-%d").date()
    except ValueError as exc:
        raise ContractError(
            f"[5PAISA] Historical {field_name} must be YYYY-MM-DD, got {raw_value!r}"
        ) from exc


def _extract_body_list(raw: Any, *keys: str) -> list[Mapping[str, Any]]:
    body = extract_body_mapping(raw)
    for k in keys:
        val = body.get(k)
        if isinstance(val, list | tuple):
            return [r for r in val if isinstance(r, Mapping)]
    return []


def _parse_make_order_side_and_kind(
    order_type: str,
    *,
    explicit_side: Any = None,
) -> tuple[str, str]:
    """Parse `make_order` `order_type` & `side` fail-closed (never silently defaulting to BUY)."""
    raw_ot = validate_no_control_chars(str(order_type or ""), field_name="order_type").strip()
    if not raw_ot:
        raise ContractError("[5PAISA] order_type must not be empty")
    ot_low = raw_ot.lower()

    inferred_side: str | None = None
    kind_part = ot_low
    if ot_low.startswith("buy-") or ot_low.startswith("buy_"):
        inferred_side = "BUY"
        kind_part = ot_low[4:]
    elif ot_low.startswith("sell-") or ot_low.startswith("sell_"):
        inferred_side = "SELL"
        kind_part = ot_low[5:]

    if kind_part not in _VALID_MAKE_ORDER_KINDS:
        raise ContractError(
            f"[5PAISA] Unsupported order_type={order_type!r}; expected buy-limit, sell-limit, "
            "buy-market, sell-market, buy-stop-limit, sell-stop-limit, buy-stop-market, "
            "sell-stop-market (or limit/market with explicit side='BUY'|'SELL')"
        )

    side_str = ""
    if explicit_side is not None and str(explicit_side).strip():
        raw_side = validate_no_control_chars(str(explicit_side), field_name="side").strip().upper()
        if raw_side in {"BUY", "B"}:
            side_str = "BUY"
        elif raw_side in {"SELL", "S"}:
            side_str = "SELL"
        else:
            raise ContractError(f"[5PAISA] Invalid side={explicit_side!r}; expected BUY or SELL")
        if inferred_side is not None and inferred_side != side_str:
            raise ContractError(
                f"[5PAISA] Conflicting side={explicit_side!r} vs order_type={order_type!r}"
            )
    elif inferred_side is not None:
        side_str = inferred_side
    else:
        raise ContractError(
            f"[5PAISA] Explicit side='BUY'|'SELL' is required when order_type={order_type!r}"
        )

    norm_kind = kind_part.replace("_", "-")
    return side_str, norm_kind


class FivePaisaRequestDataStock(FivePaisaRequestData):
    """Official 5paisa Xstream REST client for `5PAISA___STK`."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        super().__init__(data_queue, **kwargs)
        self._scrip_data_map: dict[str, str] = {}

    def register_scrip_data(self, canonical_symbol: str, scrip_data: str) -> None:
        """Cache `<EXCH>:<EXCH_TYPE>:<SCRIP_CODE>` -> `ScripData` / trading name."""
        parsed = parse_5paisa_symbol(canonical_symbol)
        raw_sd = str(scrip_data if scrip_data is not None else "")
        clean_name = validate_no_control_chars(raw_sd, field_name="ScripData").strip()
        if clean_name:
            self._scrip_data_map[parsed.canonical] = clean_name

    def _require_client_code(self) -> str:
        cc = self.client_code
        if not cc:
            raise ContractError("[5PAISA] ClientCode is required for authenticated 5paisa requests")
        return cc

    # ------------------------------------------------------------------
    # 1. Market Data (`V1/MarketFeed`, `MarketSnapshot`, `V2/MarketDepth`)
    # ------------------------------------------------------------------
    def _build_market_feed_body(
        self,
        symbols: str | Sequence[str],
        *,
        last_request_time: str = "/Date(0)/",
        refresh_rate: str = "H",
    ) -> tuple[str, dict[str, Any]]:
        cc = self._require_client_code()
        sym_list = [symbols] if isinstance(symbols, str) else list(symbols)
        if not sym_list:
            raise ContractError("[5PAISA] MarketFeed requires at least 1 symbol")
        if len(sym_list) > 50:
            raise ContractError(
                f"[5PAISA] MarketFeed supports up to 50 scrips, got {len(sym_list)}"
            )
        feed_items: list[dict[str, Any]] = []
        first_canon = ""
        for sym in sym_list:
            parsed = parse_5paisa_symbol(sym)
            if not first_canon:
                first_canon = parsed.canonical
            feed_items.append(
                {
                    "Exch": parsed.exch,
                    "ExchType": parsed.exch_type,
                    "ScripCode": str(parsed.scrip_code),
                    "ScripData": "",
                }
            )
        body = {
            "ClientCode": cc,
            "MarketFeedData": feed_items,
            "LastRequestTime": validate_no_control_chars(
                last_request_time, field_name="LastRequestTime"
            ).strip(),
            "RefreshRate": validate_no_control_chars(
                refresh_rate, field_name="RefreshRate"
            ).strip(),
        }
        return first_canon, body

    def get_market_feed(
        self,
        symbols: str | Sequence[str],
        *,
        last_request_time: str = "/Date(0)/",
        refresh_rate: str = "H",
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V1/MarketFeed`."""
        first_canon, body = self._build_market_feed_body(
            symbols, last_request_time=last_request_time, refresh_rate=refresh_rate
        )
        return self.request(
            "market_feed",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": first_canon},
        )

    def get_market_snapshot(self, symbols: str | Sequence[str]) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/MarketSnapshot`."""
        cc = self._require_client_code()
        sym_list = [symbols] if isinstance(symbols, str) else list(symbols)
        if not sym_list:
            raise ContractError("[5PAISA] MarketSnapshot requires at least 1 symbol")
        items: list[dict[str, Any]] = []
        first_canon = ""
        for sym in sym_list:
            parsed = parse_5paisa_symbol(sym)
            if not first_canon:
                first_canon = parsed.canonical
            items.append(
                {
                    "Exchange": parsed.exch,
                    "ExchangeType": parsed.exch_type,
                    "ScripCode": str(parsed.scrip_code),
                    "ScripData": "",
                }
            )
        return self.request(
            "market_snapshot",
            body={"ClientCode": cc, "Data": items},
            operation_kind="read",
            extra_data={"symbol_name": first_canon},
        )

    def get_market_depth(self, symbol: str) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V2/MarketDepth` (Level-5 Depth)."""
        cc = self._require_client_code()
        parsed = parse_5paisa_symbol(symbol)
        body = {
            "ClientCode": cc,
            "Exchange": parsed.exch,
            "ExchangeType": parsed.exch_type,
            "ScripCode": parsed.scrip_code,
            "ScripData": "",
        }
        return self.request(
            "market_depth",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": parsed.canonical},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderBookData(
                            raw, extra.get("symbol_name", parsed.canonical), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_tick(self, symbol: Any, extra_data: Any = None, **kwargs: Any) -> RequestData:
        canon, body = self._build_market_feed_body(
            str(symbol),
            last_request_time=str(kwargs.get("last_request_time") or "/Date(0)/"),
            refresh_rate=str(kwargs.get("refresh_rate") or "H"),
        )
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return self.request(
            "market_feed",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaTickerData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    async def async_get_tick(
        self, symbol: Any, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        canon, body = self._build_market_feed_body(
            str(symbol),
            last_request_time=str(kwargs.get("last_request_time") or "/Date(0)/"),
            refresh_rate=str(kwargs.get("refresh_rate") or "H"),
        )
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return await self.async_request(
            "market_feed",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": canon, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaTickerData(
                            raw, extra.get("symbol_name", canon), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_depth(
        self, symbol: Any, count: int = 5, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del count, extra_data, kwargs
        return self.get_market_depth(str(symbol))

    async def async_get_depth(
        self, symbol: Any, count: int = 5, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del count, kwargs
        cc = self._require_client_code()
        parsed = parse_5paisa_symbol(str(symbol))
        body = {
            "ClientCode": cc,
            "Exchange": parsed.exch,
            "ExchangeType": parsed.exch_type,
            "ScripCode": parsed.scrip_code,
            "ScripData": "",
        }
        ext_map = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        return await self.async_request(
            "market_depth",
            body=body,
            operation_kind="read",
            extra_data={"symbol_name": parsed.canonical, **ext_map},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderBookData(
                            raw, extra.get("symbol_name", parsed.canonical), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    # ------------------------------------------------------------------
    # 2. Historical Candles (`GET /V2/historical/{Exch}/{ExchType}/{ScripCode}/{Interval}`)
    # ------------------------------------------------------------------
    def _build_historical_params(
        self,
        symbol: str,
        period: str,
        *,
        count: int = 100,
        from_date: str | datetime | None = None,
        to_date: str | datetime | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, str]]:
        parsed = parse_5paisa_symbol(symbol)
        api_interval, bar_sec, max_days = resolve_5paisa_candle_interval(period)
        cnt_int = parse_strict_int(count, field_name="count")
        if cnt_int <= 0:
            raise ContractError(f"[5PAISA] Historical count must be > 0, got {count!r}")
        now_utc = datetime.now(UTC)

        if isinstance(to_date, datetime):
            end_str = format_5paisa_date_ist(to_date)
            end_day = datetime.strptime(end_str, "%Y-%m-%d").date()
            end_ref = to_date if to_date.tzinfo else to_date.replace(tzinfo=UTC)
        elif isinstance(to_date, date):
            end_day = to_date
            end_str = end_day.strftime("%Y-%m-%d")
            end_ref = datetime(end_day.year, end_day.month, end_day.day, tzinfo=UTC)
        elif isinstance(to_date, str):
            validate_no_control_chars(to_date, field_name="end")
            if to_date.strip():
                end_day = _parse_strict_iso_date(to_date, field_name="end")
                end_str = end_day.strftime("%Y-%m-%d")
                end_ref = datetime(end_day.year, end_day.month, end_day.day, tzinfo=UTC)
            else:
                end_str = format_5paisa_date_ist(now_utc)
                end_day = datetime.strptime(end_str, "%Y-%m-%d").date()
                end_ref = now_utc
        else:
            end_str = format_5paisa_date_ist(now_utc)
            end_day = datetime.strptime(end_str, "%Y-%m-%d").date()
            end_ref = now_utc

        if isinstance(from_date, datetime):
            from_str = format_5paisa_date_ist(from_date)
            from_day = datetime.strptime(from_str, "%Y-%m-%d").date()
        elif isinstance(from_date, date):
            from_day = from_date
            from_str = from_day.strftime("%Y-%m-%d")
        elif isinstance(from_date, str):
            validate_no_control_chars(from_date, field_name="from")
            if from_date.strip():
                from_day = _parse_strict_iso_date(from_date, field_name="from")
                from_str = from_day.strftime("%Y-%m-%d")
            else:
                needed_sec = max(bar_sec * max(cnt_int, 1) * 4, 86400 * 5)
                span_days = min(max_days, max(1, int(needed_sec // 86400) + 1))
                start_dt = end_ref - timedelta(days=span_days)
                from_str = format_5paisa_date_ist(start_dt)
                from_day = datetime.strptime(from_str, "%Y-%m-%d").date()
        else:
            needed_sec = max(bar_sec * max(cnt_int, 1) * 4, 86400 * 5)
            span_days = min(max_days, max(1, int(needed_sec // 86400) + 1))
            start_dt = end_ref - timedelta(days=span_days)
            from_str = format_5paisa_date_ist(start_dt)
            from_day = datetime.strptime(from_str, "%Y-%m-%d").date()

        if from_day > end_day:
            raise ContractError(
                f"[5PAISA] Historical from_date ({from_str}) must be <= to_date ({end_str})"
            )

        path_params = {
            "exch": parsed.exch.lower(),
            "exch_type": parsed.exch_type.lower(),
            "scrip_code": str(parsed.scrip_code),
            "interval": api_interval,
        }
        return parsed.canonical, path_params, {"from": from_str, "end": end_str}

    def get_historical_candles(
        self,
        symbol: str,
        interval: str = "1d",
        *,
        from_date: str | datetime | None = None,
        to_date: str | datetime | None = None,
        count: int = 100,
    ) -> RequestData:
        """Call official `GET /V2/historical/{Exch}/{ExchType}/{ScripCode}/{Interval}`."""
        canon, path_params, query = self._build_historical_params(
            symbol, interval, count=count, from_date=from_date, to_date=to_date
        )
        return self.request(
            "historical_candles",
            path_params=path_params,
            params=query,
            operation_kind="read",
            wrap_wcf=False,
            extra_data={"symbol_name": canon, "period": interval},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaBarData(
                            row,
                            extra.get("symbol_name", canon),
                            self.asset_type,
                            True,
                            bar_period=str(extra.get("period", interval)),
                        )
                        for row in extract_5paisa_candle_rows(raw)
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        return self.get_historical_candles(
            str(symbol),
            period,
            count=count,
            from_date=kwargs.get("from_date"),
            to_date=kwargs.get("to_date"),
        )

    async def async_get_kline(
        self,
        symbol: Any,
        period: Any,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del extra_data
        canon, path_params, query = self._build_historical_params(
            str(symbol),
            str(period),
            count=count,
            from_date=kwargs.get("from_date"),
            to_date=kwargs.get("to_date"),
        )
        return await self.async_request(
            "historical_candles",
            path_params=path_params,
            params=query,
            operation_kind="read",
            wrap_wcf=False,
            extra_data={"symbol_name": canon, "period": str(period)},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaBarData(
                            row,
                            extra.get("symbol_name", canon),
                            self.asset_type,
                            True,
                            bar_period=str(extra.get("period", str(period))),
                        )
                        for row in extract_5paisa_candle_rows(raw)
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    # ------------------------------------------------------------------
    # 3. Orders & Trade Book (`PlaceOrderRequest`, `ModifyOrderRequest`, `CancelOrderRequest`)
    # ------------------------------------------------------------------
    def place_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: int,
        price: Decimal | float | str | int = Decimal("0"),
        stop_loss_price: Decimal | float | str | int = Decimal("0"),
        is_intraday: bool = True,
        is_mtf: bool = False,
        order_validity: str = "0",
        disclosed_quantity: int = 0,
        ah_placed: str = "N",
        remote_order_id: str = "",
        scrip_data: str = "",
        algo_id: int | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V1/PlaceOrderRequest`."""
        parsed = parse_5paisa_symbol(symbol)
        norm_side = validate_no_control_chars(str(side or ""), field_name="side").strip().upper()
        if norm_side in {"BUY", "B"}:
            wire_side = "B"
        elif norm_side in {"SELL", "S"}:
            wire_side = "S"
        else:
            raise ContractError(f"[5PAISA] OrderType must be BUY/B or SELL/S, got {side!r}")

        qty_int = parse_strict_int(quantity, field_name="quantity")
        if qty_int <= 0:
            raise ContractError(f"[5PAISA] Qty must be a positive integer, got {quantity!r}")
        dis_int = parse_strict_int(disclosed_quantity, field_name="disclosed_quantity")
        if dis_int < 0 or dis_int > qty_int:
            raise ContractError(
                f"[5PAISA] DisQty ({dis_int}) must be between 0 and Qty ({qty_int})"
            )

        raw_val = str(order_validity if order_validity is not None else "0")
        norm_validity = (
            validate_no_control_chars(raw_val, field_name="order_validity").strip().upper() or "0"
        )
        if norm_validity in {"DAY", "0"}:
            wire_val = "0"
        elif norm_validity in {"IOC", "3"}:
            wire_val = "3"
        else:
            raise ContractError(
                f"[5PAISA] iOrderValidity supports '0' (DAY) or '3' (IOC), got {order_validity!r}"
            )

        raw_ah = str(ah_placed if ah_placed is not None else "N")
        norm_ah = validate_no_control_chars(raw_ah, field_name="ah_placed").strip().upper() or "N"
        if norm_ah not in {"Y", "N"}:
            raise ContractError(f"[5PAISA] AHPlaced must be 'Y' or 'N', got {ah_placed!r}")

        raw_roid = str(remote_order_id if remote_order_id is not None else "")
        clean_remote = validate_no_control_chars(raw_roid, field_name="RemoteOrderID").strip()
        if len(clean_remote) > FIVEPAISA_MAX_REMOTE_ORDER_ID_LEN:
            raise ContractError(
                f"[5PAISA] RemoteOrderID exceeds {FIVEPAISA_MAX_REMOTE_ORDER_ID_LEN} chars"
            )

        px_dec = to_decimal(price, default=None)
        sl_dec = to_decimal(stop_loss_price, default=None)
        if px_dec < Decimal("0"):
            raise ContractError(f"[5PAISA] Price must be >= 0, got {price!r}")
        if sl_dec < Decimal("0"):
            raise ContractError(f"[5PAISA] StopLossPrice must be >= 0, got {stop_loss_price!r}")

        intraday_bool = parse_strict_bool(is_intraday, field_name="is_intraday")
        mtf_bool = parse_strict_bool(is_mtf, field_name="is_mtf")
        raw_sd = str(scrip_data if scrip_data is not None else "")
        clean_sd = validate_no_control_chars(raw_sd, field_name="ScripData").strip()
        body: dict[str, Any] = {
            "OrderType": wire_side,
            "Exchange": parsed.exch,
            "ExchangeType": parsed.exch_type,
            "ScripCode": parsed.scrip_code,
            "ScripData": clean_sd,
            "Price": float(px_dec) if px_dec > Decimal("0") else 0,
            "StopLossPrice": float(sl_dec) if sl_dec > Decimal("0") else 0,
            "Qty": qty_int,
            "DisQty": dis_int,
            "IsIntraday": intraday_bool,
            "isMTF": mtf_bool,
            "iOrderValidity": wire_val,
            "AHPlaced": norm_ah,
        }
        if clean_remote:
            body["RemoteOrderID"] = clean_remote
        if algo_id is not None:
            body["AlgoID"] = parse_strict_int(algo_id, field_name="algo_id")

        return self.request(
            "place_order",
            body=body,
            operation_kind="write",
            client_order_id=client_order_id or clean_remote or None,
            extra_data={"symbol_name": parsed.canonical},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderData(
                            raw, extra.get("symbol_name", parsed.canonical), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "buy-limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if parse_strict_bool(post_only, field_name="post_only"):
            raise ContractError("[5PAISA] 5paisa Xstream does not support post_only orders")
        explicit_side = kwargs.get("side")
        if explicit_side is None and isinstance(extra_data, Mapping):
            explicit_side = extra_data.get("side")
        side, norm_kind = _parse_make_order_side_and_kind(order_type, explicit_side=explicit_side)
        qty_int = parse_strict_int(volume, field_name="volume")
        is_market = norm_kind in {"market", "stop-market"}
        if is_market:
            if price is not None and to_decimal(price, default=None) > Decimal("0"):
                raise ContractError(
                    f"[5PAISA] {norm_kind} order must not specify a positive limit price"
                )
            px_val = Decimal("0")
        else:
            if price is None:
                raise ContractError(f"[5PAISA] {norm_kind} order requires a positive price")
            px_val = to_decimal(price, default=None)
            if px_val <= Decimal("0"):
                raise ContractError(f"[5PAISA] {norm_kind} order price must be > 0, got {price!r}")

        sl_raw = kwargs.get("stop_loss_price", kwargs.get("stop_price", Decimal("0")))
        sl_dec = to_decimal(sl_raw, default=None) if sl_raw is not None else Decimal("0")
        if norm_kind in {"stop-limit", "stop-market"} and sl_dec <= Decimal("0"):
            raise ContractError(
                f"[5PAISA] {norm_kind} order requires stop_loss_price / stop_price > 0"
            )
        return self.place_order(
            symbol=str(symbol),
            side=side,
            quantity=qty_int,
            price=px_val,
            stop_loss_price=sl_dec,
            is_intraday=parse_strict_bool(
                kwargs.get("is_intraday", True), field_name="is_intraday"
            ),
            is_mtf=parse_strict_bool(kwargs.get("is_mtf", False), field_name="is_mtf"),
            order_validity=str(kwargs.get("order_validity") or "0"),
            disclosed_quantity=parse_strict_int(
                kwargs.get("disclosed_quantity", 0), field_name="disclosed_quantity"
            ),
            ah_placed=str(kwargs.get("ah_placed") or "N"),
            remote_order_id=str(kwargs.get("remote_order_id") or client_order_id or ""),
            client_order_id=client_order_id,
        )

    def modify_order(
        self,
        *,
        exch_order_id: str,
        quantity: int,
        price: Decimal | float | str | int = Decimal("0"),
        stop_loss_price: Decimal | float | str | int = Decimal("0"),
        disclosed_quantity: int = 0,
        symbol: str = "",
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V1/ModifyOrderRequest`.

        Official requirement: `ModifyOrderRequest` requires `ExchOrderID` (non-zero exchange ID).
        """
        raw_eoid = str(exch_order_id if exch_order_id is not None else "")
        eoid = validate_no_control_chars(raw_eoid, field_name="ExchOrderID").strip()
        if not eoid or eoid == "0":
            raise ContractError(
                "[5PAISA] ModifyOrderRequest requires a non-zero ExchOrderID from the exchange"
            )
        qty_int = parse_strict_int(quantity, field_name="quantity")
        if qty_int <= 0:
            raise ContractError(f"[5PAISA] Modified Qty must be > 0, got {quantity!r}")
        dis_int = parse_strict_int(disclosed_quantity, field_name="disclosed_quantity")
        if dis_int < 0 or dis_int > qty_int:
            raise ContractError(
                f"[5PAISA] Modified DisQty ({dis_int}) must be between 0 and Qty ({qty_int})"
            )
        px_dec = to_decimal(price, default=None)
        sl_dec = to_decimal(stop_loss_price, default=None)
        if px_dec < Decimal("0"):
            raise ContractError(f"[5PAISA] Modified Price must be >= 0, got {price!r}")
        if sl_dec < Decimal("0"):
            raise ContractError(
                f"[5PAISA] Modified StopLossPrice must be >= 0, got {stop_loss_price!r}"
            )
        body = {
            "ExchOrderID": eoid,
            "Qty": qty_int,
            "Price": float(px_dec) if px_dec > Decimal("0") else 0,
            "StopLossPrice": float(sl_dec) if sl_dec > Decimal("0") else 0,
            "DisQty": dis_int,
        }
        return self.request(
            "modify_order",
            body=body,
            operation_kind="write",
            extra_data={"symbol_name": symbol},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderData(
                            raw, extra.get("symbol_name", symbol), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V1/CancelOrderRequest` (`ExchOrderID`)."""
        del extra_data, kwargs
        raw_eoid = str(order_id if order_id is not None else "")
        eoid = validate_no_control_chars(raw_eoid, field_name="ExchOrderID").strip()
        if not eoid or eoid == "0":
            raise ContractError(
                "[5PAISA] CancelOrderRequest requires a non-zero ExchOrderID from the exchange"
            )
        sym_str = str(symbol or "").strip()
        return self.request(
            "cancel_order",
            body={"ExchOrderID": eoid},
            operation_kind="write",
            extra_data={"symbol_name": sym_str},
            normalize_func=lambda raw, extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderData(
                            raw, extra.get("symbol_name", sym_str), self.asset_type, True
                        )
                    ]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_order_book(self) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V4/OrderBook`."""
        cc = self._require_client_code()
        return self.request(
            "order_book",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "OrderBookDetail")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )

    def get_open_orders(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_order_book()

    def get_order_status(self, requests: Sequence[Mapping[str, str]]) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V3/OrderStatus` (`OrdStatusReqList`)."""
        cc = self._require_client_code()
        req_list: list[dict[str, str]] = []
        for item in requests:
            raw_ex = str(item.get("Exch") or item.get("exch") or "N")
            exch = validate_no_control_chars(raw_ex, field_name="Exch").strip().upper()
            raw_ro = str(item.get("RemoteOrderID") or item.get("remote_order_id") or "")
            roid = validate_no_control_chars(raw_ro, field_name="RemoteOrderID").strip()
            if not exch or not roid:
                raise ContractError("[5PAISA] V3/OrderStatus requires Exch and RemoteOrderID")
            req_list.append({"Exch": exch, "RemoteOrderID": roid})
        if not req_list:
            raise ContractError("[5PAISA] V3/OrderStatus requires at least 1 OrdStatusReqList item")
        return self.request(
            "order_status",
            body={"ClientCode": cc, "OrdStatusReqList": req_list},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaOrderData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "OrdStatusResLst")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )

    def query_order(
        self, symbol: Any, order_id: Any, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del extra_data, kwargs
        parsed = parse_5paisa_symbol(str(symbol))
        raw_oid = str(order_id if order_id is not None else "")
        roid = validate_no_control_chars(raw_oid, field_name="RemoteOrderID").strip()
        return self.get_order_status([{"Exch": parsed.exch, "RemoteOrderID": roid}])

    def get_trade_book(self) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V1/TradeBook`."""
        cc = self._require_client_code()
        return self.request(
            "trade_book",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaTradeData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "TradeBookDetail")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, count, start_time, end_time, extra_data, kwargs
        return self.get_trade_book()

    # ------------------------------------------------------------------
    # 4. Funds (`V4/Margin`, `MultiOrderMargin`), Positions & Holdings
    # ------------------------------------------------------------------
    def get_margin(self) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V4/Margin`."""
        cc = self._require_client_code()
        return self.request(
            "margin",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [FivePaisaBalanceData(raw, "INR", self.asset_type, True, account_id=cc)]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def calculate_multi_order_margin(
        self,
        orders: Sequence[Mapping[str, Any]],
        *,
        cover_positions: str = "N",
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/MultiOrderMargin`."""
        cc = self._require_client_code()
        ord_list = [dict(o) for o in orders]
        if not ord_list:
            raise ContractError("[5PAISA] MultiOrderMargin requires at least 1 order")
        cov = (
            validate_no_control_chars(
                str(cover_positions if cover_positions is not None else "N"),
                field_name="CoverPositions",
            )
            .strip()
            .upper()
            or "N"
        )
        if cov not in {"Y", "N"}:
            raise ContractError("[5PAISA] CoverPositions must be 'Y' or 'N'")
        return self.request(
            "multi_order_margin",
            body={"ClientCode": cc, "CoverPositions": cov, "Orders": ord_list},
            operation_kind="read",
        )

    def get_balance(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_margin()

    async def async_get_balance(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        cc = self._require_client_code()
        return await self.async_request(
            "margin",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [FivePaisaBalanceData(raw, "INR", self.asset_type, True, account_id=cc)]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_account(
        self, symbol: Any = "ALL", extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        cc = self._require_client_code()
        return self.request(
            "margin",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [FivePaisaAccountData(raw, "INR", self.asset_type, True, account_id=cc)]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    async def async_get_account(
        self, symbol: Any = "ALL", extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        cc = self._require_client_code()
        return await self.async_request(
            "margin",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [FivePaisaAccountData(raw, "INR", self.asset_type, True, account_id=cc)]
                ),
                is_5paisa_payload_success(raw),
            ),
        )

    def get_holdings(self) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V3/Holding`."""
        cc = self._require_client_code()
        return self.request(
            "holdings",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaPositionData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "Data")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )

    def get_positions(self) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/V3/NetPositionNetWise`."""
        cc = self._require_client_code()
        return self.request(
            "positions",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaPositionData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "NetPositionDetail")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )

    def get_position(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        return self.get_positions()

    async def async_get_position(
        self, symbol: Any = None, extra_data: Any = None, **kwargs: Any
    ) -> RequestData:
        del symbol, extra_data, kwargs
        cc = self._require_client_code()
        return await self.async_request(
            "positions",
            body={"ClientCode": cc},
            operation_kind="read",
            normalize_func=lambda raw, _extra: (
                _freeze_containers(
                    [
                        FivePaisaPositionData(row, "", self.asset_type, True)
                        for row in _extract_body_list(raw, "NetPositionDetail")
                    ]
                ),
                is_5paisa_payload_success(raw, allow_empty_cut=True),
            ),
        )
