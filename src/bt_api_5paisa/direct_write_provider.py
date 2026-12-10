"""Single-attempt `DirectWriteProviderPort` for 5paisa Xstream (`5PAISA___STK`).

Enforces L0 write-safety and official 5paisa Xstream / Indian exchange OMS invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O.
2. Never auto-fills `PlaceOrderRequest`: official `V1/PlaceOrderRequest` returns `BrokerOrderID`,
   `RemoteOrderID`, and `"ExchOrderID": "0"` (before exchange confirmation). New orders are
   projected as `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`), NEVER fake `FILLED`.
3. Triple 5paisa order identifier tracking & `ExchOrderID` resolution:
   - `PlaceOrderRequest` returns `BrokerOrderID` immediately while `ExchOrderID` is `"0"`.
   - `V1/ModifyOrderRequest` and `V1/CancelOrderRequest` require a non-zero `ExchOrderID`.
   - When `amend_order` or `cancel_order` is invoked with `BrokerOrderID`, `RemoteOrderID`, or
     `client_order_id`, this provider resolves the authoritative `ExchOrderID` via idempotent
     `V3/OrderStatus` / `V4/OrderBook` reads before executing the single-attempt mutation!
4. Maps `AmbiguousWriteError`, WCF `head.status == "-1"`, WCF XHTML `"Request Error"`, and post-wire
   timeouts / HTTP 5xx to `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) with 0 retries.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_5paisa.containers import extract_5paisa_order_row
from bt_api_5paisa.containers._helpers import extract_body_mapping
from bt_api_5paisa.errors import (
    classify_5paisa_error,
    extract_5paisa_error_from_exception,
    is_5paisa_payload_success,
    redact_5paisa_sensitive_data,
)
from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock
from bt_api_5paisa.normalization import (
    derive_5paisa_remote_order_id,
    parse_5paisa_timestamp_utc,
    parse_strict_bool,
    parse_strict_int,
    resolve_order_quantity_shares,
    to_decimal,
    validate_5paisa_quantity_unit,
)
from bt_api_5paisa.symbol_codec import FivePaisaSymbolCodec, parse_5paisa_symbol

__all__ = [
    "FIVEPAISA_MAX_CLIENT_ORDER_ID_LEN",
    "FIVEPAISA_MAX_TRACKED_ORDERS",
    "FivePaisaDirectWriteProvider",
    "create_5paisa_direct_write_provider",
    "map_5paisa_lifecycle_status",
    "project_5paisa_order_snapshot",
]

FIVEPAISA_MAX_CLIENT_ORDER_ID_LEN = 128
FIVEPAISA_MAX_TRACKED_ORDERS = 10_000
_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)
_TERMINAL_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.FILLED,
        OrderLifecycleStatus.CANCELED,
        OrderLifecycleStatus.REJECTED,
        OrderLifecycleStatus.EXPIRED,
    }
)
_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_order",
        "make_order",
        "modify_order",
        "cancel_order",
    }
)


def _clean_oid(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text or text in {"0", "null", "None"}:
        return None
    return text


def _extract_disclosed_qty_int(row: Mapping[str, Any]) -> int:
    """Read disclosed qty across `DisQty` (Place/Modify) and `DisClosedQty` (`V4/OrderBook`)."""
    raw_dis = (
        row.get("DisQty") if row.get("DisQty") not in (None, "") else row.get("DisClosedQty", 0)
    )
    return max(0, int(to_decimal(raw_dis, "0")))


def map_5paisa_lifecycle_status(
    raw_status: Any,
    *,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map official 5paisa `OrderStatus` / `Status` to `OrderLifecycleStatus`."""
    text = str(raw_status or "").strip().upper()
    if is_place_ack and (not text or text in {"0", "SUCCESS"}):
        return OrderLifecycleStatus.SUBMITTED

    if text in {"CANCELLED", "CANCELED", "AH CANCELLED"}:
        return OrderLifecycleStatus.CANCELED
    if text in {"FULLY EXECUTED", "EXECUTED", "COMPLETE", "COMPLETED", "FILLED", "TRADED"}:
        return OrderLifecycleStatus.FILLED
    if text in {"PARTIALLY EXECUTED", "PARTIALLY FILLED", "PARTIAL"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if text in {"REJECTED BY 5P", "REJECTED BY EXCH", "REJECTED", "FAILED"}:
        return OrderLifecycleStatus.REJECTED
    if text == "EXPIRED":
        return OrderLifecycleStatus.EXPIRED
    if text in {"AH PLACED", "XMITTED", "SUBMITTED"}:
        return OrderLifecycleStatus.SUBMITTED
    if text in {"PENDING", "OPEN", "MODIFIED", "AH MODIFIED", "NEW"}:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    if text == "UNKNOWN":
        return OrderLifecycleStatus.EXECUTION_UNKNOWN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _detect_order_type(
    row: Mapping[str, Any],
    fallback: OrderType | None = None,
) -> OrderType:
    at_mkt = str(row.get("AtMarket") or "").strip().upper() == "Y"
    with_sl = str(row.get("WithSL") or "").strip().upper() == "Y"
    sl_px = to_decimal(row.get("SLTriggerRate", row.get("StopLossPrice", 0)), "0")
    rate_raw = (
        row.get("Rate") if row.get("Rate") is not None else row.get("OrderRate", row.get("Price"))
    )
    if with_sl or sl_px > Decimal("0"):
        rate_dec = to_decimal(rate_raw, "0") if rate_raw is not None else Decimal("0")
        return (
            OrderType.STOP_MARKET if (at_mkt or rate_dec <= Decimal("0")) else OrderType.STOP_LIMIT
        )
    if at_mkt:
        return OrderType.MARKET
    if rate_raw is not None:
        return OrderType.MARKET if to_decimal(rate_raw, "0") <= Decimal("0") else OrderType.LIMIT
    return fallback if fallback is not None else OrderType.LIMIT


def project_5paisa_order_snapshot(
    payload: Mapping[str, Any],
    *,
    route: str,
    account_id: str,
    codec: FivePaisaSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit = "shares",
    fallback_price: Decimal | None = None,
    fallback_stop_loss_price: Decimal | None = None,
    fallback_disclosed_qty: int | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
) -> OrderSnapshot:
    """Project a 5paisa REST or WebSocket order payload into an immutable `OrderSnapshot`."""
    row = extract_5paisa_order_row(payload, target_order_id=fallback_order_id)
    exch = str(row.get("Exch") or row.get("Exchange") or "").strip().upper()
    exch_type = str(row.get("ExchType") or row.get("ExchangeType") or "").strip().upper()
    code_dec = to_decimal(row.get("ScripCode", 0), "0")

    canon_sym: str | None = None
    if exch and exch_type and code_dec > Decimal("0") and code_dec == code_dec.to_integral_value():
        with contextlib.suppress(Exception):
            canon_sym = codec.to_canonical_symbol(f"{exch}:{exch_type}:{int(code_dec)}")
    if canon_sym is None:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)

    exch_oid = _clean_oid(row.get("ExchOrderID"))
    broker_oid = _clean_oid(
        row.get("BrokerOrderId")
        if row.get("BrokerOrderId") is not None
        else row.get("BrokerOrderID")
    )
    remote_oid = _clean_oid(row.get("RemoteOrderID"))
    oid = exch_oid or broker_oid or _clean_oid(fallback_order_id) or remote_oid or ""
    eff_coid = client_order_id or remote_oid

    side_raw = str(row.get("BuySell") or row.get("OrderType") or "").strip().upper()
    if side_raw in {"S", "SELL"}:
        side = OrderSide.SELL
    elif side_raw in {"B", "BUY"}:
        side = OrderSide.BUY
    else:
        side = fallback_side

    o_type = (
        fallback_order_type
        if (is_place_ack and fallback_order_type is not None)
        else _detect_order_type(row, fallback_order_type)
    )

    qty_raw = row.get("Qty") if row.get("Qty") is not None else row.get("OrderQty")
    orig_qty = (
        to_decimal(qty_raw, "0")
        if qty_raw not in (None, "")
        else (fallback_qty if fallback_qty is not None else Decimal("0"))
    )
    filled_qty = (
        to_decimal(row.get("TradedQty"), "0")
        if row.get("TradedQty") not in (None, "")
        else (fallback_filled_qty if fallback_filled_qty is not None else Decimal("0"))
    )

    price: Decimal | None = None
    rate_raw = (
        row.get("Rate") if row.get("Rate") is not None else row.get("OrderRate", row.get("Price"))
    )
    if rate_raw not in (None, ""):
        px_dec = to_decimal(rate_raw, "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    if row.get("AveragePrice") not in (None, ""):
        avg_dec = to_decimal(row.get("AveragePrice"), "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    raw_st = row.get("OrderStatus") if row.get("OrderStatus") is not None else row.get("Status")
    status = (
        force_status
        if force_status is not None
        else map_5paisa_lifecycle_status(
            raw_st,
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
        )
    )

    ts_raw = row.get("ExchOrderTime") or row.get("BrokerOrderTime") or row.get("Time")
    updated_at = (
        parse_5paisa_timestamp_utc(ts_raw) if ts_raw not in (None, "") else datetime.now(UTC)
    )

    extensions: dict[str, Any] = {"exchange": "5PAISA"}
    if exch:
        extensions["fivepaisa_exch"] = exch
    if exch_type:
        extensions["fivepaisa_exch_type"] = exch_type
    if exch_oid:
        extensions["exch_order_id"] = exch_oid
    if broker_oid:
        extensions["broker_order_id"] = broker_oid
    if remote_oid:
        extensions["remote_order_id"] = remote_oid
    if row.get("ScripName") or row.get("Symbol"):
        extensions["scrip_name"] = str(row.get("ScripName") or row.get("Symbol")).strip()
    if row.get("DelvIntra"):
        extensions["delv_intra"] = str(row["DelvIntra"]).strip().upper()
    if row.get("Reason") or row.get("Message"):
        extensions["status_text"] = str(row.get("Reason") or row.get("Message")).strip()
    row_sl = to_decimal(row.get("SLTriggerRate", row.get("StopLossPrice", 0)), "0")
    eff_sl = (
        row_sl
        if row_sl > Decimal("0")
        else (fallback_stop_loss_price if fallback_stop_loss_price is not None else Decimal("0"))
    )
    if eff_sl > Decimal("0"):
        extensions["stop_loss_price"] = str(eff_sl)
    row_dis = _extract_disclosed_qty_int(row)
    eff_dis = (
        row_dis
        if row_dis > 0
        else (fallback_disclosed_qty if fallback_disclosed_qty is not None else 0)
    )
    if eff_dis > 0:
        extensions["disclosed_quantity"] = eff_dis

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit=fallback_quantity_unit,
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=position_effect,
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class FivePaisaDirectWriteProvider:
    """Single-attempt 5paisa Xstream writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: FivePaisaRequestDataStock | None = None,
        *,
        route: str = "5PAISA___STK",
        max_tracked_orders: int = FIVEPAISA_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "5PAISA___STK").strip().upper()
        self._feed = (
            feed if feed is not None else FivePaisaRequestDataStock(exchange_name=self.route)
        )
        self.execution_ids_trading_day_scoped: bool = False
        self._codec = FivePaisaSymbolCodec("STK")
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._generation = 1
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))

        # Bidirectional indices across primary_oid, exch_oid, broker_oid, remote_oid, coid
        self._primary_by_alias: OrderedDict[str, str] = OrderedDict()
        self._primary_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._exch_oid_by_primary: OrderedDict[str, str] = OrderedDict()
        self._remote_oid_by_primary: OrderedDict[str, str] = OrderedDict()
        self._broker_oid_by_primary: OrderedDict[str, str] = OrderedDict()
        self._coid_by_primary: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_primary: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_primary: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> FivePaisaRequestDataStock:
        return self._feed

    def current_session_generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_session_generation(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"5P{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=account_id,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_primary_order_id(
        self,
        identifier: str | None,
        *,
        account_id: str | None = None,
    ) -> str | None:
        clean = _clean_oid(identifier)
        if clean is None:
            return None
        with self._lock:
            if clean in self._last_order_by_primary:
                return clean
            if clean in self._primary_by_alias:
                return self._primary_by_alias[clean]
            if account_id is not None:
                found = self._primary_by_acct_coid.get((account_id, clean))
                if found is not None:
                    return found
                roid = derive_5paisa_remote_order_id(clean)
                if roid and roid in self._primary_by_alias:
                    return self._primary_by_alias[roid]
            return None

    def lookup_exch_order_id(
        self, identifier: str | None, *, account_id: str | None = None
    ) -> str | None:
        prim = self.lookup_primary_order_id(identifier, account_id=account_id)
        with self._lock:
            if prim is not None and prim in self._exch_oid_by_primary:
                return self._exch_oid_by_primary[prim]
        return None

    def lookup_remote_order_id(
        self, identifier: str | None, *, account_id: str | None = None
    ) -> str | None:
        prim = self.lookup_primary_order_id(identifier, account_id=account_id)
        with self._lock:
            if prim is not None and prim in self._remote_oid_by_primary:
                return self._remote_oid_by_primary[prim]
        return None

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        broker_order_id: str | None = None,
        remote_order_id: str | None = None,
        account_id: str | None = None,
    ) -> str | None:
        for cand in (venue_order_id, broker_order_id, remote_order_id):
            prim = self.lookup_primary_order_id(cand, account_id=account_id)
            if prim is not None:
                with self._lock:
                    coid = self._coid_by_primary.get(prim)
                if coid is not None:
                    return coid
        return _clean_oid(remote_order_id)

    def lookup_strategy_id(
        self,
        venue_order_id: str,
        *,
        broker_order_id: str | None = None,
        remote_order_id: str | None = None,
    ) -> str | None:
        for cand in (venue_order_id, broker_order_id, remote_order_id):
            prim = self.lookup_primary_order_id(cand)
            if prim is not None:
                with self._lock:
                    if prim in self._strategy_by_primary:
                        return self._strategy_by_primary[prim]
        return None

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        prim = self.lookup_primary_order_id(order_id, account_id=account_id) or (
            self.lookup_primary_order_id(client_order_id, account_id=account_id)
            if client_order_id
            else None
        )
        if prim is None:
            return None
        with self._lock:
            found = self._last_order_by_primary.get(prim)
        if found is not None and account_id is not None and found.account_id != account_id:
            return None
        return found

    def _extract_remote_row_symbol(self, remote_row: Mapping[str, Any]) -> str | None:
        if not remote_row:
            return None
        r_exch = str(remote_row.get("Exch") or remote_row.get("Exchange") or "").strip().upper()
        r_type = (
            str(remote_row.get("ExchType") or remote_row.get("ExchangeType") or "").strip().upper()
        )
        r_code_dec = to_decimal(remote_row.get("ScripCode", 0), "0")
        if (
            r_exch
            and r_type
            and r_code_dec > Decimal("0")
            and r_code_dec == r_code_dec.to_integral_value()
        ):
            with contextlib.suppress(ContractError):
                return self._codec.to_canonical_symbol(f"{r_exch}:{r_type}:{int(r_code_dec)}")
        return None

    @staticmethod
    def _extract_remote_row_status(
        remote_row: Mapping[str, Any],
    ) -> OrderLifecycleStatus | None:
        if not remote_row:
            return None
        raw_st = (
            remote_row.get("OrderStatus")
            if remote_row.get("OrderStatus") is not None
            else remote_row.get("Status")
        )
        if raw_st in (None, ""):
            return None
        orig_qty = to_decimal(remote_row.get("Qty", remote_row.get("OrderQty", 0)), "0")
        filled_qty = to_decimal(remote_row.get("TradedQty", 0), "0")
        return map_5paisa_lifecycle_status(
            raw_st,
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=False,
        )

    def _record_tracked_order(
        self,
        *,
        primary_oid: str,
        exch_oid: str | None,
        broker_oid: str | None,
        remote_oid: str | None,
        coid_str: str,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        if not primary_oid:
            return
        with self._lock:
            # Migrate an earlier broker_oid-keyed entry once exch_oid becomes available
            if (
                exch_oid
                and broker_oid
                and broker_oid in self._last_order_by_primary
                and primary_oid == exch_oid
                and broker_oid != exch_oid
            ):
                old_coid = self._coid_by_primary.pop(broker_oid, None)
                old_strat = self._strategy_by_primary.pop(broker_oid, None)
                self._last_order_by_primary.pop(broker_oid, None)
                self._broker_oid_by_primary.pop(broker_oid, None)
                self._remote_oid_by_primary.pop(broker_oid, None)
                if not coid_str and old_coid:
                    coid_str = old_coid
                if strategy_id is None and old_strat is not None:
                    strategy_id = old_strat

            for alias in (primary_oid, exch_oid, broker_oid, remote_oid):
                if alias:
                    self._primary_by_alias[alias] = primary_oid
                    self._primary_by_alias.move_to_end(alias)

            if coid_str:
                acct_key = (snap.account_id, coid_str)
                self._primary_by_acct_coid[acct_key] = primary_oid
                self._primary_by_acct_coid.move_to_end(acct_key)
                self._coid_by_primary[primary_oid] = coid_str
                self._coid_by_primary.move_to_end(primary_oid)

            if exch_oid:
                self._exch_oid_by_primary[primary_oid] = exch_oid
                self._exch_oid_by_primary.move_to_end(primary_oid)
            if broker_oid:
                self._broker_oid_by_primary[primary_oid] = broker_oid
                self._broker_oid_by_primary.move_to_end(primary_oid)
            if remote_oid:
                self._remote_oid_by_primary[primary_oid] = remote_oid
                self._remote_oid_by_primary.move_to_end(primary_oid)

            self._last_order_by_primary[primary_oid] = snap
            self._last_order_by_primary.move_to_end(primary_oid)
            if strategy_id is not None:
                self._strategy_by_primary[primary_oid] = strategy_id
                self._strategy_by_primary.move_to_end(primary_oid)

            while len(self._last_order_by_primary) > self._max_tracked_orders:
                evict_id = next(
                    (
                        cand
                        for cand, s in self._last_order_by_primary.items()
                        if s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_id is None:
                    evict_id, _ = self._last_order_by_primary.popitem(last=False)
                else:
                    self._last_order_by_primary.pop(evict_id, None)
                ev_coid = self._coid_by_primary.pop(evict_id, None)
                ev_exch = self._exch_oid_by_primary.pop(evict_id, None)
                ev_brok = self._broker_oid_by_primary.pop(evict_id, None)
                ev_rem = self._remote_oid_by_primary.pop(evict_id, None)
                self._strategy_by_primary.pop(evict_id, None)
                for al in (evict_id, ev_exch, ev_brok, ev_rem):
                    if al and self._primary_by_alias.get(al) == evict_id:
                        self._primary_by_alias.pop(al, None)
                if ev_coid:
                    for k_acct in [
                        k for k, v in self._primary_by_acct_coid.items() if v == evict_id
                    ]:
                        self._primary_by_acct_coid.pop(k_acct, None)

    def _resolve_exch_order_id_remote(
        self,
        *,
        symbol: str | None,
        order_id: str | None,
        client_order_id: str | None,
        account_id: str,
    ) -> tuple[str | None, Mapping[str, Any]]:
        """Resolve non-zero `ExchOrderID` via cache, `V3/OrderStatus`, or `V4/OrderBook`."""
        clean_oid = _clean_oid(order_id)
        cached_exch = self.lookup_exch_order_id(clean_oid, account_id=account_id) or (
            self.lookup_exch_order_id(client_order_id, account_id=account_id)
            if client_order_id
            else None
        )
        if cached_exch:
            return cached_exch, {}

        prior = self.lookup_tracked_order(
            order_id=clean_oid, client_order_id=client_order_id, account_id=account_id
        )
        remote_oid = (
            self.lookup_remote_order_id(clean_oid, account_id=account_id)
            or (
                self.lookup_remote_order_id(client_order_id, account_id=account_id)
                if client_order_id
                else None
            )
            or (
                str(prior.venue_extensions.get("remote_order_id")).strip()
                if prior is not None and prior.venue_extensions.get("remote_order_id")
                else None
            )
            or (derive_5paisa_remote_order_id(client_order_id) if client_order_id else None)
        )
        exch_hint = "N"
        sym_ref = symbol or (prior.symbol if prior is not None else None)
        if sym_ref:
            try:
                exch_hint = parse_5paisa_symbol(sym_ref).exch
            except Exception:
                exch_hint = "N"

        # 1. Try `V3/OrderStatus` by `(Exch, RemoteOrderID)` (idempotent read)
        if remote_oid:
            with contextlib.suppress(Exception):
                st_raw = self._feed.get_order_status(
                    [{"Exch": exch_hint, "RemoteOrderID": remote_oid}]
                ).get_input_data()
                if is_5paisa_payload_success(st_raw, allow_empty_cut=True):
                    st_body = extract_body_mapping(st_raw)
                    rows = st_body.get("OrdStatusResLst")
                    if isinstance(rows, list):
                        for r in rows:
                            if isinstance(r, Mapping):
                                found_eoid = _clean_oid(r.get("ExchOrderID"))
                                if found_eoid:
                                    return found_eoid, r

        # 2. Try `V4/OrderBook` matching `ExchOrderID`, `BrokerOrderId`, or `RemoteOrderID`
        with contextlib.suppress(Exception):
            ob_raw = self._feed.get_order_book().get_input_data()
            if is_5paisa_payload_success(ob_raw, allow_empty_cut=True):
                ob_body = extract_body_mapping(ob_raw)
                rows = ob_body.get("OrderBookDetail")
                if isinstance(rows, list):
                    for r in rows:
                        if not isinstance(r, Mapping):
                            continue
                        r_eoid = _clean_oid(r.get("ExchOrderID"))
                        r_boid = _clean_oid(r.get("BrokerOrderId", r.get("BrokerOrderID")))
                        r_roid = _clean_oid(r.get("RemoteOrderID"))
                        if (clean_oid and clean_oid in {r_eoid, r_boid, r_roid}) or (
                            remote_oid and remote_oid == r_roid
                        ):
                            return r_eoid, r

        # 3. Accept an external direct ExchOrderID not previously tracked as BrokerOrderID
        if clean_oid and (
            prior is None or prior.venue_extensions.get("broker_order_id") != clean_oid
        ):
            return clean_oid, {}
        return None, {}

    def _redact(self, msg: object) -> str:
        return redact_5paisa_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, json.JSONDecodeError | UnicodeError):
            return self._unknown(grant, native_id, "5P_WCF_REQUEST_ERROR", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "5P_10_OPS_RATE_LIMIT", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_5paisa_error_from_exception(
                exc, binding=self._feed.credential_binding
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            sc = getattr(exc, "status_code", None)
            if sc is not None and (int(sc) >= 500 or int(sc) == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> tuple[Mapping[str, Any] | None, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if isinstance(payload, str):
            classified_str = classify_5paisa_error(payload, binding=self._feed.credential_binding)
            return None, self._unknown(
                grant,
                native_id,
                classified_str.code if classified_str else "5P_WCF_REQUEST_ERROR",
                classified_str.message if classified_str else payload,
            )
        if not isinstance(payload, Mapping):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-mapping JSON payload returned by 5paisa write endpoint",
            )
        if not is_5paisa_payload_success(payload, allow_empty_cut=False):
            classified = classify_5paisa_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed 5paisa write response",
            )
        return payload, None

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] 5paisa feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing or expired 5paisa AccessToken "
                f"(daily 23:59 IST expiry) for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[5PAISA___STK] Official 5paisa Xstream provides no bulk cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[5PAISA___STK] PlaceOrderRequest supports DAY ('0') and IOC ('3') only"
                )
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported 5paisa raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported 5paisa write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if len(native_id.client_order_id) > FIVEPAISA_MAX_CLIENT_ORDER_ID_LEN:
            return self._reject(
                grant,
                native_id,
                "CLIENT_ORDER_ID_TOO_LONG",
                f"client_order_id exceeds {FIVEPAISA_MAX_CLIENT_ORDER_ID_LEN} characters",
            )

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported 5paisa write operation {operation!r}"
        )

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        if price is not None and price < Decimal("0"):
            return ("5P_INVALID_PRICE", f"Order price must be >= 0, got {price}")
        if stop_price is not None and stop_price < Decimal("0"):
            return ("5P_INVALID_STOP_PRICE", f"StopLossPrice must be >= 0, got {stop_price}")
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and price > Decimal("0") and (price % spec.tick_size) != Decimal("0"):
            return (
                "5P_INVALID_PRICE_TICK",
                f"Order price {price} is not aligned to tick_size {spec.tick_size}",
            )
        if (
            stop_price is not None
            and stop_price > Decimal("0")
            and (stop_price % spec.tick_size) != Decimal("0")
        ):
            return (
                "5P_INVALID_STOP_TICK",
                f"StopLossPrice {stop_price} is not aligned to tick_size {spec.tick_size}",
            )
        return None

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                "[5PAISA___STK] 5paisa Xstream does not support post_only orders",
            )

        try:
            validate_5paisa_quantity_unit(self.route, request)
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "5P_INVALID_SYMBOL_OR_UNIT", exc)

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        try:
            shares_int = resolve_order_quantity_shares(request, spec)
            coid = (request.client_order_id or native_id.client_order_id).strip()
            explicit_roid = (
                str(ext.get("remote_order_id")).strip()
                if ext.get("remote_order_id") is not None
                else None
            )
            remote_oid = derive_5paisa_remote_order_id(coid, explicit_remote_order_id=explicit_roid)
        except ContractError as exc:
            return self._reject(grant, native_id, "5P_INVALID_QUANTITY_OR_TAG", exc)

        if coid:
            existing = self.lookup_tracked_order(
                client_order_id=coid,
                account_id=native_id.account_id,
            )
            if existing is not None and existing.status in _ACTIVE_STATUSES:
                return self._reject(
                    grant,
                    native_id,
                    "DUPLICATE_CLIENT_ORDER_ID",
                    f"Active order already tracked for client_order_id={coid!r}",
                )

        try:
            raw_ext_sl = (
                to_decimal(ext["stop_loss_price"], default=None)
                if ext.get("stop_loss_price") is not None
                else None
            )
        except ContractError as exc:
            return self._reject(grant, native_id, "5P_INVALID_STOP_PRICE", exc)
        cand_sl = request.stop_price if request.stop_price is not None else raw_ext_sl
        px_err = self._validate_price_against_spec(request.price, cand_sl, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        if request.order_type == OrderType.STOP_LIMIT:
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MISSING_LIMIT_PRICE",
                    "STOP_LIMIT order requires price > 0",
                )
            sl_px = cand_sl if cand_sl is not None else Decimal("0")
            if sl_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MISSING_STOP_PRICE",
                    "STOP_LIMIT order requires stop_price / stop_loss_price > 0",
                )
            wire_px = request.price
        elif request.order_type == OrderType.STOP_MARKET:
            if request.price is not None and request.price > Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MARKET_ORDER_HAS_PRICE",
                    "STOP_MARKET order must not specify a positive limit price",
                )
            sl_px = cand_sl if cand_sl is not None else Decimal("0")
            if sl_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MISSING_STOP_PRICE",
                    "STOP_MARKET order requires stop_price / stop_loss_price > 0",
                )
            wire_px = Decimal("0")
        elif request.order_type == OrderType.MARKET:
            if request.price is not None and request.price > Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MARKET_ORDER_HAS_PRICE",
                    "MARKET order must not specify a positive limit price",
                )
            wire_px = Decimal("0")
            sl_px = Decimal("0")
        else:
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MISSING_LIMIT_PRICE",
                    "LIMIT order requires price > 0",
                )
            wire_px = request.price
            sl_px = Decimal("0")

        validity = "3" if request.time_in_force == TimeInForce.IOC else "0"
        prod_type = str(ext.get("product_type") or "").strip().upper()
        try:
            is_intraday = (
                parse_strict_bool(ext["is_intraday"], field_name="is_intraday")
                if "is_intraday" in ext
                else (prod_type not in {"DELIVERY", "CNC", "D"})
            )
            is_mtf = (
                parse_strict_bool(ext["is_mtf"], field_name="is_mtf") if "is_mtf" in ext else False
            )
            dis_placed = (
                parse_strict_int(ext["disclosed_quantity"], field_name="disclosed_quantity")
                if ext.get("disclosed_quantity") is not None
                else 0
            )
            algo_id = (
                parse_strict_int(ext["algo_id"], field_name="algo_id")
                if ext.get("algo_id") is not None
                else None
            )
        except ContractError as exc:
            return self._reject(grant, native_id, "5P_INVALID_INPUT", exc)

        ah_placed = "Y" if str(ext.get("ah_placed") or "N").strip().upper() == "Y" else "N"

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.place_order(
                    symbol=canon_sym,
                    side=request.side.value,
                    quantity=shares_int,
                    price=wire_px,
                    stop_loss_price=sl_px,
                    is_intraday=is_intraday,
                    is_mtf=is_mtf,
                    order_validity=validity,
                    disclosed_quantity=dis_placed,
                    ah_placed=ah_placed,
                    remote_order_id=remote_oid,
                    scrip_data=str(ext.get("scrip_data") or ""),
                    algo_id=algo_id,
                    client_order_id=coid,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "5P_INVALID_INPUT", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        body = extract_body_mapping(payload)
        exch_oid = _clean_oid(body.get("ExchOrderID"))
        broker_oid = _clean_oid(
            body.get("BrokerOrderID")
            if body.get("BrokerOrderID") is not None
            else body.get("BrokerOrderId")
        )
        resp_roid = _clean_oid(body.get("RemoteOrderID")) or (remote_oid or None)
        primary_oid = exch_oid or broker_oid or resp_roid
        if primary_oid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_ORDER_ID",
                "PlaceOrderRequest omitted BrokerOrderID, ExchOrderID, and RemoteOrderID",
            )

        # CRITICAL: Order status at PlaceOrderRequest ack is SUBMITTED, NEVER fake FILLED!
        snap = project_5paisa_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=primary_oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=(
                Decimal(shares_int) if request.quantity_unit != "lots" else request.quantity
            ),
            fallback_quantity_unit=request.quantity_unit,
            fallback_price=request.price,
            fallback_stop_loss_price=sl_px if sl_px > Decimal("0") else None,
            fallback_disclosed_qty=dis_placed if dis_placed > 0 else None,
            fallback_filled_qty=Decimal("0"),
            position_effect=request.position_effect,
            force_status=OrderLifecycleStatus.SUBMITTED,
            is_place_ack=True,
        )
        self._record_tracked_order(
            primary_oid=primary_oid,
            exch_oid=exch_oid,
            broker_oid=broker_oid,
            remote_oid=resp_roid,
            coid_str=coid,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "5P_INVALID_SYMBOL", exc)

        prior = self.lookup_tracked_order(
            order_id=request.order_id,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None and canon_sym != prior.symbol:
            return self._reject(
                grant,
                native_id,
                "ORDER_SYMBOL_MISMATCH",
                f"Amend symbol {canon_sym!r} != tracked order symbol {prior.symbol!r}",
            )
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "ORDER_ALREADY_TERMINAL",
                f"Cannot amend order in terminal status {prior.status.value}",
            )

        exch_oid, remote_row = self._resolve_exch_order_id_remote(
            symbol=canon_sym,
            order_id=request.order_id,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        remote_sym = self._extract_remote_row_symbol(remote_row)
        if remote_sym is not None and remote_sym != canon_sym:
            return self._reject(
                grant,
                native_id,
                "ORDER_SYMBOL_MISMATCH",
                f"Amend symbol {canon_sym!r} != remote order symbol {remote_sym!r}",
            )
        remote_status = self._extract_remote_row_status(remote_row)
        if remote_status is not None and remote_status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "ORDER_ALREADY_TERMINAL",
                f"Cannot amend remote order in terminal status {remote_status.value}",
            )
        if exch_oid is None:
            return self._reject(
                grant,
                native_id,
                "5P_EXCH_ORDER_ID_UNAVAILABLE",
                "5paisa ModifyOrderRequest requires a confirmed non-zero ExchOrderID",
            )

        eff_otype = (
            prior.order_type
            if prior is not None
            else (
                _detect_order_type(remote_row, OrderType.LIMIT) if remote_row else OrderType.LIMIT
            )
        )
        if request.new_price is not None:
            if request.new_price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_INVALID_PRICE",
                    f"Amended limit price must be > 0, got {request.new_price}",
                )
            if eff_otype in {OrderType.MARKET, OrderType.STOP_MARKET}:
                return self._reject(
                    grant,
                    native_id,
                    "5P_MARKET_ORDER_PRICE_AMEND",
                    f"Cannot amend limit price on {eff_otype.value} order",
                )

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        if eff_otype in {OrderType.MARKET, OrderType.STOP_MARKET}:
            eff_price: Decimal | None = None
        else:
            eff_price = (
                request.new_price
                if request.new_price is not None
                else (
                    prior.price
                    if prior is not None and prior.price is not None
                    else to_decimal(remote_row.get("Rate", remote_row.get("OrderRate", 0)), "0")
                )
            )
            if eff_price is None or eff_price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_MISSING_LIMIT_PRICE",
                    f"{eff_otype.value} amend requires a positive limit price",
                )

        eff_qty = (
            request.new_quantity
            if request.new_quantity is not None
            else (
                prior.quantity
                if prior is not None
                else to_decimal(remote_row.get("Qty", remote_row.get("OrderQty", 0)), "0")
            )
        )
        if eff_qty <= Decimal("0") or eff_qty != eff_qty.to_integral_value():
            return self._reject(
                grant,
                native_id,
                "5P_INVALID_QUANTITY",
                f"Amended quantity must be a positive integer, got {eff_qty}",
            )

        lot_size = (
            spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
        )
        q_unit: QuantityUnit = (
            request.quantity_unit
            if request.quantity_unit is not None
            else (prior.quantity_unit if prior is not None else "shares")
        )
        if q_unit == "lots":
            shares_int = int(eff_qty * lot_size)
        else:
            if (eff_qty % lot_size) != Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "5P_INVALID_LOT_MULTIPLE",
                    f"Amended quantity {eff_qty} is not a multiple of lot_size {lot_size}",
                )
            shares_int = int(eff_qty)

        prior_filled_shares = Decimal("0")
        if prior is not None and prior.filled_quantity > Decimal("0"):
            prior_filled_shares = (
                prior.filled_quantity * lot_size
                if prior.quantity_unit == "lots"
                else prior.filled_quantity
            )
        remote_filled_shares = (
            to_decimal(remote_row.get("TradedQty"), "0")
            if remote_row.get("TradedQty") not in (None, "")
            else Decimal("0")
        )
        filled_shares = max(prior_filled_shares, remote_filled_shares)
        if Decimal(shares_int) < filled_shares:
            return self._reject(
                grant,
                native_id,
                "5P_QTY_BELOW_FILLED",
                f"Amended Qty ({shares_int}) cannot be less than filled quantity ({filled_shares})",
            )

        ext = request.venue_extensions
        if ext.get("new_stop_loss_price") is not None:
            try:
                sl_px = to_decimal(ext["new_stop_loss_price"], default=None)
            except ContractError as exc:
                return self._reject(grant, native_id, "5P_INVALID_STOP_PRICE", exc)
        elif prior is not None and prior.venue_extensions.get("stop_loss_price"):
            sl_px = to_decimal(prior.venue_extensions.get("stop_loss_price"), "0")
        else:
            sl_px = to_decimal(
                remote_row.get("SLTriggerRate", remote_row.get("StopLossPrice", 0)), "0"
            )

        if eff_otype in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET} and sl_px <= Decimal("0"):
            return self._reject(
                grant,
                native_id,
                "5P_MISSING_STOP_PRICE",
                f"{eff_otype.value} amend requires a positive stop_loss_price",
            )

        px_err = self._validate_price_against_spec(eff_price, sl_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        if ext.get("new_disclosed_quantity") is not None:
            try:
                dis_qty = parse_strict_int(
                    ext["new_disclosed_quantity"], field_name="new_disclosed_quantity"
                )
            except ContractError as exc:
                return self._reject(grant, native_id, "5P_INVALID_DISCLOSED_QTY", exc)
            if dis_qty < 0 or dis_qty > shares_int:
                return self._reject(
                    grant,
                    native_id,
                    "5P_INVALID_DISCLOSED_QTY",
                    f"DisQty ({dis_qty}) must be between 0 and Qty ({shares_int})",
                )
        elif prior is not None and prior.venue_extensions.get("disclosed_quantity"):
            dis_qty = min(shares_int, int(prior.venue_extensions["disclosed_quantity"]))
        else:
            dis_qty = min(shares_int, _extract_disclosed_qty_int(remote_row))

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    exch_order_id=exch_oid,
                    quantity=shares_int,
                    price=eff_price if eff_price is not None else Decimal("0"),
                    stop_loss_price=sl_px,
                    disclosed_quantity=dis_qty,
                    symbol=canon_sym,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "5P_INVALID_INPUT", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        body = extract_body_mapping(payload)
        broker_oid = _clean_oid(body.get("BrokerOrderID", body.get("BrokerOrderId"))) or (
            str(prior.venue_extensions.get("broker_order_id"))
            if prior is not None and prior.venue_extensions.get("broker_order_id")
            else None
        )
        remote_oid = _clean_oid(body.get("RemoteOrderID")) or self.lookup_remote_order_id(
            request.order_id or request.client_order_id, account_id=native_id.account_id
        )
        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(
                exch_oid,
                broker_order_id=broker_oid,
                remote_order_id=remote_oid,
                account_id=native_id.account_id,
            )
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(
                exch_oid, broker_order_id=broker_oid, remote_order_id=remote_oid
            )
        )
        eff_filled_out = (
            prior.filled_quantity
            if prior is not None
            else (filled_shares / lot_size if q_unit == "lots" else filled_shares)
        )
        next_status = (
            OrderLifecycleStatus.PARTIALLY_FILLED
            if filled_shares > Decimal("0") and Decimal(shares_int) > filled_shares
            else (
                OrderLifecycleStatus.FILLED
                if filled_shares > Decimal("0") and Decimal(shares_int) == filled_shares
                else OrderLifecycleStatus.OPEN
            )
        )
        snap = project_5paisa_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=exch_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=eff_otype,
            fallback_qty=eff_qty,
            fallback_quantity_unit=q_unit,
            fallback_price=eff_price,
            fallback_stop_loss_price=sl_px if sl_px > Decimal("0") else None,
            fallback_disclosed_qty=dis_qty if dis_qty > 0 else None,
            fallback_filled_qty=eff_filled_out,
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=next_status,
        )
        self._record_tracked_order(
            primary_oid=exch_oid,
            exch_oid=exch_oid,
            broker_oid=broker_oid,
            remote_oid=remote_oid,
            coid_str=coid_out or native_id.client_order_id,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        prior = self.lookup_tracked_order(
            order_id=request.order_id,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        req_canon: str | None = None
        if request.symbol and request.symbol.strip():
            try:
                req_canon = self._codec.to_canonical_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "5P_INVALID_SYMBOL", exc)
            if prior is not None and req_canon != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Cancel symbol {req_canon!r} != tracked order symbol {prior.symbol!r}",
                )
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "ORDER_ALREADY_TERMINAL",
                f"Cannot cancel order in terminal status {prior.status.value}",
            )

        exch_oid, remote_row = self._resolve_exch_order_id_remote(
            symbol=req_canon or request.symbol,
            order_id=request.order_id,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        remote_sym = self._extract_remote_row_symbol(remote_row)
        if req_canon is not None and remote_sym is not None and req_canon != remote_sym:
            return self._reject(
                grant,
                native_id,
                "ORDER_SYMBOL_MISMATCH",
                f"Cancel symbol {req_canon!r} != remote order symbol {remote_sym!r}",
            )
        remote_status = self._extract_remote_row_status(remote_row)
        if remote_status is not None and remote_status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "ORDER_ALREADY_TERMINAL",
                f"Cannot cancel remote order in terminal status {remote_status.value}",
            )
        if exch_oid is None:
            return self._reject(
                grant,
                native_id,
                "5P_EXCH_ORDER_ID_UNAVAILABLE",
                "5paisa CancelOrderRequest requires a confirmed non-zero ExchOrderID",
            )

        sym_fb: str | None = prior.symbol if prior is not None else (req_canon or remote_sym)
        if sym_fb is None:
            return self._reject(
                grant,
                native_id,
                "5P_MISSING_SYMBOL",
                "CancelOrderRequest requires symbol when target order symbol is unknown",
            )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order(sym_fb, exch_oid)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "5P_INVALID_INPUT", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        body = extract_body_mapping(payload)
        broker_oid = _clean_oid(body.get("BrokerOrderID", body.get("BrokerOrderId"))) or (
            str(prior.venue_extensions.get("broker_order_id"))
            if prior is not None and prior.venue_extensions.get("broker_order_id")
            else None
        )
        remote_oid = _clean_oid(body.get("RemoteOrderID")) or self.lookup_remote_order_id(
            request.order_id or request.client_order_id, account_id=native_id.account_id
        )
        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(
                exch_oid,
                broker_order_id=broker_oid,
                remote_order_id=remote_oid,
                account_id=native_id.account_id,
            )
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(
                exch_oid, broker_order_id=broker_oid, remote_order_id=remote_oid
            )
        )
        snap = project_5paisa_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=exch_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=prior.quantity_unit if prior is not None else "shares",
            fallback_price=prior.price if prior is not None else None,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
        )
        self._record_tracked_order(
            primary_oid=exch_oid,
            exch_oid=exch_oid,
            broker_oid=broker_oid,
            remote_oid=remote_oid,
            coid_str=coid_out or native_id.client_order_id,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._classify_exception(dec_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=None,
        )


def create_5paisa_direct_write_provider(
    feed: FivePaisaRequestDataStock | None = None,
    *,
    route: str = "5PAISA___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> FivePaisaDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref`."""
    return FivePaisaDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
