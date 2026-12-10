"""Explicitly isolated local paper simulation mixin for `FivePaisaLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Active ONLY when `execution_backend == "local_paper"` (`environment == "paper"`).
- Official 5paisa Xstream provides NO public broker-hosted paper/UAT REST trading server. Every
  snapshot emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper simulation is NEVER conflated with real
  5paisa Xstream capabilities.
- Eliminates the legacy `gateway/adapter.py` defects (hardcoded `cash=315000.0`, `N:C:2885=440.0`,
  `N:C:1660=260.0`, and instant `"complete"`/`filled` `place_order`): resting `LIMIT` orders stay
  `OrderLifecycleStatus.OPEN` unless crossed by an explicitly seeded BBO (`seed_ticker`).
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import ContractError, UnsupportedQuantityConversionError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_5paisa.normalization import (
    ALLOWED_5PAISA_QUANTITY_UNITS,
    derive_5paisa_remote_order_id,
    resolve_order_quantity_shares,
    validate_5paisa_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "FivePaisaPaperExecutionMixin",
]

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

DEFAULT_PAPER_REF_PRICES_INR: dict[str, str] = {
    "N:C:2885": "2950.00",
    "N:C:1660": "485.00",
    "N:C:3045": "568.25",
    "N:C:1594": "1845.00",
    "N:C:11536": "3980.00",
    "B:C:500875": "485.00",
    "B:C:500325": "2950.00",
    "N:D:43899": "48250.00",
}


def _resolve_paper_shares_decimal(
    quantity: Decimal,
    quantity_unit: QuantityUnit,
    spec: InstrumentSpec,
) -> Decimal:
    """Resolve paper order quantity to share/unit count (`lots` * `spec.lot_size`) and validate."""
    if quantity_unit not in ALLOWED_5PAISA_QUANTITY_UNITS:
        raise UnsupportedQuantityConversionError(
            f"[5PAISA___STK] Unsupported quantity_unit={quantity_unit!r}"
        )
    if not quantity.is_finite() or quantity <= Decimal("0"):
        raise ContractError(f"[5PAISA] Order quantity must be > 0, got {quantity!r}")
    lot_dec = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
    shares_dec = (quantity * lot_dec) if quantity_unit == "lots" else quantity
    if shares_dec != shares_dec.to_integral_value():
        raise ContractError(
            f"[5PAISA] Resolved share quantity must be an integer, got {shares_dec}"
        )
    shares_int = int(shares_dec)
    lot_int = max(1, int(lot_dec))
    if shares_int <= 0 or (shares_int % lot_int) != 0:
        raise ContractError(
            f"[5PAISA] Share quantity {shares_int} is not a positive multiple of lot_size {lot_int}"
        )
    return Decimal(shares_int)


class FivePaisaPaperExecutionMixin:
    """Deterministic INR local paper ledger strictly isolated from `venue_live`."""

    descriptor: RouteDescriptor
    _lock: Any
    _initial_inr: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        if account_id not in self._paper_balances:
            self._paper_balances[account_id] = {
                "free": self._initial_inr,
                "locked": Decimal("0"),
            }
        return self._paper_balances[account_id]

    def _release_paper_order_lock_locked(self, order_id: str) -> None:
        locked_entry = self._paper_locked_by_oid.pop(order_id, None)
        if locked_entry is None:
            return
        acct_id, locked_amt = locked_entry
        bal = self._ensure_paper_account_locked(acct_id)
        release = min(bal["locked"], locked_amt)
        bal["locked"] -= release
        bal["free"] += release

    def _resolve_paper_market_price_locked(
        self,
        canon_symbol: str,
        side: OrderSide,
    ) -> Decimal | None:
        seeded_tk = self._tickers.get(canon_symbol)
        if seeded_tk is not None:
            px = (
                (seeded_tk.ask_price or seeded_tk.last_price)
                if side == OrderSide.BUY
                else (seeded_tk.bid_price or seeded_tk.last_price)
            )
            if px is not None and px > Decimal("0"):
                return px
        ref_str = DEFAULT_PAPER_REF_PRICES_INR.get(canon_symbol)
        if ref_str is not None:
            return Decimal(ref_str)
        return None

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        bal = self._ensure_paper_account_locked(order.account_id)
        spec = self.get_instrument_spec(order.symbol)
        lot_dec = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
        fill_shares = (fill_qty * lot_dec) if order.quantity_unit == "lots" else fill_qty
        notional = (fill_price * fill_shares).quantize(Decimal("0.01"))

        if order.side == OrderSide.BUY:
            locked_entry = self._paper_locked_by_oid.pop(order.order_id, None)
            if locked_entry is not None:
                _acct, reserved = locked_entry
                bal["locked"] = max(Decimal("0"), bal["locked"] - reserved)
                refund = reserved - notional
                bal["free"] += refund
            else:
                bal["free"] -= notional
        else:
            self._release_paper_order_lock_locked(order.order_id)
            bal["free"] += notional

        pos_key = (order.account_id, order.symbol)
        existing_pos = self._paper_positions.get(pos_key)
        signed_existing = Decimal("0")
        prev_avg = fill_price
        if existing_pos is not None:
            prev_avg = existing_pos.avg_entry_price or fill_price
            existing_qty = existing_pos.quantity
            if existing_pos.quantity_unit != order.quantity_unit:
                existing_shares = (
                    existing_qty * lot_dec if existing_pos.quantity_unit == "lots" else existing_qty
                )
                existing_qty = (
                    (existing_shares / lot_dec)
                    if order.quantity_unit == "lots"
                    else existing_shares
                )
            signed_existing = (
                existing_qty if existing_pos.position_side != "SHORT" else -existing_qty
            )
        delta = fill_qty if order.side == OrderSide.BUY else -fill_qty
        new_signed = signed_existing + delta

        new_side: Literal["LONG", "SHORT", "NET"]
        if new_signed == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
        elif (signed_existing >= Decimal("0") and delta > Decimal("0")) or (
            signed_existing <= Decimal("0") and delta < Decimal("0")
        ):
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing) + abs(delta)
            new_avg = ((abs(signed_existing) * prev_avg) + (abs(delta) * fill_price)) / total_abs
        else:
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            new_avg = prev_avg if (signed_existing * new_signed) > Decimal("0") else fill_price

        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,
            quantity=abs(new_signed),
            quantity_unit=order.quantity_unit,
            avg_entry_price=new_avg if new_signed != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=Decimal("0"),
            strategy_id=order.strategy_id,
            observed_at_utc=now_utc,
            venue_extensions={
                "exchange": "5PAISA",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        if new_signed == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=OrderLifecycleStatus.FILLED,
            quantity=order.quantity,
            filled_quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=fill_price,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[filled_order.order_id] = filled_order

        fill_snap = FillSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=f"PAPER-5PTRD-{self._paper_seq:08d}",
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=fill_price,
            quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency="INR",
            strategy_id=order.strategy_id,
            occurred_at_utc=now_utc,
            venue_extensions={
                "exchange": "5PAISA",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_fills.append(fill_snap)
        return filled_order, fill_snap, pos_snap

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        now_utc = ticker.observed_at_utc
        ask_px = ticker.ask_price or ticker.last_price
        bid_px = ticker.bid_price or ticker.last_price
        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            if order.price is None:
                continue
            if order.side == OrderSide.BUY and ask_px is not None and order.price >= ask_px:
                f_ord, f_fill, _pos = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=min(order.price, ask_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.append((f_ord.strategy_id, f_ord))
                events.append((f_fill.strategy_id, f_fill))
            elif order.side == OrderSide.SELL and bid_px is not None and order.price <= bid_px:
                f_ord, f_fill, _pos = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=max(order.price, bid_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.append((f_ord.strategy_id, f_ord))
                events.append((f_fill.strategy_id, f_fill))
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message="5paisa Xstream does not support post_only orders",
            )

        try:
            validate_5paisa_quantity_unit(self.descriptor.route_key, request)
            canon = self.canonical_symbol(request.symbol)
            spec = self.get_instrument_spec(canon)
            shares_int = resolve_order_quantity_shares(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            explicit_roid = (
                str(ext.get("remote_order_id")).strip()
                if ext.get("remote_order_id") is not None
                else None
            )
            remote_oid = derive_5paisa_remote_order_id(coid, explicit_remote_order_id=explicit_roid)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="5P_INVALID_ORDER_PARAM",
                error_message=str(exc),
            )

        if request.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT} and (
            request.price is None or not request.price.is_finite() or request.price <= Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="5P_INVALID_ORDER_PARAM",
                error_message=(
                    f"Positive finite limit price is required for {request.order_type.value} orders"
                ),
            )

        if request.price is not None:
            if not request.price.is_finite() or request.price < Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_ORDER_PARAM",
                    error_message=f"Invalid negative/non-finite price {request.price!r}",
                )
            if request.price > Decimal("0") and (request.price % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_PRICE_TICK",
                    error_message=(
                        f"Price {request.price} not aligned to tick_size {spec.tick_size}"
                    ),
                )

        with self._lock:
            now_utc = datetime.now(UTC)
            bal = self._ensure_paper_account_locked(native_id.account_id)
            eff_qty = Decimal(shares_int) if request.quantity_unit != "lots" else request.quantity
            shares_dec = Decimal(shares_int)

            mkt_px: Decimal | None = None
            if request.order_type == OrderType.MARKET:
                mkt_px = self._resolve_paper_market_price_locked(canon, request.side)
                if mkt_px is None:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="5P_NO_MARKET_PRICE",
                        error_message=(
                            f"Seed a ticker via seed_ticker() before MARKET order for {canon}"
                        ),
                    )

            reserve_px = mkt_px if request.order_type == OrderType.MARKET else request.price
            required: Decimal | None = None
            if request.side == OrderSide.BUY and reserve_px is not None:
                required = (reserve_px * shares_dec).quantize(Decimal("0.01"))
                if bal["free"] < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INSUFFICIENT_MARGIN",
                        error_message=(
                            f"Insufficient paper INR margin: free={bal['free']} < {required}"
                        ),
                    )

            self._paper_seq += 1
            oid = f"PAPER-5P-{self._paper_seq:08d}"
            boid = f"880{self._paper_seq:05d}"
            if required is not None:
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            snap = OrderSnapshot(
                route=self.descriptor.route_key,
                account_id=native_id.account_id,
                symbol=canon,
                order_id=oid,
                client_order_id=coid,
                side=request.side,
                order_type=request.order_type,
                status=OrderLifecycleStatus.OPEN,
                quantity=eff_qty,
                filled_quantity=Decimal("0"),
                quantity_unit=request.quantity_unit,
                price=request.price,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions={
                    "exchange": "5PAISA",
                    "execution_backend": "local_paper",
                    "simulated": True,
                    "exch_order_id": oid,
                    "broker_order_id": boid,
                    "remote_order_id": remote_oid,
                },
            )
            self._paper_orders[oid] = snap
            self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            fill_ev: FillSnapshot | None = None
            if request.order_type == OrderType.MARKET and mkt_px is not None:
                snap, fill_ev, _ = self._apply_paper_fill_locked(
                    order=snap,
                    fill_price=mkt_px,
                    fill_qty=eff_qty,
                    now_utc=now_utc,
                )
            else:
                seeded_tk = self._tickers.get(canon)
                if seeded_tk is not None and request.price is not None:
                    ask_px = seeded_tk.ask_price or seeded_tk.last_price
                    bid_px = seeded_tk.bid_price or seeded_tk.last_price
                    if (
                        request.side == OrderSide.BUY
                        and ask_px is not None
                        and request.price >= ask_px
                    ):
                        snap, fill_ev, _ = self._apply_paper_fill_locked(
                            order=snap,
                            fill_price=min(request.price, ask_px),
                            fill_qty=eff_qty,
                            now_utc=now_utc,
                        )
                    elif (
                        request.side == OrderSide.SELL
                        and bid_px is not None
                        and request.price <= bid_px
                    ):
                        snap, fill_ev, _ = self._apply_paper_fill_locked(
                            order=snap,
                            fill_price=max(request.price, bid_px),
                            fill_qty=eff_qty,
                            now_utc=now_utc,
                        )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=snap,
        )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        fill_ev: FillSnapshot | None = None
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_ORDER_NOT_FOUND",
                    error_message="Target paper order not found for ModifyOrderRequest",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_ORDER_TERMINAL",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )

            eff_unit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else existing.quantity_unit
            )
            new_px = request.new_price if request.new_price is not None else existing.price
            new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            spec = self.get_instrument_spec(existing.symbol)

            try:
                shares_dec = _resolve_paper_shares_decimal(new_qty, eff_unit, spec)
            except (UnsupportedQuantityConversionError, ContractError) as exc:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_ORDER_PARAM",
                    error_message=str(exc),
                )

            lot_dec = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
            filled_shares = (
                existing.filled_quantity * lot_dec
                if existing.quantity_unit == "lots"
                else existing.filled_quantity
            )
            if shares_dec < filled_shares:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_ORDER_PARAM",
                    error_message=(
                        f"Amended shares {shares_dec} cannot be below filled shares {filled_shares}"
                    ),
                )

            if new_px is not None:
                if not new_px.is_finite() or new_px <= Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="5P_INVALID_ORDER_PARAM",
                        error_message=(
                            f"Amended limit price must be > 0 and finite, got {new_px!r}"
                        ),
                    )
                if (new_px % spec.tick_size) != Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="5P_INVALID_PRICE_TICK",
                        error_message=(
                            f"Amended price {new_px} not aligned to tick_size {spec.tick_size}"
                        ),
                    )

            if existing.side == OrderSide.BUY and new_px is not None:
                bal = self._ensure_paper_account_locked(existing.account_id)
                old_entry = self._paper_locked_by_oid.get(existing.order_id)
                old_locked = old_entry[1] if old_entry is not None else Decimal("0")
                required = (new_px * shares_dec).quantize(Decimal("0.01"))
                if (bal["free"] + old_locked) < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="INSUFFICIENT_MARGIN",
                        error_message="Insufficient paper INR margin for amended order",
                    )
                delta = required - old_locked
                bal["free"] -= delta
                bal["locked"] += delta
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)

            now_utc = datetime.now(UTC)
            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=existing.status,
                quantity=new_qty,
                filled_quantity=existing.filled_quantity,
                quantity_unit=eff_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[amended.order_id] = amended

            seeded_tk = self._tickers.get(amended.symbol)
            if seeded_tk is not None and new_px is not None:
                ask_px = seeded_tk.ask_price or seeded_tk.last_price
                bid_px = seeded_tk.bid_price or seeded_tk.last_price
                rem_qty = max(Decimal("0"), new_qty - existing.filled_quantity)
                if rem_qty > Decimal("0"):
                    if amended.side == OrderSide.BUY and ask_px is not None and new_px >= ask_px:
                        amended, fill_ev, _ = self._apply_paper_fill_locked(
                            order=amended,
                            fill_price=min(new_px, ask_px),
                            fill_qty=rem_qty,
                            now_utc=now_utc,
                        )
                    elif amended.side == OrderSide.SELL and bid_px is not None and new_px <= bid_px:
                        amended, fill_ev, _ = self._apply_paper_fill_locked(
                            order=amended,
                            fill_price=max(new_px, bid_px),
                            fill_qty=rem_qty,
                            now_utc=now_utc,
                        )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=amended,
        )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or (
                self._paper_order_id_by_coid.get(
                    (native_id.account_id, request.client_order_id or "")
                )
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_ORDER_NOT_FOUND",
                    error_message="Target paper order not found for CancelOrderRequest",
                )
            if existing.status == OrderLifecycleStatus.CANCELED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_ORDER_ALREADY_CANCELED",
                    error_message="Order is already cancelled",
                )
            if existing.status == OrderLifecycleStatus.FILLED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_ORDER_ALREADY_FILLED",
                    error_message="Order is already fully executed",
                )

            self._release_paper_order_lock_locked(existing.order_id)
            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[canceled.order_id] = canceled
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
