"""Explicitly isolated local paper simulation mixin for `FivePaisaLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Active ONLY when `execution_backend == "local_paper"` (`environment == "paper"`).
- Official 5paisa Xstream provides NO public broker-hosted paper/UAT REST trading server. Every
  snapshot emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper simulation is NEVER conflated with real
  5paisa Xstream capabilities.
- Eliminates the legacy `gateway/adapter.py` defects (hardcoded `cash=315000.0`, `N:C:2885=440.0`,
  `N:C:1660=260.0`, and instant `"complete"`/`filled` `place_order`): resting `LIMIT` orders stay
  `OrderLifecycleStatus.OPEN` unless crossed by an explicitly seeded BBO (`seed_ticker`), short
  collateral is strictly conserved under double-entry accounting, and `STOP_LIMIT` / `STOP_MARKET`
  orders remain untriggered until `stop_price` is reached.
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
    to_decimal,
    validate_5paisa_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "MAX_PAPER_HISTORY",
    "FivePaisaPaperExecutionMixin",
]

MAX_PAPER_HISTORY = 10_000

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


def _is_stop_triggered(side: OrderSide, stop_px: Decimal, ticker: TickerSnapshot) -> bool:
    ref_px = ticker.last_price
    if ref_px is None:
        ref_px = ticker.ask_price if side == OrderSide.BUY else ticker.bid_price
    if ref_px is None or ref_px <= Decimal("0"):
        return False
    if side == OrderSide.BUY:
        return ref_px >= stop_px
    return ref_px <= stop_px


class FivePaisaPaperExecutionMixin:
    """Deterministic INR local paper ledger strictly isolated from `venue_live`."""

    descriptor: RouteDescriptor
    _lock: Any
    _initial_inr: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_short_margin_by_pos: dict[tuple[str, str], Decimal]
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

    def _prune_paper_history_locked(self) -> None:
        """Bound paper orders & fills to `MAX_PAPER_HISTORY` (evicting terminal orders first)."""
        while len(self._paper_orders) > MAX_PAPER_HISTORY:
            evict_oid = next(
                (
                    oid
                    for oid, snap in self._paper_orders.items()
                    if snap.status not in ACTIVE_PAPER_STATUSES
                ),
                None,
            )
            if evict_oid is None:
                break
            ev_snap = self._paper_orders.pop(evict_oid, None)
            if ev_snap is not None and ev_snap.client_order_id:
                coid_key = (ev_snap.account_id, ev_snap.client_order_id)
                if self._paper_order_id_by_coid.get(coid_key) == evict_oid:
                    self._paper_order_id_by_coid.pop(coid_key, None)
        if len(self._paper_fills) > MAX_PAPER_HISTORY:
            del self._paper_fills[: len(self._paper_fills) - MAX_PAPER_HISTORY]

    def _position_shares_and_avg_locked(
        self,
        account_id: str,
        canon_symbol: str,
        spec: InstrumentSpec,
    ) -> tuple[Decimal, Decimal]:
        """Return `(signed_shares, avg_entry_price_per_share)` for `(account_id, canon_symbol)`."""
        pos = self._paper_positions.get((account_id, canon_symbol))
        if pos is None or pos.quantity <= Decimal("0"):
            return Decimal("0"), Decimal("0")
        lot_dec = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
        abs_shares = (pos.quantity * lot_dec) if pos.quantity_unit == "lots" else pos.quantity
        signed_shares = -abs_shares if pos.position_side == "SHORT" else abs_shares
        return signed_shares, (pos.avg_entry_price or Decimal("0"))

    def _committed_active_shares_locked(
        self,
        account_id: str,
        canon_symbol: str,
        side: OrderSide,
        spec: InstrumentSpec,
        *,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        lot_dec = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
        total = Decimal("0")
        for oid, ord_snap in self._paper_orders.items():
            if oid == exclude_order_id:
                continue
            if (
                ord_snap.account_id != account_id
                or ord_snap.symbol != canon_symbol
                or ord_snap.side != side
                or ord_snap.status not in ACTIVE_PAPER_STATUSES
            ):
                continue
            rem = max(Decimal("0"), ord_snap.quantity - ord_snap.filled_quantity)
            total += (rem * lot_dec) if ord_snap.quantity_unit == "lots" else rem
        return total

    def _compute_required_order_margin_locked(
        self,
        *,
        account_id: str,
        canon_symbol: str,
        side: OrderSide,
        shares_dec: Decimal,
        reserve_px: Decimal,
        spec: InstrumentSpec,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        """Compute cash margin required from `bal['free']` under conserved double-entry rules."""
        signed_pos_shares, pos_avg_px = self._position_shares_and_avg_locked(
            account_id, canon_symbol, spec
        )
        pos_key = (account_id, canon_symbol)
        if side == OrderSide.BUY:
            existing_short = max(Decimal("0"), -signed_pos_shares)
            committed_buys = self._committed_active_shares_locked(
                account_id, canon_symbol, OrderSide.BUY, spec, exclude_order_id=exclude_order_id
            )
            avail_short_to_cover = max(Decimal("0"), existing_short - committed_buys)
            covering_shares = min(shares_dec, avail_short_to_cover)
            opening_long_shares = shares_dec - covering_shares

            extra_cover = Decimal("0")
            if covering_shares > Decimal("0") and existing_short > Decimal("0"):
                total_short_collat = self._paper_short_margin_by_pos.get(pos_key, Decimal("0"))
                pro_rata_collat = (total_short_collat * covering_shares / existing_short).quantize(
                    Decimal("0.01")
                )
                est_loss = (max(Decimal("0"), reserve_px - pos_avg_px) * covering_shares).quantize(
                    Decimal("0.01")
                )
                extra_cover = max(Decimal("0"), est_loss - pro_rata_collat)
            long_req = (reserve_px * opening_long_shares).quantize(Decimal("0.01"))
            return extra_cover + long_req

        # OrderSide.SELL: closing existing LONG shares locks 0; opening new SHORT locks 100%
        existing_long = max(Decimal("0"), signed_pos_shares)
        committed_sells = self._committed_active_shares_locked(
            account_id, canon_symbol, OrderSide.SELL, spec, exclude_order_id=exclude_order_id
        )
        avail_long_to_close = max(Decimal("0"), existing_long - committed_sells)
        closing_long_shares = min(shares_dec, avail_long_to_close)
        opening_short_shares = shares_dec - closing_long_shares
        return (reserve_px * opening_short_shares).quantize(Decimal("0.01"))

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

        # 1. Release any order-level reservation back into `bal["free"]` before settling the trade
        self._release_paper_order_lock_locked(order.order_id)

        pos_key = (order.account_id, order.symbol)
        signed_existing_shares, prev_avg = self._position_shares_and_avg_locked(
            order.account_id, order.symbol, spec
        )
        if prev_avg <= Decimal("0"):
            prev_avg = fill_price

        # 2. Conserved double-entry settlement across LONG close/open and SHORT cover/open
        if order.side == OrderSide.BUY:
            existing_short_shares = max(Decimal("0"), -signed_existing_shares)
            covered_short_shares = min(fill_shares, existing_short_shares)
            opened_long_shares = fill_shares - covered_short_shares

            if covered_short_shares > Decimal("0") and existing_short_shares > Decimal("0"):
                prev_collat = self._paper_short_margin_by_pos.get(pos_key, Decimal("0"))
                if covered_short_shares >= existing_short_shares:
                    released_collat = prev_collat
                    self._paper_short_margin_by_pos.pop(pos_key, None)
                else:
                    released_collat = (
                        prev_collat * covered_short_shares / existing_short_shares
                    ).quantize(Decimal("0.01"))
                    self._paper_short_margin_by_pos[pos_key] = max(
                        Decimal("0"), prev_collat - released_collat
                    )
                bal["locked"] = max(Decimal("0"), bal["locked"] - released_collat)
                realized_short_pnl = ((prev_avg - fill_price) * covered_short_shares).quantize(
                    Decimal("0.01")
                )
                bal["free"] += released_collat + realized_short_pnl

            if opened_long_shares > Decimal("0"):
                long_cost = (fill_price * opened_long_shares).quantize(Decimal("0.01"))
                bal["free"] -= long_cost
        else:
            existing_long_shares = max(Decimal("0"), signed_existing_shares)
            closed_long_shares = min(fill_shares, existing_long_shares)
            opened_short_shares = fill_shares - closed_long_shares

            if closed_long_shares > Decimal("0"):
                long_proceeds = (fill_price * closed_long_shares).quantize(Decimal("0.01"))
                bal["free"] += long_proceeds

            if opened_short_shares > Decimal("0"):
                target_short_collat = (fill_price * opened_short_shares).quantize(Decimal("0.01"))
                collat_locked = min(max(Decimal("0"), bal["free"]), target_short_collat)
                bal["free"] -= collat_locked
                bal["locked"] += collat_locked
                self._paper_short_margin_by_pos[pos_key] = (
                    self._paper_short_margin_by_pos.get(pos_key, Decimal("0")) + collat_locked
                )

        # 3. Position state transition
        existing_pos = self._paper_positions.get(pos_key)
        signed_existing = Decimal("0")
        if existing_pos is not None:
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
            self._paper_short_margin_by_pos.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        ext_out = dict(order.venue_extensions)
        if order.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET}:
            ext_out["stop_triggered"] = True
        ext_out["execution_backend"] = "local_paper"
        ext_out["simulated"] = True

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
            venue_extensions=ext_out,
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
        self._prune_paper_history_locked()
        return filled_order, fill_snap, pos_snap

    def _try_trigger_or_fill_order_locked(
        self,
        order: OrderSnapshot,
        ticker: TickerSnapshot,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot | None]:
        """Evaluate stop trigger and limit/market execution for a single active paper order."""
        ask_px = ticker.ask_price or ticker.last_price
        bid_px = ticker.bid_price or ticker.last_price
        rem_qty = max(Decimal("0"), order.quantity - order.filled_quantity)
        if rem_qty <= Decimal("0"):
            return order, None

        curr = order
        if curr.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET}:
            triggered = bool(curr.venue_extensions.get("stop_triggered", False))
            if not triggered:
                sl_px = to_decimal(curr.venue_extensions.get("stop_loss_price", 0), "0")
                if sl_px <= Decimal("0") or not _is_stop_triggered(curr.side, sl_px, ticker):
                    return curr, None
                new_ext = {**dict(curr.venue_extensions), "stop_triggered": True}
                curr = OrderSnapshot(
                    route=curr.route,
                    account_id=curr.account_id,
                    symbol=curr.symbol,
                    order_id=curr.order_id,
                    client_order_id=curr.client_order_id,
                    side=curr.side,
                    order_type=curr.order_type,
                    status=curr.status,
                    quantity=curr.quantity,
                    filled_quantity=curr.filled_quantity,
                    quantity_unit=curr.quantity_unit,
                    price=curr.price,
                    avg_fill_price=curr.avg_fill_price,
                    position_effect=curr.position_effect,
                    strategy_id=curr.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions=new_ext,
                )
                self._paper_orders[curr.order_id] = curr

            if curr.order_type == OrderType.STOP_MARKET:
                mkt_exec_px = ask_px if curr.side == OrderSide.BUY else bid_px
                if mkt_exec_px is not None and mkt_exec_px > Decimal("0"):
                    f_ord, f_fill, _ = self._apply_paper_fill_locked(
                        order=curr,
                        fill_price=mkt_exec_px,
                        fill_qty=rem_qty,
                        now_utc=now_utc,
                    )
                    return f_ord, f_fill
                return curr, None

        if curr.price is None:
            return curr, None
        if curr.side == OrderSide.BUY and ask_px is not None and curr.price >= ask_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=curr,
                fill_price=min(curr.price, ask_px),
                fill_qty=rem_qty,
                now_utc=now_utc,
            )
            return f_ord, f_fill
        if curr.side == OrderSide.SELL and bid_px is not None and curr.price <= bid_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=curr,
                fill_price=max(curr.price, bid_px),
                fill_qty=rem_qty,
                now_utc=now_utc,
            )
            return f_ord, f_fill
        return curr, None

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        now_utc = ticker.observed_at_utc
        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            updated_ord, fill_ev = self._try_trigger_or_fill_order_locked(order, ticker, now_utc)
            if fill_ev is not None:
                events.append((updated_ord.strategy_id, updated_ord))
                events.append((fill_ev.strategy_id, fill_ev))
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
            coid = (request.client_order_id or native_id.client_order_id).strip()
            explicit_roid = (
                str(ext.get("remote_order_id")).strip()
                if ext.get("remote_order_id") is not None
                else None
            )
            remote_oid = derive_5paisa_remote_order_id(coid, explicit_remote_order_id=explicit_roid)
            raw_ext_sl = (
                to_decimal(ext["stop_loss_price"], default=None)
                if ext.get("stop_loss_price") is not None
                else None
            )
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="5P_INVALID_ORDER_PARAM",
                error_message=str(exc),
            )

        cand_sl = request.stop_price if request.stop_price is not None else raw_ext_sl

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

        if request.order_type in {OrderType.MARKET, OrderType.STOP_MARKET} and (
            request.price is not None and request.price > Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="5P_INVALID_ORDER_PARAM",
                error_message=(
                    f"{request.order_type.value} order must not carry a positive limit price"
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

        stop_px = Decimal("0")
        if request.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET}:
            if cand_sl is None or not cand_sl.is_finite() or cand_sl <= Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_ORDER_PARAM",
                    error_message=(
                        f"{request.order_type.value} requires positive stop_price / stop_loss_price"
                    ),
                )
            if (cand_sl % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_STOP_TICK",
                    error_message=(
                        f"Stop price {cand_sl} not aligned to tick_size {spec.tick_size}"
                    ),
                )
            stop_px = cand_sl

        with self._lock:
            if coid:
                dup_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
                dup_ord = self._paper_orders.get(dup_oid or "")
                if dup_ord is not None and dup_ord.status in ACTIVE_PAPER_STATUSES:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="DUPLICATE_CLIENT_ORDER_ID",
                        error_message=(
                            f"Active paper order already exists for client_order_id={coid!r}"
                        ),
                    )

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

            if request.order_type == OrderType.MARKET:
                reserve_px = mkt_px
            elif request.order_type == OrderType.STOP_MARKET:
                seeded_tk = self._tickers.get(canon)
                if seeded_tk is not None and _is_stop_triggered(request.side, stop_px, seeded_tk):
                    live_side_px = (
                        (seeded_tk.ask_price or seeded_tk.last_price)
                        if request.side == OrderSide.BUY
                        else (seeded_tk.bid_price or seeded_tk.last_price)
                    )
                    reserve_px = max(stop_px, live_side_px or stop_px)
                else:
                    reserve_px = stop_px
            else:
                reserve_px = request.price

            required = Decimal("0")
            if reserve_px is not None and reserve_px > Decimal("0"):
                required = self._compute_required_order_margin_locked(
                    account_id=native_id.account_id,
                    canon_symbol=canon,
                    side=request.side,
                    shares_dec=shares_dec,
                    reserve_px=reserve_px,
                    spec=spec,
                )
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
            if required > Decimal("0"):
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            snap_ext: dict[str, Any] = {
                "exchange": "5PAISA",
                "execution_backend": "local_paper",
                "simulated": True,
                "exch_order_id": oid,
                "broker_order_id": boid,
                "remote_order_id": remote_oid,
            }
            if stop_px > Decimal("0"):
                snap_ext["stop_loss_price"] = str(stop_px)
                snap_ext["stop_triggered"] = False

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
                price=request.price if request.price and request.price > Decimal("0") else None,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=snap_ext,
            )
            self._paper_orders[oid] = snap
            if coid:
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
                if seeded_tk is not None:
                    snap, fill_ev = self._try_trigger_or_fill_order_locked(snap, seeded_tk, now_utc)
            self._prune_paper_history_locked()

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
        try:
            req_canon = self.canonical_symbol(request.symbol)
        except ContractError as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="5P_INVALID_SYMBOL",
                error_message=str(exc),
            )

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
            if req_canon != existing.symbol:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_SYMBOL_MISMATCH",
                    error_message=(
                        f"Amend symbol {req_canon!r} != paper order symbol {existing.symbol!r}"
                    ),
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

            if request.new_price is not None and existing.order_type in {
                OrderType.MARKET,
                OrderType.STOP_MARKET,
            }:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_ORDER_PARAM",
                    error_message=(
                        f"Cannot amend limit price on {existing.order_type.value} order"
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

            new_ext = dict(existing.venue_extensions)
            stop_px = to_decimal(new_ext.get("stop_loss_price", 0), "0")
            if request.venue_extensions.get("new_stop_loss_price") is not None:
                try:
                    cand_new_sl = to_decimal(
                        request.venue_extensions["new_stop_loss_price"], default=None
                    )
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="5P_INVALID_ORDER_PARAM",
                        error_message=str(exc),
                    )
                if cand_new_sl <= Decimal("0") or (cand_new_sl % spec.tick_size) != Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="5P_INVALID_STOP_TICK",
                        error_message=(
                            f"Amended stop price {cand_new_sl} invalid for tick {spec.tick_size}"
                        ),
                    )
                stop_px = cand_new_sl
                new_ext["stop_loss_price"] = str(stop_px)

            rem_shares = max(Decimal("0"), shares_dec - filled_shares)
            reserve_px = (
                stop_px
                if existing.order_type == OrderType.STOP_MARKET
                else (new_px if new_px is not None else Decimal("0"))
            )
            if reserve_px > Decimal("0") and rem_shares > Decimal("0"):
                bal = self._ensure_paper_account_locked(existing.account_id)
                old_entry = self._paper_locked_by_oid.get(existing.order_id)
                old_locked = old_entry[1] if old_entry is not None else Decimal("0")
                required = self._compute_required_order_margin_locked(
                    account_id=existing.account_id,
                    canon_symbol=existing.symbol,
                    side=existing.side,
                    shares_dec=rem_shares,
                    reserve_px=reserve_px,
                    spec=spec,
                    exclude_order_id=existing.order_id,
                )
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
                if required > Decimal("0"):
                    self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)
                else:
                    self._paper_locked_by_oid.pop(existing.order_id, None)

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
                venue_extensions=new_ext,
            )
            self._paper_orders[amended.order_id] = amended

            seeded_tk = self._tickers.get(amended.symbol)
            if seeded_tk is not None:
                amended, fill_ev = self._try_trigger_or_fill_order_locked(
                    amended, seeded_tk, now_utc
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
        req_canon: str | None = None
        if request.symbol and request.symbol.strip():
            try:
                req_canon = self.canonical_symbol(request.symbol)
            except ContractError as exc:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="5P_INVALID_SYMBOL",
                    error_message=str(exc),
                )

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
            if req_canon is not None and req_canon != existing.symbol:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="ORDER_SYMBOL_MISMATCH",
                    error_message=(
                        f"Cancel symbol {req_canon!r} != paper order symbol {existing.symbol!r}"
                    ),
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
            self._prune_paper_history_locked()
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
