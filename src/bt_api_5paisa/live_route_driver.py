"""5paisa Xstream route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Strict environment & execution-backend separation (eliminating legacy fake/live conflation):
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets official 5paisa Xstream Production (`https://openapi.5paisa.com`).
   - Requires explicit `options['allow_production_write'] = 'true'` when `write_enabled=True`
     over a non-mock network transport.
   - Strictly refuses `execution_backend='local_paper'` or `'venue_mock'`.
2. `environment='paper'` (`execution_backend='local_paper'` default, or `'venue_mock'`):
   - Official 5paisa Xstream provides NO public broker-hosted UAT/paper REST trading server.
   - `'local_paper'` uses the isolated deterministic INR ledger (`_paper_mixin.py`, marked
     `simulated=True`, resting `LIMIT` orders stay `OPEN` until crossed).
   - `'venue_mock'` (selected automatically when a mock-transport `FivePaisaRequestDataStock` feed
     is injected in `paper` mode) exercises the 100% real 5paisa WCF/V2 wire, container, and
     single-attempt writer path against local mock URLs (`https://mock.5paisa.local`) while
     strictly forbidding live hosts.
"""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)

from bt_api_5paisa._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES_INR,
    FivePaisaPaperExecutionMixin,
)
from bt_api_5paisa.containers import (
    FivePaisaOrderBookData,
    FivePaisaTickerData,
    extract_margin_v4_metrics,
    project_5paisa_bar_snapshots,
)
from bt_api_5paisa.containers._helpers import extract_body_mapping
from bt_api_5paisa.direct_write_provider import (
    FivePaisaDirectWriteProvider,
    project_5paisa_order_snapshot,
)
from bt_api_5paisa.endpoints import FivePaisaEnvironment, parse_5paisa_environment
from bt_api_5paisa.errors import (
    classify_5paisa_error,
    is_5paisa_empty_cut_payload,
    is_5paisa_payload_success,
    redact_5paisa_sensitive_data,
)
from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock
from bt_api_5paisa.instrument_rules import project_5paisa_instrument_rules
from bt_api_5paisa.normalization import (
    derive_5paisa_remote_order_id,
    fill_cursor_sort_key,
    is_fill_after_cursor,
    parse_5paisa_fills_cursor,
    parse_5paisa_timestamp_utc,
    resolve_5paisa_candle_interval,
    to_decimal,
)
from bt_api_5paisa.symbol_codec import (
    FivePaisaSymbolCodec,
    build_default_5paisa_specs,
    parse_5paisa_symbol,
)

__all__ = [
    "FivePaisaLiveRouteDriver",
    "create_5paisa_live_route_driver",
    "create_fivepaisa_live_route_driver",
]

_K = TypeVar("_K")
_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512


class FivePaisaLiveRouteDriver(FivePaisaPaperExecutionMixin):
    """`5PAISA___STK` route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: FivePaisaRequestDataStock | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type != "STK":
            raise ContractError(f"[5PAISA] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "5paisa-default"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False
        self._codec = FivePaisaSymbolCodec("STK")
        self._owns_feed: bool = feed is None

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: FivePaisaEnvironment = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "paper")
            )
            self._environment = parse_5paisa_environment(env_str)

        if feed is not None and feed.environment != self._environment:
            raise ContractError(
                f"[5PAISA] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        if req_backend not in {"auto", "venue_live", "venue_mock", "local_paper"}:
            raise ContractError(
                f"[5PAISA] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', 'venue_mock', or 'local_paper'"
            )

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[5PAISA] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "venue_live"
        elif req_backend == "venue_mock":
            if self._environment == "live":
                raise ContractError(
                    "[5PAISA] execution_backend='venue_mock' is forbidden when environment='live'"
                )
            self._active_backend = "venue_mock"
        elif req_backend == "local_paper":
            if self._environment == "live":
                raise ContractError(
                    "[5PAISA] execution_backend='local_paper' is forbidden on environment='live'"
                )
            self._active_backend = "local_paper"
        else:
            if self._environment == "live":
                self._active_backend = "venue_live"
            elif feed is not None:
                self._active_backend = "venue_mock"
            else:
                self._active_backend = "local_paper"

        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend in {"venue_live", "venue_mock"}
            creds = (
                self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
                if is_remote
                else {}
            )
            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": "STK",
                "environment": self._environment,
                "allow_env_credentials": (self._active_backend == "venue_live"),
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            feed_kwargs.update(creds)
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = FivePaisaRequestDataStock(q, **feed_kwargs)

        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            if self._owns_feed:
                self._feed.disconnect()
            raise ContractError(
                "[5PAISA] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: dict[str, InstrumentSpec] = build_default_5paisa_specs("STK")
        self._specs_fetched_at: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "300"), "300"))
        )
        self._direct_writer = FivePaisaDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: OrderedDict[tuple[str, str], tuple[BarSnapshot, ...]] = OrderedDict()
        self._subscribed: set[str] = set()

        # Isolated local paper ledger state
        self._initial_inr: Decimal = to_decimal(
            self._options.get("initial_equity_inr", "1000000"), "1000000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_short_margin_by_pos: dict[tuple[str, str], Decimal] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend in {"venue_live", "venue_mock"}

    @property
    def environment(self) -> FivePaisaEnvironment:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] FivePaisaLiveRouteDriver is already closed"
                )

    def _require_remote_credentials(self, method_name: str) -> None:
        if not self._feed.has_credentials():
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing or expired 5paisa AccessToken "
                f"(daily 23:59 IST expiry) for {method_name}"
            )

    def _row_belongs_to_active_client(self, row: Mapping[str, Any]) -> bool:
        """Verify row `ClientCode` / `OrderRequesterCode` matches authenticated `client_code`."""
        expected_cc = self._feed.client_code
        if not expected_cc:
            return True
        raw_cc = row.get("ClientCode") or row.get("OrderRequesterCode")
        if raw_cc is None:
            return True
        row_cc = str(raw_cc).strip().upper()
        if not row_cc:
            return True
        return row_cc == expected_cc

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            safe = redact_5paisa_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(
        self,
        resp: Any,
        *,
        reason: str,
        allow_empty_cut: bool = False,
    ) -> Mapping[str, Any]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_mapping")
        if not is_5paisa_payload_success(payload, allow_empty_cut=allow_empty_cut):
            classified = classify_5paisa_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] 5paisa auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "5P_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[_K, _T],
        key: _K,
        value: _T,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_SNAPSHOT_CACHE:
            cache.popitem(last=False)

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        self._ensure_open()
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self.canonical_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(book.symbol)
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=book.bids,
            asks=book.asks,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        resolve_5paisa_candle_interval(timeframe)
        bar_key = (canon, timeframe.strip().lower())
        with self._lock:
            self._cache_put_locked(self._bars, bar_key, tuple(bars))

    def seed_balances(self, balances: Sequence[BalanceSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            for b in balances:
                if b.currency.upper() == "INR":
                    acct = b.account_id or self._account_id
                    self._paper_balances[acct] = {
                        "free": b.available,
                        "locked": b.locked,
                    }

    def seed_positions(self, positions: Sequence[PositionSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            self._paper_positions.clear()
            self._paper_short_margin_by_pos.clear()
            for p in positions:
                acct = p.account_id or self._account_id
                canon = self.canonical_symbol(p.symbol)
                self._paper_positions[(acct, canon)] = PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=acct,
                    symbol=canon,
                    position_side=p.position_side,
                    quantity=p.quantity,
                    quantity_unit=p.quantity_unit,
                    avg_entry_price=p.avg_entry_price,
                    mark_price=p.mark_price,
                    unrealized_pnl=p.unrealized_pnl,
                    strategy_id=p.strategy_id,
                    observed_at_utc=p.observed_at_utc,
                    venue_extensions=dict(p.venue_extensions),
                )

    def load_scrip_master_specs(self, rows_or_csv: Any) -> int:
        """Ingest `ScripMaster` CSV or row dicts into instrument spec cache."""
        self._ensure_open()
        projected = project_5paisa_instrument_rules(rows_or_csv, market_type="STK")
        now_mono = time.monotonic()
        with self._lock:
            for sp in projected:
                canon = sp.instrument_id.canonical_symbol
                self._specs[canon] = sp
                self._specs_fetched_at[canon] = now_mono
                if sp.instrument_id.base_ccy:
                    self._feed.register_scrip_data(canon, sp.instrument_id.base_ccy)
        return len(projected)

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 members)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[5PAISA___STK] Official 5paisa Xstream provides no bulk cancel_all endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError("[5PAISA___STK] place_order requires OrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError("[5PAISA___STK] amend_order requires AmendOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError("[5PAISA___STK] cancel_order requires CancelOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        parsed = parse_5paisa_symbol(symbol)
        canon = parsed.canonical

        if self.is_remote_backend:
            now_mono = time.monotonic()
            with self._lock:
                fetched_at = self._specs_fetched_at.get(canon)
                fresh = (
                    not force_refresh
                    and fetched_at is not None
                    and (now_mono - fetched_at) < self._specs_ttl_sec
                    and canon in self._specs
                )
            if not fresh and force_refresh:
                rows = self._call_remote_read(
                    "scrip_master_unavailable",
                    self._feed.fetch_public_scrip_master,
                )
                self.load_scrip_master_specs(rows)
            elif not fresh and canon not in self._specs:
                with contextlib.suppress(Exception):
                    rows = self._feed.fetch_public_scrip_master()
                    self.load_scrip_master_specs(rows)

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                return existing
            default_tick = Decimal("0.0025") if parsed.exch_type == "U" else Decimal("0.05")
            fallback = InstrumentSpec(
                instrument_id=self._codec.to_instrument_id(canon),
                native_quantity_unit="shares",
                tick_size=default_tick,
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
            self._specs[canon] = fallback
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_market_feed(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = FivePaisaTickerData(payload, canon, "STK", has_been_json_encoded=True)
            decs = container.extract_decimals_inr()
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, "ticker_empty")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            obs_ts = container.get_server_time()
            obs_utc = (
                datetime.fromtimestamp(obs_ts, tz=UTC) if obs_ts is not None else datetime.now(UTC)
            )
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=obs_utc,
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
            if seeded is not None:
                self._tickers.move_to_end(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"), "100.00")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=Decimal("10"),
            ask_size=Decimal("10"),
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 20) -> OrderBookSnapshot:
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[5PAISA] depth must be a positive integer, got {depth!r}")
        canon = self.canonical_symbol(symbol)
        # Official `V2/MarketDepth` & free `MarketDepthService` provide Level-5 depth
        # (20-level depth requires paid Ultra-Trader-Pack `wss://gateway.5paisa.com/ws`).
        bounded = min(depth, 5)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_market_depth(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = FivePaisaOrderBookData(payload, canon, "STK", has_been_json_encoded=True)
            bids, asks = ob.extract_decimal_levels()
            bids = bids[:bounded]
            asks = asks[:bounded]
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids,
                asks=asks,
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
            if seeded is not None:
                self._books.move_to_end(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[:bounded],
                asks=seeded.asks[:bounded],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or Decimal("10")),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or Decimal("10")),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[5PAISA] limit must be a positive integer, got {limit!r}")
        canon = self.canonical_symbol(symbol)
        resolve_5paisa_candle_interval(timeframe)
        bar_key = (canon, timeframe.strip().lower())

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars")
            resp = self._call_remote_read(
                "bars_unavailable",
                lambda: self._feed.get_historical_candles(canon, timeframe, count=limit),
            )
            payload = self._unwrap_remote_payload(resp, reason="bars_unavailable")
            bars = project_5paisa_bar_snapshots(
                payload,
                route=self.descriptor.route_key,
                symbol=canon,
                timeframe=timeframe,
            )
            sliced = bars[-min(limit, 2000) :]
            with self._lock:
                self._cache_put_locked(self._bars, bar_key, sliced)
            return sliced

        with self._lock:
            seeded = self._bars.get(bar_key)
            if seeded is not None:
                self._bars.move_to_end(bar_key)
        if seeded is not None:
            return seeded[-min(limit, 2000) :]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances")
            resp = self._call_remote_read("balances_unavailable", self._feed.get_margin)
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_margin_v4_metrics(payload)
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency="INR",
                    total=metrics["total_margin"],
                    available=metrics["available_margin"],
                    locked=metrics["used_margin"],
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "5PAISA",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "ledger_balance": str(metrics["ledger_balance"]),
                        "collateral": str(metrics["collateral"]),
                        "intraday_payin": str(metrics["intraday_payin"]),
                        "blocked_pending": str(metrics["blocked_pending"]),
                        "unrealized_pnl": str(metrics["unrealized_pnl"]),
                    },
                ),
            )

        with self._lock:
            bal = self._ensure_paper_account_locked(account_id)
            free = bal["free"]
            locked = bal["locked"]
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency="INR",
                total=free + locked,
                available=free,
                locked=locked,
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "5PAISA",
                    "environment": "paper",
                    "execution_backend": "local_paper",
                    "simulated": True,
                },
            ),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        inr = balances[0]
        unrl = to_decimal(inr.venue_extensions.get("unrealized_pnl"), "0")
        equity = inr.total + unrl
        ext: dict[str, Any] = {
            "exchange": "5PAISA",
            "environment": self._environment,
            "execution_backend": self._active_backend,
            "unrealized_pnl": str(unrl),
        }
        if self._active_backend == "local_paper":
            ext["simulated"] = True
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency="INR",
            equity=equity,
            available_margin=inr.available,
            used_margin=inr.locked,
            observed_at_utc=inr.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions")
            resp = self._call_remote_read("positions_unavailable", self._feed.get_positions)
            payload = self._unwrap_remote_payload(
                resp, reason="positions_unavailable", allow_empty_cut=True
            )
            if is_5paisa_empty_cut_payload(payload):
                return ()
            body = extract_body_mapping(payload)
            raw_rows = body.get("NetPositionDetail")
            if raw_rows is None:
                return ()
            if not isinstance(raw_rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "positions_malformed")

            now_utc = datetime.now(UTC)
            out: list[PositionSnapshot] = []
            for row in raw_rows:
                if not isinstance(row, Mapping) or not self._row_belongs_to_active_client(row):
                    continue
                exch = str(row.get("Exch") or "").strip().upper()
                exch_type = str(row.get("ExchType") or "").strip().upper()
                code_int = int(to_decimal(row.get("ScripCode", 0), "0"))
                if not exch or not exch_type or code_int <= 0:
                    continue
                try:
                    canon = self.canonical_symbol(f"{exch}:{exch_type}:{code_int}")
                except ContractError:
                    continue

                if row.get("NetQty") not in (None, ""):
                    net_qty = to_decimal(row.get("NetQty"), "0")
                else:
                    net_qty = to_decimal(row.get("BuyQty"), "0") - to_decimal(
                        row.get("SellQty"), "0"
                    )
                if net_qty == Decimal("0"):
                    continue

                side: Literal["LONG", "SHORT"] = "LONG" if net_qty > Decimal("0") else "SHORT"
                avg_dec = (
                    to_decimal(row.get("BuyAvgRate"), "0")
                    if net_qty > Decimal("0")
                    else to_decimal(row.get("SellAvgRate"), "0")
                )
                ltp_dec = to_decimal(row.get("LTP"), "0")
                mtom_dec = to_decimal(row.get("MTOM"), "0")
                booked_dec = to_decimal(row.get("BookedPL"), "0")
                order_for = str(row.get("OrderFor") or "I").strip().upper()
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,
                        quantity=abs(net_qty),
                        quantity_unit="shares",
                        avg_entry_price=avg_dec if avg_dec > Decimal("0") else None,
                        mark_price=ltp_dec if ltp_dec > Decimal("0") else None,
                        unrealized_pnl=mtom_dec,
                        observed_at_utc=now_utc,
                        venue_extensions={
                            "exchange": "5PAISA",
                            "fivepaisa_exch": exch,
                            "fivepaisa_exch_type": exch_type,
                            "scrip_name": str(row.get("ScripName") or ""),
                            "product_type": "DELIVERY" if order_for == "D" else "INTRADAY",
                            "realized_pnl": str(booked_dec),
                        },
                    )
                )
            return tuple(out)

        with self._lock:
            return tuple(p for p in self._paper_positions.values() if p.account_id == account_id)

    def fetch_holdings(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        """Fetch Demat holdings via `POST /VendorsAPI/Service1.svc/V3/Holding`."""
        self._ensure_open()
        if not self.is_remote_backend:
            return ()
        self._require_remote_credentials("fetch_holdings")
        resp = self._call_remote_read("holdings_unavailable", self._feed.get_holdings)
        payload = self._unwrap_remote_payload(
            resp, reason="holdings_unavailable", allow_empty_cut=True
        )
        if is_5paisa_empty_cut_payload(payload):
            return ()
        body = extract_body_mapping(payload)
        raw_rows = body.get("Data")
        if raw_rows is None:
            return ()
        if not isinstance(raw_rows, list):
            raise SnapshotUnavailableError(self.descriptor.route_key, "holdings_malformed")

        now_utc = datetime.now(UTC)
        out: list[PositionSnapshot] = []
        for row in raw_rows:
            if not isinstance(row, Mapping) or not self._row_belongs_to_active_client(row):
                continue
            qty = to_decimal(row.get("Quantity"), "0")
            if qty <= Decimal("0"):
                continue
            exch = str(row.get("Exch") or "N").strip().upper()
            exch_type = str(row.get("ExchType") or "C").strip().upper()
            nse_code = int(to_decimal(row.get("NseCode", 0), "0"))
            bse_code = int(to_decimal(row.get("BseCode", 0), "0"))
            if exch == "N" and nse_code > 0:
                code_int = nse_code
            elif bse_code > 0:
                exch = "B"
                code_int = bse_code
            else:
                code_int = nse_code
            if code_int <= 0:
                continue
            try:
                canon = self.canonical_symbol(f"{exch}:{exch_type}:{code_int}")
            except ContractError:
                continue
            avg_px = to_decimal(row.get("AvgRate"), "0")
            curr_px = to_decimal(row.get("CurrentPrice"), "0")
            pnl_dec = (
                (curr_px - avg_px) * qty
                if (avg_px > Decimal("0") and curr_px > Decimal("0"))
                else Decimal("0")
            )
            out.append(
                PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    position_side="LONG",
                    quantity=qty,
                    quantity_unit="shares",
                    avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                    mark_price=curr_px if curr_px > Decimal("0") else None,
                    unrealized_pnl=pnl_dec,
                    observed_at_utc=now_utc,
                    venue_extensions={
                        "exchange": "5PAISA",
                        "holding_type": "DEMAT_HOLDING",
                        "fivepaisa_exch": exch,
                        "fivepaisa_exch_type": exch_type,
                        "symbol": str(row.get("Symbol") or ""),
                        "full_name": str(row.get("FullName") or ""),
                        "dp_qty": str(to_decimal(row.get("DPQty"), "0")),
                        "pool_qty": str(to_decimal(row.get("PoolQty"), "0")),
                        "poa_signed": str(row.get("POASigned") or ""),
                    },
                )
            )
        return tuple(out)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders")
            resp = self._call_remote_read("open_orders_unavailable", self._feed.get_order_book)
            payload = self._unwrap_remote_payload(
                resp, reason="open_orders_unavailable", allow_empty_cut=True
            )
            if is_5paisa_empty_cut_payload(payload):
                return ()
            body = extract_body_mapping(payload)
            raw_rows = body.get("OrderBookDetail")
            if raw_rows is None:
                return ()
            if not isinstance(raw_rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "open_orders_malformed")

            active: list[OrderSnapshot] = []
            for row in raw_rows:
                if not isinstance(row, Mapping) or not self._row_belongs_to_active_client(row):
                    continue
                exch = str(row.get("Exch") or "N").strip().upper()
                exch_type = str(row.get("ExchType") or "C").strip().upper()
                code_int = int(to_decimal(row.get("ScripCode", 0), "0"))
                eoid = str(row.get("ExchOrderID") or "").strip()
                if eoid == "0":
                    eoid = ""
                boid = str(row.get("BrokerOrderId") or row.get("BrokerOrderID") or "").strip()
                if boid == "0":
                    boid = ""
                roid = str(row.get("RemoteOrderID") or "").strip() or None
                prim = eoid or boid or (roid or "")
                tracked = self._direct_writer.lookup_tracked_order(
                    order_id=prim or None,
                    client_order_id=roid,
                    account_id=account_id,
                )
                fb_sym: str | None = None
                if exch and exch_type and code_int > 0:
                    try:
                        fb_sym = self.canonical_symbol(f"{exch}:{exch_type}:{code_int}")
                    except ContractError:
                        fb_sym = None
                if fb_sym is None and tracked is not None:
                    fb_sym = tracked.symbol
                if fb_sym is None:
                    continue
                coid = self._direct_writer.lookup_client_order_id(
                    prim,
                    broker_order_id=boid or None,
                    remote_order_id=roid,
                    account_id=account_id,
                )
                strat = self._direct_writer.lookup_strategy_id(
                    prim, broker_order_id=boid or None, remote_order_id=roid
                )
                snap = project_5paisa_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=fb_sym,
                    fallback_order_id=prim,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                if prim:
                    self._direct_writer._record_tracked_order(
                        primary_oid=prim,
                        exch_oid=eoid or None,
                        broker_oid=boid or None,
                        remote_oid=roid,
                        coid_str=coid or "",
                        snap=snap,
                        strategy_id=strat,
                    )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_5paisa_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills")
            resp = self._call_remote_read("fills_unavailable", self._feed.get_trade_book)
            payload = self._unwrap_remote_payload(
                resp, reason="fills_unavailable", allow_empty_cut=True
            )
            if is_5paisa_empty_cut_payload(payload):
                return (), cursor
            body = extract_body_mapping(payload)
            raw_rows = body.get("TradeBookDetail")
            if raw_rows is None:
                return (), cursor
            if not isinstance(raw_rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "fills_malformed")

            matching: list[tuple[int, FillSnapshot]] = []
            for row in raw_rows:
                if not isinstance(row, Mapping) or not self._row_belongs_to_active_client(row):
                    continue
                exch = str(row.get("Exch") or "").strip().upper()
                exch_type = str(row.get("ExchType") or "").strip().upper()
                code_int = int(to_decimal(row.get("ScripCode", 0), "0"))
                if not exch or not exch_type or code_int <= 0:
                    continue
                try:
                    canon = self.canonical_symbol(f"{exch}:{exch_type}:{code_int}")
                except ContractError:
                    continue
                fid = str(row.get("ExchangeTradeID") or "").strip()
                oid = str(row.get("ExchOrderID") or "").strip()
                roid = str(row.get("RemoteOrderID") or "").strip() or None
                if not fid or not oid:
                    continue
                px = to_decimal(row.get("Rate"), "0")
                qty = to_decimal(row.get("Qty"), "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                ts_utc = parse_5paisa_timestamp_utc(
                    row.get("ExchangeTradeTime") or row.get("ExchOrderTime"),
                    default_utc=datetime(1970, 1, 1, tzinfo=UTC),
                )
                exec_ms = int(ts_utc.timestamp() * 1000)
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                side = (
                    OrderSide.SELL
                    if str(row.get("BuySell") or "").strip().upper() in {"S", "SELL"}
                    else OrderSide.BUY
                )
                coid = self._direct_writer.lookup_client_order_id(
                    oid, remote_order_id=roid, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid, remote_order_id=roid)
                delv_intra = str(row.get("DelvIntra") or "I").strip().upper()
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit="shares",
                    fee=Decimal("0"),
                    fee_currency="INR",
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "5PAISA",
                        "fivepaisa_exch": exch,
                        "fivepaisa_exch_type": exch_type,
                        "scrip_name": str(row.get("ScripName") or ""),
                        "product_type": "DELIVERY" if delv_intra == "D" else "INTRADAY",
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: fill_cursor_sort_key(it[0], it[1].fill_id))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: fill_cursor_sort_key(it[0], it[1].fill_id))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        parsed_sym = parse_5paisa_symbol(symbol)
        canon = parsed_sym.canonical
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order")
            prior = self._direct_writer.lookup_tracked_order(
                order_id=oid_clean, client_order_id=coid_clean, account_id=account_id
            )
            remote_oid = (
                self._direct_writer.lookup_remote_order_id(oid_clean, account_id=account_id)
                or (
                    self._direct_writer.lookup_remote_order_id(coid_clean, account_id=account_id)
                    if coid_clean
                    else None
                )
                or (derive_5paisa_remote_order_id(coid_clean) if coid_clean else None)
            )

            # 1. Query `V3/OrderStatus` when `RemoteOrderID` is known
            if remote_oid:
                resp = self._call_remote_read(
                    "order_status_unavailable",
                    lambda: self._feed.get_order_status(
                        [{"Exch": parsed_sym.exch, "RemoteOrderID": remote_oid}]
                    ),
                )
                payload = self._unwrap_remote_payload(
                    resp, reason="order_status_unavailable", allow_empty_cut=True
                )
                body = extract_body_mapping(payload)
                rows = body.get("OrdStatusResLst")
                if isinstance(rows, list):
                    for row0 in rows:
                        if not isinstance(row0, Mapping) or not self._row_belongs_to_active_client(
                            row0
                        ):
                            continue
                        eoid = str(row0.get("ExchOrderID") or "").strip()
                        if eoid == "0":
                            eoid = ""
                        eff_oid = eoid or (prior.order_id if prior is not None else remote_oid)
                        coid_out = (
                            coid_clean
                            or (prior.client_order_id if prior is not None else None)
                            or remote_oid
                        )
                        strat_out = prior.strategy_id if prior is not None else None
                        snap = project_5paisa_order_snapshot(
                            row0,
                            route=self.descriptor.route_key,
                            account_id=account_id,
                            codec=self._codec,
                            symbol_fallback=canon,
                            fallback_order_id=eff_oid,
                            client_order_id=coid_out,
                            strategy_id=strat_out,
                            fallback_side=prior.side if prior is not None else OrderSide.BUY,
                            fallback_order_type=prior.order_type if prior is not None else None,
                        )
                        if snap.symbol == canon:
                            self._direct_writer._record_tracked_order(
                                primary_oid=eff_oid,
                                exch_oid=eoid or None,
                                broker_oid=(
                                    str(prior.venue_extensions.get("broker_order_id"))
                                    if prior is not None
                                    and prior.venue_extensions.get("broker_order_id")
                                    else None
                                ),
                                remote_oid=remote_oid,
                                coid_str=coid_out,
                                snap=snap,
                                strategy_id=strat_out,
                            )
                            return snap

            # 2. Fallback: scan `V4/OrderBook` by `ExchOrderID`, `BrokerOrderId`, or `RemoteOrderID`
            book_resp = self._call_remote_read("order_book_unavailable", self._feed.get_order_book)
            book_payload = self._unwrap_remote_payload(
                book_resp, reason="order_book_unavailable", allow_empty_cut=True
            )
            book_body = extract_body_mapping(book_payload)
            rows = book_body.get("OrderBookDetail")
            if isinstance(rows, list):
                for row in rows:
                    if not isinstance(row, Mapping) or not self._row_belongs_to_active_client(row):
                        continue
                    r_eoid = str(row.get("ExchOrderID") or "").strip()
                    if r_eoid == "0":
                        r_eoid = ""
                    r_boid = str(row.get("BrokerOrderId") or row.get("BrokerOrderID") or "").strip()
                    r_roid = str(row.get("RemoteOrderID") or "").strip()
                    oid_match = oid_clean is not None and oid_clean in {r_eoid, r_boid, r_roid}
                    coid_match = bool(
                        (coid_clean and r_roid == coid_clean)
                        or (remote_oid and r_roid == remote_oid)
                    )
                    if oid_match or coid_match:
                        if r_boid == "0":
                            r_boid = ""
                        prim = r_eoid or r_boid or r_roid
                        coid_fb = (
                            coid_clean
                            or (prior.client_order_id if prior is not None else None)
                            or self._direct_writer.lookup_client_order_id(
                                prim,
                                broker_order_id=r_boid or None,
                                remote_order_id=r_roid or None,
                                account_id=account_id,
                            )
                        )
                        strat_fb = (
                            prior.strategy_id
                            if prior is not None
                            else self._direct_writer.lookup_strategy_id(
                                prim,
                                broker_order_id=r_boid or None,
                                remote_order_id=r_roid or None,
                            )
                        )
                        snap = project_5paisa_order_snapshot(
                            row,
                            route=self.descriptor.route_key,
                            account_id=account_id,
                            codec=self._codec,
                            symbol_fallback=canon,
                            fallback_order_id=prim,
                            client_order_id=coid_fb,
                            strategy_id=strat_fb,
                        )
                        if snap.symbol == canon:
                            if prim:
                                self._direct_writer._record_tracked_order(
                                    primary_oid=prim,
                                    exch_oid=r_eoid or None,
                                    broker_oid=r_boid or None,
                                    remote_oid=r_roid or None,
                                    coid_str=coid_fb or "",
                                    snap=snap,
                                    strategy_id=strat_fb,
                                )
                            return snap
            return None

        with self._lock:
            oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    def export_hot_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "rest_base_url": self._feed.get_environment_info()["rest_base_url"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            owns_feed = self._owns_feed
        if owns_feed:
            self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_5paisa_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
) -> FivePaisaLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `5PAISA___STK`."""
    return FivePaisaLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
    )


create_fivepaisa_live_route_driver = create_5paisa_live_route_driver
