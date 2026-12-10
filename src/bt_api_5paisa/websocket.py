"""Official 5paisa Xstream WebSocket streaming engines (`MarketStreamPort`).

Grounded in official 5paisa Xstream WebSocket documentation
(`https://xstream.5paisa.com/dev-docs/market-data-system/web-socket`) and `OpenApi-5p/py5paisa`:
- Subscription JSON framing (up to 3,000 scrips per WebSocket session):
  - `MarketFeedV3`: real-time quotes (`LastRate`, `BidRate`, `OffRate`, `TotalQty`, `TickDt`)
  - `MarketDepthService`: real-time Level-5 orderbook (`BbBuySellFlag` `66`=Bid, `83`=Ask)
  - `GetScripInfoForFuture`: futures Open Interest updates
  - `OrderTradeConfirmations`: private order & trade confirmations (`coalesceable=False`).
"""

from __future__ import annotations

import contextlib
import importlib
import json
import ssl
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote, urlsplit

from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope
from bt_api_base.contracts.errors import ContractError, WriteAdmissionDeniedError
from bt_api_base.contracts.models import OrderBookSnapshot, TickerSnapshot
from bt_api_base.contracts.ports import MarketStreamPort

from bt_api_5paisa.auth import extract_jwt_redirect_server, validate_no_control_chars
from bt_api_5paisa.containers import FivePaisaOrderBookData, FivePaisaTickerData
from bt_api_5paisa.direct_write_provider import project_5paisa_order_snapshot
from bt_api_5paisa.endpoints import resolve_5paisa_ws_base_url
from bt_api_5paisa.normalization import parse_5paisa_timestamp_utc
from bt_api_5paisa.symbol_codec import (
    FivePaisaParsedSymbol,
    FivePaisaSymbolCodec,
    parse_5paisa_symbol,
)

MAX_5PAISA_WS_SUBSCRIPTIONS = 3000

WS_METHOD_MARKET_FEED = "MarketFeedV3"
WS_METHOD_MARKET_DEPTH = "MarketDepthService"
WS_METHOD_FUTURE_OI = "GetScripInfoForFuture"
WS_METHOD_ORDER_TRADE = "OrderTradeConfirmations"

_CHANNEL_TO_METHOD: dict[str, str] = {
    "quote": WS_METHOD_MARKET_FEED,
    "ticker": WS_METHOD_MARKET_FEED,
    "marketfeed": WS_METHOD_MARKET_FEED,
    "marketfeedv3": WS_METHOD_MARKET_FEED,
    "depth": WS_METHOD_MARKET_DEPTH,
    "orderbook": WS_METHOD_MARKET_DEPTH,
    "marketdepth": WS_METHOD_MARKET_DEPTH,
    "marketdepthservice": WS_METHOD_MARKET_DEPTH,
    "oi": WS_METHOD_FUTURE_OI,
    "future_oi": WS_METHOD_FUTURE_OI,
    "getscripinfoforfuture": WS_METHOD_FUTURE_OI,
}

__all__ = [
    "FivePaisaMarketStream",
    "FivePaisaOrderStream",
    "MAX_5PAISA_WS_SUBSCRIPTIONS",
    "WS_METHOD_FUTURE_OI",
    "WS_METHOD_MARKET_DEPTH",
    "WS_METHOD_MARKET_FEED",
    "WS_METHOD_ORDER_TRADE",
    "build_5paisa_ws_connect_url",
    "build_5paisa_ws_subscription_frames",
    "parse_5paisa_ws_topic",
]


def _validate_wss_base_url(url: str) -> str:
    clean = str(url or "").strip()
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in clean):
        raise ContractError("[5PAISA] WebSocket URL contains illegal control characters")
    parts = urlsplit(clean)
    if (parts.scheme or "").lower() != "wss" or not parts.hostname:
        raise ContractError(f"[5PAISA] WebSocket URL must use TLS wss://, got {url!r}")
    return clean


def _build_tls_ssl_options() -> dict[str, Any]:
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return {
        "context": ctx,
        "cert_reqs": ssl.CERT_REQUIRED,
        "check_hostname": True,
    }


def build_5paisa_ws_connect_url(
    binding: CredentialBinding,
    *,
    base_ws_url: str | None = None,
) -> str:
    """Build authenticated 5paisa WS connect URL with `?Value1={access_token}|{client_code}`."""
    token = validate_no_control_chars(
        str(binding.extra_secrets.get("access_token") or "").strip(),
        field_name="access_token",
    )
    client_code = validate_no_control_chars(
        str(binding.public_metadata.get("client_code") or "").strip().upper(),
        field_name="client_code",
    )
    if not token or not client_code:
        raise WriteAdmissionDeniedError(
            "[5PAISA] WebSocket connection requires non-empty access_token and client_code"
        )
    redir = binding.public_metadata.get("redirect_server") or extract_jwt_redirect_server(token)
    resolved_base = _validate_wss_base_url(
        base_ws_url or resolve_5paisa_ws_base_url(environment="live", redirect_server=redir)
    )
    encoded_val = quote(f"{token}|{client_code}", safe="|._-")
    sep = "&" if "?" in resolved_base else "?"
    return f"{resolved_base}{sep}Value1={encoded_val}"


def parse_5paisa_ws_topic(topic: str) -> tuple[str, FivePaisaParsedSymbol]:
    """Parse a market stream topic into `(ws_method, FivePaisaParsedSymbol)`."""
    if not isinstance(topic, str) or any(ord(ch) < 32 or ord(ch) == 127 for ch in topic):
        raise ContractError(f"[5PAISA] Invalid WebSocket topic {topic!r}")
    clean = topic.strip()
    if not clean:
        raise ContractError("[5PAISA] WebSocket topic must not be empty")

    first, sep, rest = clean.partition(":")
    if sep and first.strip().lower() in _CHANNEL_TO_METHOD:
        method = _CHANNEL_TO_METHOD[first.strip().lower()]
        parsed_sym = parse_5paisa_symbol(rest)
    else:
        method = WS_METHOD_MARKET_FEED
        parsed_sym = parse_5paisa_symbol(clean)
    return method, parsed_sym


def build_5paisa_ws_subscription_frames(
    topics: Sequence[str],
    *,
    client_code: str,
    subscribe: bool = True,
) -> list[str]:
    """Group topics by `Method` and build official 5paisa WebSocket JSON subscription payloads."""
    cc = validate_no_control_chars(str(client_code or "").strip().upper(), field_name="ClientCode")
    op = "Subscribe" if subscribe else "Unsubscribe"
    grouped: dict[str, list[dict[str, Any]]] = {}
    seen: set[tuple[str, str]] = set()
    for topic in topics:
        method, sym = parse_5paisa_ws_topic(topic)
        key = (method, sym.canonical)
        if key in seen:
            continue
        seen.add(key)
        grouped.setdefault(method, []).append(
            {
                "Exch": sym.exch,
                "ExchType": sym.exch_type,
                "ScripCode": sym.scrip_code,
            }
        )

    frames: list[str] = []
    for method, feed_data in grouped.items():
        payload = {
            "Method": method,
            "Operation": op,
            "ClientCode": cc,
            "MarketFeedData": feed_data,
        }
        frames.append(json.dumps(payload, separators=(",", ":")))
    return frames


class FivePaisaMarketStream(MarketStreamPort):
    """L0 `MarketStreamPort` for 5paisa WS (`MarketFeedV3` & `MarketDepthService`)."""

    def __init__(
        self,
        *,
        route: str = "5PAISA___STK",
        account_id: str = "5paisa-public",
        wss_url: str | None = None,
        client_code: str = "5PAISA",
        credential_binding: CredentialBinding | None = None,
        max_buffer_size: int = 4096,
        connect_network: bool = False,
        on_send: Callable[[str], None] | None = None,
    ) -> None:
        self.route = str(route or "5PAISA___STK").strip().upper()
        self.account_id = account_id
        self.wss_url = _validate_wss_base_url(
            wss_url or resolve_5paisa_ws_base_url(environment="live")
        )
        self._binding = credential_binding
        self._client_code = (
            str(credential_binding.public_metadata.get("client_code") or client_code)
            .strip()
            .upper()
            if credential_binding is not None
            else str(client_code or "5PAISA").strip().upper()
        )
        self._max_buffer_size = max(16, int(max_buffer_size))
        self._connect_network = connect_network
        self._on_send = on_send
        self._lock = threading.RLock()
        self._epoch = f"5p-ws-{uuid.uuid4().hex[:12]}"
        self._started = False
        self._recovery_required = False
        self._seq = 0
        self._last_polled_seq = 0
        self._subscribed_keys: set[tuple[str, str]] = set()
        self._topics: set[str] = set()
        self._events: deque[StreamEventEnvelope] = deque(maxlen=self._max_buffer_size)
        self._sent_messages: deque[str] = deque(maxlen=256)
        self._ws_conn: Any = None
        self._ws_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return bool(self._started and not self._recovery_required)

    @property
    def recovery_required(self) -> bool:
        with self._lock:
            return self._recovery_required

    @property
    def sent_messages(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._sent_messages)

    @property
    def subscription_count(self) -> int:
        with self._lock:
            return len(self._subscribed_keys)

    def mark_reconciled(self) -> None:
        with self._lock:
            self._recovery_required = False
            self._last_polled_seq = self._seq

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"5p-ws-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._last_polled_seq = 0
                self._recovery_required = False
                self._events.clear()
                self._stop_event.clear()
                self._started = True
            if self._connect_network and (
                self._ws_thread is None or not self._ws_thread.is_alive()
            ):
                if self._binding is None:
                    raise WriteAdmissionDeniedError(
                        f"[{self.route}] Live 5paisa WebSocket requires CredentialBinding"
                    )
                build_5paisa_ws_connect_url(self._binding, base_ws_url=self.wss_url)
                self._ws_thread = threading.Thread(
                    target=self._network_loop,
                    name="5paisa-ws-market",
                    daemon=True,
                )
                self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._started = False
            conn = self._ws_conn
            self._ws_conn = None
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()

    def _emit_wire(self, message: str) -> None:
        with self._lock:
            self._sent_messages.append(message)
            conn = self._ws_conn
        if self._on_send is not None:
            self._on_send(message)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.send(message)

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        del ack_timeout_sec
        cleaned: list[str] = []
        new_keys: set[tuple[str, str]] = set()
        with self._lock:
            for raw in topics:
                method, sym = parse_5paisa_ws_topic(raw)
                new_keys.add((method, sym.canonical))
                cleaned.append(raw.strip())
            total_after = len(self._subscribed_keys | new_keys)
            if total_after > MAX_5PAISA_WS_SUBSCRIPTIONS:
                raise ContractError(
                    f"[5PAISA] WebSocket 3000-scrip session quota exceeded: "
                    f"{total_after} > {MAX_5PAISA_WS_SUBSCRIPTIONS}"
                )
            frames = build_5paisa_ws_subscription_frames(
                cleaned, client_code=self._client_code, subscribe=True
            )
            self._subscribed_keys.update(new_keys)
            self._topics.update(cleaned)

        for frame in frames:
            self._emit_wire(frame)
        return tuple(cleaned)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        cleaned: list[str] = []
        with self._lock:
            for raw in topics:
                method, sym = parse_5paisa_ws_topic(raw)
                self._subscribed_keys.discard((method, sym.canonical))
                self._topics.discard(raw.strip())
                cleaned.append(raw.strip())
            if not cleaned:
                return ()
            frames = build_5paisa_ws_subscription_frames(
                cleaned, client_code=self._client_code, subscribe=False
            )
        for frame in frames:
            self._emit_wire(frame)
        return tuple(cleaned)

    def _append_envelope_locked(
        self,
        payload: object,
        *,
        dedup_key: str,
        coalesceable: bool,
        occurred_at_utc: datetime,
    ) -> StreamEventEnvelope:
        if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
            oldest = self._events[0]
            if oldest.sequence > self._last_polled_seq:
                self._recovery_required = True
        self._seq += 1
        env = StreamEventEnvelope(
            route=self.route,
            account_id=self.account_id,
            strategy_scope=None,
            session_generation=1,
            stream_epoch=self._epoch,
            sequence=self._seq,
            dedup_key=dedup_key,
            payload=payload,
            coalesceable=coalesceable,
            occurred_at_utc=occurred_at_utc,
        )
        self._events.append(env)
        return env

    def handle_raw_frame(self, raw: str | bytes) -> tuple[StreamEventEnvelope, ...]:
        """Decode a 5paisa `MarketFeedV3` array/dict or `MarketDepthService` JSON frame."""
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        cleaned = text.strip()
        if not cleaned or cleaned.lower() in {"ping", "pong"}:
            return ()

        decoded = json.loads(cleaned)
        items: list[Mapping[str, Any]]
        if isinstance(decoded, list):
            items = [r for r in decoded if isinstance(r, Mapping)]
        elif isinstance(decoded, Mapping):
            items = [decoded]
        else:
            return ()

        emitted: list[StreamEventEnvelope] = []
        for item in items:
            exch = str(item.get("Exch") or item.get("Exchange") or "N").strip().upper()
            exch_type = str(item.get("ExchType") or item.get("ExchangeType") or "C").strip().upper()
            tok = item.get("Token") if item.get("Token") is not None else item.get("ScripCode")
            if tok is None or not str(tok).strip().isdigit() or int(str(tok).strip()) <= 0:
                continue
            try:
                canon = parse_5paisa_symbol(f"{exch}:{exch_type}:{int(str(tok).strip())}").canonical
            except ContractError:
                continue

            obs_utc = parse_5paisa_timestamp_utc(item.get("TickDt") or item.get("TimeStamp"))
            is_depth = any(k in item for k in ("Details", "MarketDepthData", "Bids", "Asks"))

            if is_depth:
                ob_c = FivePaisaOrderBookData(item, canon, "STK", True).init_data()
                ob_c.freeze()
                bids, asks = ob_c.extract_decimal_levels()
                if bids or asks:
                    ob_snap = OrderBookSnapshot(
                        route=self.route,
                        symbol=canon,
                        bids=bids,
                        asks=asks,
                        observed_at_utc=obs_utc,
                    )
                    with self._lock:
                        ob_ts_ms = int(obs_utc.timestamp() * 1000)
                        emitted.append(
                            self._append_envelope_locked(
                                ob_snap,
                                dedup_key=f"{self.route}:ws_ob:{canon}:{ob_ts_ms}",
                                coalesceable=True,
                                occurred_at_utc=obs_utc,
                            )
                        )
            elif "LastRate" in item or "BidRate" in item or "OffRate" in item:
                tk_c = FivePaisaTickerData(item, canon, "STK", True).init_data()
                tk_c.freeze()
                decs = tk_c.extract_decimals_inr()
                tk_snap = TickerSnapshot(
                    route=self.route,
                    symbol=canon,
                    last_price=decs["last_price"],
                    bid_price=decs["bid_price"],
                    ask_price=decs["ask_price"],
                    bid_size=decs["bid_size"],
                    ask_size=decs["ask_size"],
                    observed_at_utc=obs_utc,
                )
                with self._lock:
                    emitted.append(
                        self._append_envelope_locked(
                            tk_snap,
                            dedup_key=f"{self.route}:ws_tk:{canon}:{item.get('Time')}:{tk_snap.last_price}",
                            coalesceable=True,
                            occurred_at_utc=obs_utc,
                        )
                    )

        return tuple(emitted)

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        if (
            isinstance(after_sequence, bool)
            or not isinstance(after_sequence, int)
            or after_sequence < 0
        ):
            raise ContractError(f"[5PAISA] after_sequence must be >= 0, got {after_sequence!r}")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ContractError(f"[5PAISA] limit must be >= 1, got {limit!r}")

        with self._lock:
            if self._events and after_sequence < (self._events[0].sequence - 1):
                self._recovery_required = True
            candidates = [ev for ev in self._events if ev.sequence > after_sequence]
            page = tuple(candidates[:limit])
            if page:
                self._last_polled_seq = max(self._last_polled_seq, page[-1].sequence)
            has_more = len(candidates) > limit
            next_seq = page[-1].sequence if page else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=page,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )

    def _network_loop(self) -> None:
        try:
            ws_mod = importlib.import_module("websocket")
        except ImportError:
            with self._lock:
                self._recovery_required = True
            return

        ssl_opts = _build_tls_ssl_options()
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                if self._binding is None:
                    return
                connect_url = build_5paisa_ws_connect_url(self._binding, base_ws_url=self.wss_url)
                ws = ws_mod.create_connection(connect_url, timeout=10.0, sslopt=ssl_opts)
                with self._lock:
                    self._ws_conn = ws
                    topics_snap = sorted(self._topics)
                if topics_snap:
                    for frame in build_5paisa_ws_subscription_frames(
                        topics_snap, client_code=self._client_code, subscribe=True
                    ):
                        ws.send(frame)
                backoff = 1.0
                while not self._stop_event.is_set():
                    raw = ws.recv()
                    if raw:
                        self.handle_raw_frame(raw)
            except Exception:
                if not self._stop_event.is_set():
                    with self._lock:
                        self._recovery_required = True
                    time.sleep(min(backoff, 15.0))
                    backoff = min(backoff * 2.0, 15.0)
            finally:
                with self._lock:
                    conn = self._ws_conn
                    self._ws_conn = None
                if conn is not None:
                    with contextlib.suppress(Exception):
                        conn.close()


class FivePaisaOrderStream(MarketStreamPort):
    """L0 `MarketStreamPort` for 5paisa `OrderTradeConfirmations` private WebSocket channel."""

    def __init__(
        self,
        *,
        route: str = "5PAISA___STK",
        account_id: str = "5paisa-default",
        wss_url: str | None = None,
        client_code: str = "5PAISA",
        credential_binding: CredentialBinding | None = None,
        session_generation: int = 1,
        max_buffer_size: int = 4096,
        connect_network: bool = False,
        on_send: Callable[[str], None] | None = None,
    ) -> None:
        self.route = str(route or "5PAISA___STK").strip().upper()
        self.account_id = account_id
        self.wss_url = _validate_wss_base_url(
            wss_url or resolve_5paisa_ws_base_url(environment="live")
        )
        self._binding = credential_binding
        self._client_code = (
            str(credential_binding.public_metadata.get("client_code") or client_code)
            .strip()
            .upper()
            if credential_binding is not None
            else str(client_code or "5PAISA").strip().upper()
        )
        self._session_generation = session_generation
        self._max_buffer_size = max(16, int(max_buffer_size))
        self._connect_network = connect_network
        self._on_send = on_send
        self._codec = FivePaisaSymbolCodec("STK")
        self._lock = threading.RLock()
        self._epoch = f"5p-ordws-{uuid.uuid4().hex[:12]}"
        self._started = False
        self._recovery_required = False
        self._seq = 0
        self._last_polled_seq = 0
        self._events: deque[StreamEventEnvelope] = deque(maxlen=self._max_buffer_size)

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return bool(self._started and not self._recovery_required)

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"5p-ordws-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._last_polled_seq = 0
                self._recovery_required = False
                self._events.clear()
                self._started = True

    def stop(self) -> None:
        with self._lock:
            self._started = False

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        del ack_timeout_sec
        allowed = {"orders", "order", "ordertradeconfirmations"}
        accepted: list[str] = []
        for raw in topics:
            norm = str(raw or "").strip().lower()
            if not norm:
                continue
            if norm not in allowed:
                raise ContractError(
                    f"[5PAISA] FivePaisaOrderStream supports {sorted(allowed)}, got {raw!r}"
                )
            accepted.append(norm)
        if accepted and self._on_send is not None:
            frame = json.dumps(
                {
                    "Method": WS_METHOD_ORDER_TRADE,
                    "Operation": "Subscribe",
                    "ClientCode": self._client_code,
                },
                separators=(",", ":"),
            )
            self._on_send(frame)
        return tuple(accepted)

    def handle_raw_frame(self, raw: str | bytes) -> StreamEventEnvelope | None:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        cleaned = text.strip()
        if not cleaned or cleaned.lower() in {"ping", "pong"}:
            return None
        frame = json.loads(cleaned)
        if not isinstance(frame, Mapping):
            return None

        exch = str(frame.get("Exch") or "N").strip().upper()
        exch_type = str(frame.get("ExchType") or "C").strip().upper()
        code = str(frame.get("ScripCode") or "").strip()
        if not (code.isdigit() and int(code) > 0):
            return None
        try:
            fb_sym = parse_5paisa_symbol(f"{exch}:{exch_type}:{int(code)}").canonical
        except ContractError:
            return None
        oid = str(
            frame.get("ExchOrderID")
            or frame.get("BrokerOrderId")
            or frame.get("BrokerOrderID")
            or frame.get("RemoteOrderID")
            or ""
        ).strip()
        if not oid or oid == "0":
            return None

        snap = project_5paisa_order_snapshot(
            frame,
            route=self.route,
            account_id=self.account_id,
            codec=self._codec,
            symbol_fallback=fb_sym,
            fallback_order_id=oid,
        )
        dedup = (
            f"{self.route}:ordws:{snap.order_id}:{snap.status.value}:"
            f"{snap.filled_quantity}:{snap.price}"
        )
        with self._lock:
            if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
                oldest = self._events[0]
                if oldest.sequence > self._last_polled_seq:
                    self._recovery_required = True
            self._seq += 1
            env = StreamEventEnvelope(
                route=self.route,
                account_id=self.account_id,
                strategy_scope=snap.strategy_id,
                session_generation=self._session_generation,
                stream_epoch=self._epoch,
                sequence=self._seq,
                dedup_key=dedup,
                payload=snap,
                coalesceable=False,
                occurred_at_utc=datetime.now(UTC),
            )
            self._events.append(env)
            return env

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        bounded = max(1, int(limit))
        with self._lock:
            if self._events and after_sequence < (self._events[0].sequence - 1):
                self._recovery_required = True
            candidates = [ev for ev in self._events if ev.sequence > after_sequence]
            page = tuple(candidates[:bounded])
            if page:
                self._last_polled_seq = max(self._last_polled_seq, page[-1].sequence)
            has_more = len(candidates) > bounded
            next_seq = page[-1].sequence if page else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=page,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )
