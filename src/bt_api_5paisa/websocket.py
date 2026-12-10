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
import uuid
from collections import OrderedDict, deque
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
MAX_5PAISA_WS_FRAME_BYTES = 1_048_576
_MAX_WS_SIG_CACHE = 6000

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

_METHOD_TO_PREFIX: dict[str, str] = {
    WS_METHOD_MARKET_FEED: "",
    WS_METHOD_MARKET_DEPTH: "depth:",
    WS_METHOD_FUTURE_OI: "oi:",
}

_ALLOWED_ORDER_TOPICS: frozenset[str] = frozenset({"orders", "order", "ordertradeconfirmations"})

__all__ = [
    "FivePaisaMarketStream",
    "FivePaisaOrderStream",
    "MAX_5PAISA_WS_FRAME_BYTES",
    "MAX_5PAISA_WS_SUBSCRIPTIONS",
    "WS_METHOD_FUTURE_OI",
    "WS_METHOD_MARKET_DEPTH",
    "WS_METHOD_MARKET_FEED",
    "WS_METHOD_ORDER_TRADE",
    "build_5paisa_ws_connect_url",
    "build_5paisa_ws_subscription_frames",
    "parse_5paisa_ws_topic",
]


def _is_trusted_5paisa_ws_host(hostname: str) -> bool:
    host = hostname.strip().lower()
    return (
        host == "5paisa.com"
        or host.endswith(".5paisa.com")
        or host == "5paisa.local"
        or host.endswith(".5paisa.local")
        or host in {"localhost", "127.0.0.1"}
    )


def _validate_wss_base_url(url: str) -> str:
    clean = str(url or "").strip()
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in clean):
        raise ContractError("[5PAISA] WebSocket URL contains illegal control characters")
    parts = urlsplit(clean)
    if (parts.scheme or "").lower() != "wss" or not parts.hostname:
        raise ContractError(f"[5PAISA] WebSocket URL must use TLS wss://, got {url!r}")
    if parts.username is not None or parts.password is not None:
        raise ContractError("[5PAISA] WebSocket URL must not embed userinfo credentials")
    if parts.fragment:
        raise ContractError("[5PAISA] WebSocket URL must not contain URL fragments")
    try:
        _ = parts.port
    except ValueError as exc:
        raise ContractError(f"[5PAISA] Invalid WebSocket URL port in {url!r}") from exc
    if not _is_trusted_5paisa_ws_host(parts.hostname):
        raise ContractError(
            f"[5PAISA] Untrusted WebSocket host {parts.hostname!r}; expected *.5paisa.com "
            "or *.5paisa.local"
        )
    return clean


def _validate_session_generation(session_generation: int) -> int:
    if (
        isinstance(session_generation, bool)
        or not isinstance(session_generation, int)
        or session_generation < 1
    ):
        raise ContractError(
            f"[5PAISA] session_generation must be an int >= 1, got {session_generation!r}"
        )
    return session_generation


def _decode_bounded_ws_text(raw: str | bytes) -> str:
    if isinstance(raw, bytes):
        if len(raw) > MAX_5PAISA_WS_FRAME_BYTES:
            raise ContractError(
                f"[5PAISA] WebSocket frame ({len(raw)} bytes) exceeds "
                f"{MAX_5PAISA_WS_FRAME_BYTES}-byte safety limit"
            )
        return raw.decode("utf-8")
    text = str(raw)
    byte_len = len(text.encode("utf-8"))
    if byte_len > MAX_5PAISA_WS_FRAME_BYTES:
        raise ContractError(
            f"[5PAISA] WebSocket frame ({byte_len} bytes) exceeds "
            f"{MAX_5PAISA_WS_FRAME_BYTES}-byte safety limit"
        )
    return text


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


def _canonical_topic_for_key(method: str, canonical_symbol: str) -> str:
    prefix = _METHOD_TO_PREFIX.get(method, "")
    return f"{prefix}{canonical_symbol}"


def build_5paisa_ws_connect_url(
    binding: CredentialBinding,
    *,
    base_ws_url: str | None = None,
) -> str:
    """Build authenticated 5paisa WS connect URL with `?Value1={access_token}|{client_code}`."""
    raw_token = str(binding.extra_secrets.get("access_token") or "")
    token = validate_no_control_chars(raw_token, field_name="access_token").strip()
    raw_cc = str(binding.public_metadata.get("client_code") or "")
    client_code = validate_no_control_chars(raw_cc, field_name="client_code").strip().upper()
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
    raw_cc = str(client_code if client_code is not None else "")
    cc = validate_no_control_chars(raw_cc, field_name="ClientCode").strip().upper()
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
        self._session_generation = _validate_session_generation(session_generation)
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
        self._last_frame_sig: OrderedDict[tuple[str, str], tuple[Any, ...]] = OrderedDict()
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

    @property
    def active_topics(self) -> tuple[str, ...]:
        """Return canonical active subscription topics derived strictly from `_subscribed_keys`."""
        with self._lock:
            return tuple(
                _canonical_topic_for_key(method, canon_sym)
                for method, canon_sym in sorted(self._subscribed_keys)
            )

    def reconnect_subscription_frames(self) -> tuple[str, ...]:
        """Build reconnect subscription frames strictly from canonical `_subscribed_keys`."""
        topics = self.active_topics
        if not topics:
            return ()
        return tuple(
            build_5paisa_ws_subscription_frames(
                topics, client_code=self._client_code, subscribe=True
            )
        )

    def set_session_generation(self, session_generation: int) -> None:
        validated = _validate_session_generation(session_generation)
        with self._lock:
            self._session_generation = validated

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
                self._last_frame_sig.clear()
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
            worker = self._ws_thread
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
        if worker is not None and worker.is_alive() and worker is not threading.current_thread():
            worker.join(timeout=1.0)
        with self._lock:
            if self._ws_thread is worker and (worker is None or not worker.is_alive()):
                self._ws_thread = None

    def _emit_wire(self, message: str) -> None:
        with self._lock:
            self._sent_messages.append(message)
            conn = self._ws_conn
        if self._on_send is not None:
            self._on_send(message)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.send(message)

    def _check_and_store_sig_locked(
        self,
        key: tuple[str, str],
        sig: tuple[Any, ...],
    ) -> bool:
        """Return False if `sig` is identical to the immediate previous frame for `key`."""
        if self._last_frame_sig.get(key) == sig:
            return False
        self._last_frame_sig[key] = sig
        self._last_frame_sig.move_to_end(key)
        while len(self._last_frame_sig) > _MAX_WS_SIG_CACHE:
            self._last_frame_sig.popitem(last=False)
        return True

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

        for frame in frames:
            self._emit_wire(frame)
        return tuple(cleaned)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        cleaned: list[str] = []
        with self._lock:
            for raw in topics:
                method, sym = parse_5paisa_ws_topic(raw)
                self._subscribed_keys.discard((method, sym.canonical))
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
        dedup_prefix: str,
        coalesceable: bool,
        occurred_at_utc: datetime,
    ) -> StreamEventEnvelope:
        if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
            oldest = self._events[0]
            if oldest.sequence > self._last_polled_seq:
                self._recovery_required = True
        self._seq += 1
        dedup_key = f"{dedup_prefix}:{self._epoch}:{self._seq}"
        env = StreamEventEnvelope(
            route=self.route,
            account_id=self.account_id,
            strategy_scope=None,
            session_generation=self._session_generation,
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
        text = _decode_bounded_ws_text(raw)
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

            raw_ts = item.get("TickDt") or item.get("TimeStamp")
            obs_utc = parse_5paisa_timestamp_utc(raw_ts)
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
                        sig_ob = (raw_ts, bids, asks)
                        if self._check_and_store_sig_locked(("depth", canon), sig_ob):
                            emitted.append(
                                self._append_envelope_locked(
                                    ob_snap,
                                    dedup_prefix=f"{self.route}:ws_ob:{canon}",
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
                    sig_tk = (
                        raw_ts,
                        item.get("Time"),
                        tk_snap.last_price,
                        tk_snap.bid_price,
                        tk_snap.ask_price,
                        tk_snap.bid_size,
                        tk_snap.ask_size,
                        item.get("TotalQty"),
                    )
                    if self._check_and_store_sig_locked(("tick", canon), sig_tk):
                        emitted.append(
                            self._append_envelope_locked(
                                tk_snap,
                                dedup_prefix=f"{self.route}:ws_tk:{canon}",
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
                for frame in self.reconnect_subscription_frames():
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
                    self._stop_event.wait(min(backoff, 15.0))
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
        self._session_generation = _validate_session_generation(session_generation)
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
        self._topics: set[str] = set()
        self._last_order_sig: OrderedDict[str, tuple[Any, ...]] = OrderedDict()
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

    def set_session_generation(self, session_generation: int) -> None:
        validated = _validate_session_generation(session_generation)
        with self._lock:
            self._session_generation = validated

    def mark_reconciled(self) -> None:
        with self._lock:
            self._recovery_required = False
            self._last_polled_seq = self._seq

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"5p-ordws-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._last_polled_seq = 0
                self._recovery_required = False
                self._events.clear()
                self._last_order_sig.clear()
                self._stop_event.clear()
                self._started = True
            if self._connect_network and (
                self._ws_thread is None or not self._ws_thread.is_alive()
            ):
                if self._binding is None:
                    raise WriteAdmissionDeniedError(
                        f"[{self.route}] Live 5paisa OrderStream requires CredentialBinding"
                    )
                build_5paisa_ws_connect_url(self._binding, base_ws_url=self.wss_url)
                self._ws_thread = threading.Thread(
                    target=self._network_loop,
                    name="5paisa-ws-orders",
                    daemon=True,
                )
                self._ws_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._started = False
            conn = self._ws_conn
            self._ws_conn = None
            worker = self._ws_thread
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
        if worker is not None and worker.is_alive() and worker is not threading.current_thread():
            worker.join(timeout=1.0)
        with self._lock:
            if self._ws_thread is worker and (worker is None or not worker.is_alive()):
                self._ws_thread = None

    def _build_order_subscription_frame(self, *, subscribe: bool) -> str:
        return json.dumps(
            {
                "Method": WS_METHOD_ORDER_TRADE,
                "Operation": "Subscribe" if subscribe else "Unsubscribe",
                "ClientCode": self._client_code,
            },
            separators=(",", ":"),
        )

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
        accepted: list[str] = []
        with self._lock:
            for raw in topics:
                norm = str(raw or "").strip().lower()
                if not norm:
                    continue
                if norm not in _ALLOWED_ORDER_TOPICS:
                    raise ContractError(
                        f"[5PAISA] FivePaisaOrderStream supports "
                        f"{sorted(_ALLOWED_ORDER_TOPICS)}, got {raw!r}"
                    )
                accepted.append(norm)
            if accepted:
                self._topics.update(accepted)
                frame = self._build_order_subscription_frame(subscribe=True)
            else:
                frame = ""
        if frame:
            self._emit_wire(frame)
        return tuple(accepted)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        removed: list[str] = []
        with self._lock:
            for raw in topics:
                norm = str(raw or "").strip().lower()
                if not norm:
                    continue
                if norm not in _ALLOWED_ORDER_TOPICS:
                    raise ContractError(
                        f"[5PAISA] FivePaisaOrderStream supports "
                        f"{sorted(_ALLOWED_ORDER_TOPICS)}, got {raw!r}"
                    )
                self._topics.discard(norm)
                removed.append(norm)
            frame = self._build_order_subscription_frame(subscribe=False) if removed else ""
        if frame:
            self._emit_wire(frame)
        return tuple(removed)

    def handle_raw_frame(self, raw: str | bytes) -> StreamEventEnvelope | None:
        text = _decode_bounded_ws_text(raw)
        cleaned = text.strip()
        if not cleaned or cleaned.lower() in {"ping", "pong"}:
            return None
        frame = json.loads(cleaned)
        if not isinstance(frame, Mapping):
            return None

        if self._client_code and self._client_code != "5PAISA":
            raw_cc = frame.get("ClientCode") or frame.get("OrderRequesterCode")
            if (
                raw_cc is not None
                and str(raw_cc).strip()
                and str(raw_cc).strip().upper() != self._client_code
            ):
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
        ord_sig = (
            snap.status.value,
            snap.quantity,
            snap.filled_quantity,
            snap.price,
            snap.avg_fill_price,
            snap.venue_extensions.get("stop_loss_price"),
            snap.venue_extensions.get("disclosed_quantity"),
            snap.venue_extensions.get("status_text"),
        )
        with self._lock:
            if self._last_order_sig.get(snap.order_id) == ord_sig:
                return None
            self._last_order_sig[snap.order_id] = ord_sig
            self._last_order_sig.move_to_end(snap.order_id)
            while len(self._last_order_sig) > _MAX_WS_SIG_CACHE:
                self._last_order_sig.popitem(last=False)

            if self._events.maxlen is not None and len(self._events) >= self._events.maxlen:
                oldest = self._events[0]
                if oldest.sequence > self._last_polled_seq:
                    self._recovery_required = True
            self._seq += 1
            dedup = f"{self.route}:ordws:{snap.order_id}:{self._epoch}:{self._seq}"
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
                    has_topics = bool(self._topics)
                if has_topics:
                    ws.send(self._build_order_subscription_frame(subscribe=True))
                backoff = 1.0
                while not self._stop_event.is_set():
                    raw = ws.recv()
                    if raw:
                        self.handle_raw_frame(raw)
            except Exception:
                if not self._stop_event.is_set():
                    with self._lock:
                        self._recovery_required = True
                    self._stop_event.wait(min(backoff, 15.0))
                    backoff = min(backoff * 2.0, 15.0)
            finally:
                with self._lock:
                    conn = self._ws_conn
                    self._ws_conn = None
                if conn is not None:
                    with contextlib.suppress(Exception):
                        conn.close()
