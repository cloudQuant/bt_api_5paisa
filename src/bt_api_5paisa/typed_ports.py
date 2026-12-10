"""Concrete L0 typed ports for 5paisa Xstream (`5PAISA___STK`).

Implements all 6 neutral L0 provider ports from `bt_api_base.contracts.ports`:
1. `FivePaisaSymbolCodec` (`SymbolCodecPort`)
2. `FivePaisaMarketStream` (`MarketStreamPort` — official `MarketFeedV3` & `MarketDepthService`)
3. `FivePaisaAccountSessionAdapter` (`AccountSessionPort` — verifies session via `V4/Margin`,
   supports token exchange / TOTP refresh, and honors daily 23:59 IST expiry)
4. `FivePaisaMarketSessionAdapter` (`MarketSessionProviderPort`)
5. `FivePaisaExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies
   configured environment `live`/`paper` and remote `ClientCode` via `V4/Margin`, failing closed
   on unavailable broker-hosted UAT/testnet modes)
6. `FivePaisaOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
   `V4/OrderBook` + `V3/NetPositionNetWise` cuts, honoring official empty-cut responses).
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
)

from bt_api_5paisa.containers._helpers import extract_body_mapping
from bt_api_5paisa.endpoints import parse_5paisa_environment
from bt_api_5paisa.errors import is_5paisa_payload_success
from bt_api_5paisa.feeds.stock import FivePaisaRequestDataStock
from bt_api_5paisa.symbol_codec import FivePaisaSymbolCodec
from bt_api_5paisa.websocket import FivePaisaMarketStream, FivePaisaOrderStream

__all__ = [
    "FivePaisaAccountSessionAdapter",
    "FivePaisaExecutionIdentityAssuranceAdapter",
    "FivePaisaMarketSessionAdapter",
    "FivePaisaMarketStream",
    "FivePaisaOrderPositionEvidenceAdapter",
    "FivePaisaOrderStream",
    "FivePaisaSymbolCodec",
    "create_5paisa_account_session_port",
    "create_5paisa_identity_assurance_port",
    "create_5paisa_market_session_port",
    "create_5paisa_market_stream_port",
    "create_5paisa_order_position_evidence_port",
    "create_5paisa_order_stream_port",
    "create_5paisa_symbol_codec",
]


class FivePaisaAccountSessionAdapter(AccountSessionPort):
    """Account session port verified via `POST /VendorsAPI/Service1.svc/V4/Margin`."""

    def __init__(self, feed: FivePaisaRequestDataStock) -> None:
        self._feed = feed
        self._lock = threading.RLock()
        self._generation = 1
        self._verified_ok = False

    def bump_generation(self) -> int:
        with self._lock:
            self._generation += 1
            self._verified_ok = False
            return self._generation

    def session_generation(self) -> int:
        with self._lock:
            return self._generation

    def refresh_and_bump(self) -> bool:
        """Re-authenticate via `TOTPLogin -> GetAccessToken` or `GetAccessToken` and bump."""
        with self._lock:
            if self._feed.is_closed:
                self._verified_ok = False
                return False
            try:
                if self._feed.has_headless_totp_session():
                    resp = self._feed.authenticate_totp_session()
                elif self._feed.has_exchangeable_token():
                    resp = self._feed.exchange_access_token()
                else:
                    self._verified_ok = False
                    return False
                raw = resp.get_input_data()
                ok = is_5paisa_payload_success(raw)
                if ok:
                    self._generation += 1
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def verify_once(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                self._verified_ok = False
                return False
            try:
                resp = self._feed.get_margin()
                raw = resp.get_input_data()
                body = extract_body_mapping(raw)
                ok = is_5paisa_payload_success(raw) and isinstance(
                    body.get("EquityMargin"), list | tuple
                )
                self._verified_ok = ok
                return ok
            except Exception:
                self._verified_ok = False
                return False

    def is_ready(self) -> bool:
        with self._lock:
            if self._feed.is_closed or not self._feed.has_credentials():
                return False
            return self._verified_ok


class FivePaisaMarketSessionAdapter(MarketSessionProviderPort):
    """Market data session readiness port checking stream health or verified feed session."""

    def __init__(
        self,
        feed: FivePaisaRequestDataStock,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def is_market_ready(self) -> bool:
        if self._feed.is_closed:
            return False
        if self._stream is not None and self._stream.is_healthy:
            return True
        return self._feed.is_connected() and self._feed.has_credentials()


class FivePaisaExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verifies configured environment (`live`/`paper`) and remote `ClientCode` via `V4/Margin`."""

    def __init__(
        self,
        feed: FivePaisaRequestDataStock,
        account_id: str = "5paisa-default",
        *,
        expected_client_code: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = account_id
        self._expected_client_code = (
            expected_client_code.strip().upper()
            if expected_client_code and expected_client_code.strip()
            else (feed.client_code or None)
        )

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        if self._feed.is_closed or expected_account_id != self._account_id:
            return False
        try:
            norm_env = parse_5paisa_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            resp = self._feed.get_margin()
            raw = resp.get_input_data()
            if not is_5paisa_payload_success(raw) or not isinstance(raw, Mapping):
                return False
            body = extract_body_mapping(raw)
            remote_code = (
                str(body.get("ClientCode") or self._feed.client_code or "").strip().upper()
            )
            if not remote_code:
                return False
            return self._expected_client_code is None or remote_code == self._expected_client_code
        except Exception:
            return False


class FivePaisaOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verifies authoritative `V4/OrderBook` and `V3/NetPositionNetWise` cuts.

    Official 5paisa empty-cut semantics:
    - `V4/OrderBook`: `body.Status == 1` with `Message == "No Order found for this Client."`
    - `V3/NetPositionNetWise`: `body.Status == 1` with `Message == "No record found"`
    Both are authoritative empty cuts (`allow_empty_cut=True`).
    """

    def __init__(
        self,
        feed: FivePaisaRequestDataStock,
        account_id: str = "5paisa-default",
    ) -> None:
        self._feed = feed
        self._account_id = account_id

    def has_authoritative_cut(self, account_id: str) -> bool:
        if self._feed.is_closed or account_id != self._account_id:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            ord_raw = self._feed.get_order_book().get_input_data()
            pos_raw = self._feed.get_positions().get_input_data()
            if not (
                is_5paisa_payload_success(ord_raw, allow_empty_cut=True)
                and is_5paisa_payload_success(pos_raw, allow_empty_cut=True)
            ):
                return False
            ord_body = extract_body_mapping(ord_raw)
            pos_body = extract_body_mapping(pos_raw)
            ord_list = ord_body.get("OrderBookDetail")
            pos_list = pos_body.get("NetPositionDetail")
            return (ord_list is None or isinstance(ord_list, list | tuple)) and (
                pos_list is None or isinstance(pos_list, list | tuple)
            )
        except Exception:
            return False


def create_5paisa_symbol_codec() -> FivePaisaSymbolCodec:
    return FivePaisaSymbolCodec("STK")


def create_5paisa_market_stream_port(
    route: str = "5PAISA___STK", **kwargs: Any
) -> FivePaisaMarketStream:
    return FivePaisaMarketStream(route=route, **kwargs)


def create_5paisa_order_stream_port(
    route: str = "5PAISA___STK", **kwargs: Any
) -> FivePaisaOrderStream:
    return FivePaisaOrderStream(route=route, **kwargs)


def create_5paisa_account_session_port(
    feed: FivePaisaRequestDataStock,
) -> FivePaisaAccountSessionAdapter:
    return FivePaisaAccountSessionAdapter(feed)


def create_5paisa_market_session_port(
    feed: FivePaisaRequestDataStock,
    stream: MarketStreamPort | None = None,
) -> FivePaisaMarketSessionAdapter:
    return FivePaisaMarketSessionAdapter(feed, stream=stream)


def create_5paisa_identity_assurance_port(
    feed: FivePaisaRequestDataStock,
    account_id: str = "5paisa-default",
    *,
    expected_client_code: str | None = None,
) -> FivePaisaExecutionIdentityAssuranceAdapter:
    return FivePaisaExecutionIdentityAssuranceAdapter(
        feed, account_id=account_id, expected_client_code=expected_client_code
    )


def create_5paisa_order_position_evidence_port(
    feed: FivePaisaRequestDataStock,
    account_id: str = "5paisa-default",
) -> FivePaisaOrderPositionEvidenceAdapter:
    return FivePaisaOrderPositionEvidenceAdapter(feed, account_id=account_id)
