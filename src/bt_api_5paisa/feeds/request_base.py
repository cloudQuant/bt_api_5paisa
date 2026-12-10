"""Real HTTP REST transport & session lifecycle base for 5paisa Xstream (`FivePaisaRequestData`).

Replaces legacy fake `transport.py` (which returned a synthetic dict and performed zero HTTP I/O)
with `bt_api_base.adapter.transport.HttpEngine` & lazy `AsyncHttpEngine`:
- Enforces single-attempt writes (`operation_kind="write"`, `max_attempts == 1`, raising
  `AmbiguousWriteError` on post-connect timeouts or HTTP 5xx).
- Enforces official 5paisa Xstream Rate Limits (`https://xstream.5paisa.com/dev-docs`):
  - Order Placement / Modification / Cancellation: 10 req/s (600 order requests/min)
  - Historical OHLC Candles (`/V2/historical/*`): 25 req/s
  - General REST endpoints (`MarketFeed`, `MarketDepth`, `Margin`, `Holding`, `OrderBook`, etc.):
    50 requests/minute
- Implements real OAuth URL generation, `POST /VendorsAPI/Service1.svc/TOTPLogin`,
  `POST /VendorsAPI/Service1.svc/GetAccessToken`, public `ScripMaster` CSV download, WCF
  `{"head": {"key": "<app_key>"}, "body": {...}}` framing, and daily 23:59 IST session expiry.
"""

from __future__ import annotations

import contextlib
import math
import os
import threading
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Self

import httpx
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.error import UnifiedError, UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_5paisa.auth import (
    build_5paisa_headers,
    build_5paisa_wcf_envelope,
    build_access_token_payload,
    build_oauth_login_url,
    build_totp_login_payload,
    extract_5paisa_credentials,
    extract_jwt_issued_at_utc,
    extract_jwt_redirect_server,
    extract_request_token_from_redirect,
    has_exchangeable_request_token,
    has_headless_totp_session_credentials,
    has_totp_login_credentials,
    has_usable_5paisa_session,
    is_token_expired_by_ist_day_end,
    normalize_bearer_token,
    validate_no_control_chars,
)
from bt_api_5paisa.endpoints import (
    FivePaisaEndpointProfile,
    FivePaisaEnvironment,
    resolve_5paisa_ws_base_url,
)
from bt_api_5paisa.errors import (
    FivePaisaErrorTranslator,
    is_5paisa_payload_success,
    redact_5paisa_sensitive_data,
)
from bt_api_5paisa.exchange_data import FivePaisaExchangeDataStock
from bt_api_5paisa.instrument_rules import parse_5paisa_scrip_master_csv
from bt_api_5paisa.normalization import parse_strict_bool, parse_strict_int

MAX_SCRIP_MASTER_CSV_BYTES = 64 * 1024 * 1024
_CANONICAL_SCRIP_MASTER_SEGMENTS: dict[str, str] = {
    "all": "All",
    "nse_eq": "nse_eq",
    "bse_eq": "bse_eq",
    "nse_fo": "nse_fo",
    "bse_fo": "bse_fo",
    "mcx_fo": "mcx_fo",
    "ncdex_fo": "ncdex_fo",
}

__all__ = [
    "FivePaisaRequestData",
    "MAX_SCRIP_MASTER_CSV_BYTES",
    "WireEntryTracker",
    "build_default_5paisa_rate_limiter",
]


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def _validate_positive_timeout(raw_timeout: Any) -> float:
    if raw_timeout is None or isinstance(raw_timeout, bool):
        raise ContractError(f"[5PAISA] timeout_sec must be a positive number, got {raw_timeout!r}")
    try:
        val = float(raw_timeout)
    except (TypeError, ValueError) as exc:
        raise ContractError(
            f"[5PAISA] timeout_sec must be a positive number, got {raw_timeout!r}"
        ) from exc
    if not math.isfinite(val) or val <= 0.0:
        raise ContractError(f"[5PAISA] timeout_sec must be finite and > 0, got {raw_timeout!r}")
    return val


def build_default_5paisa_rate_limiter() -> RateLimiter:
    """Build `RateLimiter` matching the official 5paisa Xstream API rate limits.

    Official limits:
    - Order Placement / Modify / Cancel: 10 orders per second (600 order requests per minute)
    - Historical OHLC Candles (`/V2/historical/*`): 25 requests per second
    - Other APIs: 50 requests per minute
    """
    return RateLimiter(
        [
            RateLimitRule(
                name="5paisa_orders_10_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/VendorsAPI/Service1.svc/V1/*OrderRequest",
            ),
            RateLimitRule(
                name="5paisa_orders_600_rpm",
                type=RateLimitType.SLIDING_WINDOW,
                limit=600,
                interval=60,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/VendorsAPI/Service1.svc/V1/*OrderRequest",
            ),
            RateLimitRule(
                name="5paisa_historical_25_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=25,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/V2/historical/*",
            ),
            RateLimitRule(
                name="5paisa_v1_non_order_50_rpm",
                type=RateLimitType.SLIDING_WINDOW,
                limit=50,
                interval=60,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/VendorsAPI/Service1.svc/V1/*[!t]",
            ),
            RateLimitRule(
                name="5paisa_v234_apis_50_rpm",
                type=RateLimitType.SLIDING_WINDOW,
                limit=50,
                interval=60,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/VendorsAPI/Service1.svc/V[234]/*",
            ),
            RateLimitRule(
                name="5paisa_root_apis_50_rpm",
                type=RateLimitType.SLIDING_WINDOW,
                limit=50,
                interval=60,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/VendorsAPI/Service1.svc/[!V]*",
            ),
            RateLimitRule(
                name="5paisa_global_ceiling",
                type=RateLimitType.SLIDING_WINDOW,
                limit=100,
                interval=1,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


class FivePaisaRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST base feed for 5paisa Xstream."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working_kwargs = dict(kwargs)
        raw_env = working_kwargs.pop("environment", None)
        raw_paper = working_kwargs.pop("paper", None)
        custom_rest_url = working_kwargs.pop("custom_rest_url", None) or working_kwargs.pop(
            "base_url", None
        )
        custom_ws_url = working_kwargs.pop("custom_ws_url", None)
        custom_scrip_master_url = working_kwargs.pop("custom_scrip_master_url", None)
        allow_env_credentials = parse_strict_bool(
            working_kwargs.pop("allow_env_credentials", False),
            field_name="allow_env_credentials",
        )
        sync_transport: httpx.BaseTransport | None = working_kwargs.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working_kwargs.pop(
            "async_transport", None
        )
        rate_limiter: RateLimiter | None = working_kwargs.pop("rate_limiter", None)
        raw_timeout = working_kwargs.pop("timeout_sec", working_kwargs.get("timeout", 10.0))
        timeout_sec = _validate_positive_timeout(raw_timeout)
        max_read_retries = parse_strict_int(
            working_kwargs.pop("max_read_retries", 2),
            field_name="max_read_retries",
        )
        if max_read_retries < 0:
            raise ContractError(f"[5PAISA] max_read_retries must be >= 0, got {max_read_retries!r}")

        if allow_env_credentials:
            self._populate_env_credentials_if_missing(working_kwargs)
        binding = extract_5paisa_credentials(working_kwargs)

        working_kwargs.setdefault("exchange_name", "5PAISA")
        super().__init__(data_queue, **working_kwargs)
        # Immediately close base Feed's unused legacy HttpClient pool so sockets never leak
        self._http_client.close()

        try:
            self._session_lock = threading.RLock()
            self.asset_type = str(working_kwargs.get("asset_type") or "STK").strip().upper()
            redirect_srv = binding.public_metadata.get("redirect_server")
            self._params = FivePaisaExchangeDataStock(
                paper=raw_paper,
                environment=str(raw_env) if raw_env is not None else None,
                redirect_server=redirect_srv,
                custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
                custom_ws_url=str(custom_ws_url) if custom_ws_url is not None else None,
                custom_scrip_master_url=(
                    str(custom_scrip_master_url) if custom_scrip_master_url is not None else None
                ),
            )
            self._environment: FivePaisaEnvironment = self._params.environment
            self.paper: bool = self._params.paper
            self._profile: FivePaisaEndpointProfile = self._params.profile
            self._credential_binding: CredentialBinding = binding
            init_jwt_iat = extract_jwt_issued_at_utc(binding.extra_secrets.get("access_token"))
            self._token_issued_at_utc: datetime | None = (
                (init_jwt_iat or datetime.now(UTC)) if has_usable_5paisa_session(binding) else None
            )
            self._rate_limiter = (
                rate_limiter if rate_limiter is not None else build_default_5paisa_rate_limiter()
            )
            self._timeout_sec = timeout_sec
            self._max_read_retries = max_read_retries
            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self.http_engine = HttpEngine(
                venue="5PAISA",
                base_url=self._profile.rest_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=sync_transport,
            )
            self._async_http_engine: AsyncHttpEngine | None = None
            self._wire_local = threading.local()
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                if hasattr(self, "http_engine"):
                    self.http_engine.close()
            raise

    @property
    def async_http_engine(self) -> AsyncHttpEngine:
        """Lazily create `AsyncHttpEngine` only when async I/O is actually requested."""
        with self._session_lock:
            if self._async_http_engine is None:
                self._async_http_engine = AsyncHttpEngine(
                    venue="5PAISA",
                    base_url=self._profile.rest_base_url,
                    timeout_sec=self._timeout_sec,
                    max_read_retries=self._max_read_retries,
                    rate_limiter=self._rate_limiter,
                    binding=self._credential_binding,
                    transport=self._async_transport,
                )
            return self._async_http_engine

    @staticmethod
    def _populate_env_credentials_if_missing(target: dict[str, Any]) -> None:
        env_mapping = {
            "app_key": "FIVEPAISA_APP_KEY",
            "access_token": "FIVEPAISA_ACCESS_TOKEN",
            "client_code": "FIVEPAISA_CLIENT_CODE",
            "request_token": "FIVEPAISA_REQUEST_TOKEN",
            "encryption_key": "FIVEPAISA_ENCRYPTION_KEY",
            "user_id": "FIVEPAISA_USER_ID",
            "pin": "FIVEPAISA_PIN",
            "totp": "FIVEPAISA_TOTP",
        }
        for slot, env_name in env_mapping.items():
            if slot not in target and os.environ.get(env_name, "").strip():
                target[slot] = os.environ[env_name].strip()

    @property
    def credential_binding(self) -> CredentialBinding:
        with self._session_lock:
            return self._credential_binding

    @property
    def environment(self) -> FivePaisaEnvironment:
        return self._environment

    @property
    def is_closed(self) -> bool:
        return self._is_closed

    @property
    def client_code(self) -> str:
        binding = self.credential_binding
        return str(binding.public_metadata.get("client_code") or "").strip().upper()

    @property
    def access_token(self) -> str:
        binding = self.credential_binding
        return str(binding.extra_secrets.get("access_token") or "").strip()

    @property
    def request_token(self) -> str:
        binding = self.credential_binding
        return str(binding.extra_secrets.get("request_token") or "").strip()

    def has_credentials(self) -> bool:
        with self._session_lock:
            if self._is_closed:
                return False
            binding = self._credential_binding
            issued_at = self._token_issued_at_utc
        if not has_usable_5paisa_session(binding):
            return False
        if issued_at is None:
            return True
        tok = str(binding.extra_secrets.get("access_token") or "").strip() or None
        return not is_token_expired_by_ist_day_end(
            issued_at,
            now_utc=datetime.now(UTC),
            access_token=tok,
        )

    def has_exchangeable_token(self) -> bool:
        with self._session_lock:
            return (not self._is_closed) and has_exchangeable_request_token(
                self._credential_binding
            )

    def has_totp_credentials(self) -> bool:
        with self._session_lock:
            return (not self._is_closed) and has_totp_login_credentials(self._credential_binding)

    def has_headless_totp_session(self) -> bool:
        with self._session_lock:
            return (not self._is_closed) and has_headless_totp_session_credentials(
                self._credential_binding
            )

    def is_connected(self) -> bool:
        return self._connected and not self._is_closed

    def connect(self) -> None:
        if self._is_closed:
            raise ContractError("[5PAISA] Cannot reconnect a closed FivePaisaRequestData instance")
        self._connected = True

    def disconnect(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        super().disconnect()

    async def aclose(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        with self._session_lock:
            async_eng = self._async_http_engine
        if async_eng is not None:
            await async_eng.aclose()
        super().disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.disconnect()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def get_environment_info(self) -> dict[str, Any]:
        redirect_srv = self.credential_binding.public_metadata.get("redirect_server")
        ws_url = resolve_5paisa_ws_base_url(
            environment=self._environment,
            redirect_server=redirect_srv,
            custom_ws_url=self._profile.market_ws_url if self._environment == "paper" else None,
        )
        return {
            "venue": "5PAISA",
            "environment": self._environment,
            "paper": self.paper,
            "rest_base_url": self._profile.rest_base_url,
            "oauth_login_url": self._profile.oauth_login_url,
            "market_ws_url": ws_url,
            "scrip_master_url": self._profile.scrip_master_url,
            "redirect_server": redirect_srv or "C",
            "verified": True,
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return FivePaisaErrorTranslator.translate(dict(payload), "5PAISA")

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _prepare_wire_call(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None,
        path_params: Mapping[str, Any] | None,
        body: Mapping[str, Any] | None,
        wrap_wcf: bool,
        include_authorization: bool,
    ) -> tuple[str, str, dict[str, str], dict[str, Any] | None]:
        validate_no_control_chars(endpoint_key_or_path, field_name="endpoint_key_or_path")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = method or self._params.get_rest_method(endpoint_key_or_path)
            resolved_path = self._params.get_rest_path(
                endpoint_key_or_path, **(dict(path_params) if path_params else {})
            )
        else:
            raw_p = endpoint_key_or_path.strip()
            if (
                not raw_p
                or "://" in raw_p
                or raw_p.startswith("//")
                or ".." in raw_p
                or "?" in raw_p
                or "#" in raw_p
            ):
                raise ContractError(
                    f"[5PAISA] Invalid relative endpoint path {endpoint_key_or_path!r}"
                )
            resolved_method = method or "POST"
            resolved_path = raw_p if raw_p.startswith("/") else f"/{raw_p}"

        with self._session_lock:
            binding = self._credential_binding
            issued_at = self._token_issued_at_utc

        if include_authorization:
            tok = str(binding.extra_secrets.get("access_token") or "").strip() or None
            if tok is not None:
                eff_issued = issued_at or extract_jwt_issued_at_utc(tok) or datetime.now(UTC)
                if is_token_expired_by_ist_day_end(
                    eff_issued,
                    now_utc=datetime.now(UTC),
                    access_token=tok,
                ):
                    raise ContractError(
                        "[5PAISA] AccessToken has expired (daily 23:59 IST cut or JWT exp); "
                        "refresh session before sending authenticated requests"
                    )

        headers = build_5paisa_headers(
            binding,
            include_authorization=include_authorization,
        )
        wire_body: dict[str, Any] | None = None
        if resolved_method.upper() != "GET" and body is not None:
            if wrap_wcf and not ("head" in body and "body" in body):
                wire_body = build_5paisa_wcf_envelope(binding, body)
            else:
                wire_body = dict(body)
        return resolved_method.upper(), resolved_path, headers, wire_body

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        wrap_wcf: bool = True,
        include_authorization: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute a synchronous 5paisa Xstream HTTP call via `HttpEngine`."""
        if self._is_closed:
            raise ContractError("[5PAISA] FivePaisaRequestData is already closed")
        resolved_method, resolved_path, headers, wire_body = self._prepare_wire_call(
            endpoint_key_or_path,
            method=method,
            path_params=path_params,
            body=body,
            wrap_wcf=wrap_wcf,
            include_authorization=include_authorization,
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="json" if resolved_method != "GET" else "query",
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = self.http_engine.request(
            spec,
            params=params,
            body=wire_body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        wrap_wcf: bool = True,
        include_authorization: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute an asynchronous 5paisa Xstream HTTP call via `AsyncHttpEngine`."""
        if self._is_closed:
            raise ContractError("[5PAISA] FivePaisaRequestData is already closed")
        resolved_method, resolved_path, headers, wire_body = self._prepare_wire_call(
            endpoint_key_or_path,
            method=method,
            path_params=path_params,
            body=body,
            wrap_wcf=wrap_wcf,
            include_authorization=include_authorization,
        )
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="json" if resolved_method != "GET" else "query",
            signed=False,
        )
        self._mark_wire_entered()
        raw_resp = await self.async_http_engine.request(
            spec,
            params=params,
            body=wire_body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    def fetch_public_scrip_master(self, segment: str = "All") -> list[dict[str, str]]:
        """Download public `ScripMaster/segment/{segment}` CSV (no auth required)."""
        if self._is_closed:
            raise ContractError("[5PAISA] FivePaisaRequestData is already closed")
        raw_seg_input = validate_no_control_chars(
            str(segment if segment is not None else "All"), field_name="segment"
        )
        raw_seg = raw_seg_input.strip() or "All"
        seg = _CANONICAL_SCRIP_MASTER_SEGMENTS.get(raw_seg.lower())
        if seg is None:
            allowed = sorted(_CANONICAL_SCRIP_MASTER_SEGMENTS.values())
            raise ContractError(
                f"[5PAISA] Invalid ScripMaster segment {segment!r}; expected one of {allowed}"
            )
        rel_path = f"/VendorsAPI/Service1.svc/ScripMaster/segment/{seg}"
        if self._rate_limiter is not None and not self._rate_limiter.acquire("GET", rel_path):
            raise UnifiedRateLimitError(
                venue="5PAISA",
                message=f"Local RateLimiter rejected GET {rel_path}",
            )
        url = (
            self._profile.scrip_master_url
            if seg == "All"
            else f"{self._profile.rest_base_url}{rel_path}"
        )
        client = self.http_engine._get_client()
        try:
            resp = client.get(url, headers={"Accept": "text/csv,application/json,*/*"})
        except Exception as exc:
            safe_err = redact_5paisa_sensitive_data(str(exc), self.credential_binding)
            raise RequestFailedError(venue="5PAISA", message=safe_err) from None
        if resp.status_code == 429:
            raise UnifiedRateLimitError(venue="5PAISA", response=resp.text)
        if resp.status_code >= 400:
            raise RequestFailedError(
                venue="5PAISA",
                status_code=resp.status_code,
                message=f"GET ScripMaster/segment/{seg} failed with HTTP {resp.status_code}",
            )
        if len(resp.content) > MAX_SCRIP_MASTER_CSV_BYTES:
            raise RequestFailedError(
                venue="5PAISA",
                message=(
                    f"ScripMaster/segment/{seg} payload ({len(resp.content)} bytes) "
                    f"exceeds {MAX_SCRIP_MASTER_CSV_BYTES}-byte safety limit"
                ),
            )
        return parse_5paisa_scrip_master_csv(resp.text)

    # ------------------------------------------------------------------
    # Official Authentication: OAuth URL, TOTP Login, Access Token
    # ------------------------------------------------------------------
    def get_oauth_login_url(
        self,
        *,
        redirect_url: str | None = None,
        state: str | None = None,
    ) -> str:
        """Return official 5paisa OAuth WebVendorLogin URL (`VendorKey`, `ResponseURL`, `State`)."""
        binding = self.credential_binding
        if not binding.api_key:
            raise ContractError("[5PAISA] app_key (VendorKey) is required for OAuth login URL")
        return build_oauth_login_url(
            binding.api_key,
            redirect_url=redirect_url,
            state=state,
            environment=self._environment,
            base_login_url=self._profile.oauth_login_url,
        )

    def bind_oauth_redirect(self, redirect_url: str) -> dict[str, str]:
        """Extract `?RequestToken=<jwt>&state=<state>` from callback URL into active session."""
        tokens = extract_request_token_from_redirect(redirect_url)
        self._update_session_tokens(request_token=tokens.get("request_token"))
        return tokens

    def _update_session_tokens(
        self,
        *,
        access_token: str | None = None,
        request_token: str | None = None,
        refresh_token: str | None = None,
        client_code: str | None = None,
    ) -> None:
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            meta = dict(self._credential_binding.public_metadata)
            if access_token is not None:
                validate_no_control_chars(access_token, field_name="access_token")
                if access_token.strip():
                    norm_tok = normalize_bearer_token(access_token)
                    extra["access_token"] = norm_tok
                    redir = extract_jwt_redirect_server(norm_tok)
                    if redir:
                        meta["redirect_server"] = redir
            if request_token is not None:
                checked_rt = validate_no_control_chars(request_token, field_name="request_token")
                if checked_rt.strip():
                    extra["request_token"] = checked_rt.strip()
            if refresh_token is not None:
                checked_rf = validate_no_control_chars(refresh_token, field_name="refresh_token")
                if checked_rf.strip():
                    extra["refresh_token"] = checked_rf.strip()
            if client_code is not None:
                checked_cc = validate_no_control_chars(client_code, field_name="client_code")
                if checked_cc.strip():
                    meta["client_code"] = checked_cc.strip().upper()
            self._credential_binding = CredentialBinding(
                venue="5PAISA",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=meta,
            )
            self.http_engine.binding = self._credential_binding
            if self._async_http_engine is not None:
                self._async_http_engine.binding = self._credential_binding
            if access_token is not None and access_token.strip():
                norm_jwt = extra.get("access_token")
                self._token_issued_at_utc = extract_jwt_issued_at_utc(norm_jwt) or datetime.now(UTC)

    def totp_login(
        self,
        *,
        client_code: str | None = None,
        totp: str | None = None,
        pin: str | None = None,
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/TOTPLogin` to obtain `RequestToken`."""
        envelope = build_totp_login_payload(
            self.credential_binding,
            client_code=client_code,
            totp=totp,
            pin=pin,
        )
        resp = self.request(
            "totp_login",
            body=envelope,
            operation_kind="write",
            wrap_wcf=False,
            include_authorization=False,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and is_5paisa_payload_success(raw):
            body = raw.get("body") if isinstance(raw.get("body"), Mapping) else raw
            req_tok = (
                str(body.get("RequestToken") or "").strip() if isinstance(body, Mapping) else ""
            )
            if req_tok:
                self._update_session_tokens(
                    request_token=req_tok,
                    client_code=client_code or self.client_code,
                )
        return resp

    def exchange_access_token(
        self,
        *,
        request_token: str | None = None,
        encryption_key: str | None = None,
        user_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /VendorsAPI/Service1.svc/GetAccessToken` to obtain `AccessToken`."""
        envelope = build_access_token_payload(
            self.credential_binding,
            request_token=request_token,
            encryption_key=encryption_key,
            user_id=user_id,
        )
        resp = self.request(
            "get_access_token",
            body=envelope,
            operation_kind="write",
            wrap_wcf=False,
            include_authorization=False,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and is_5paisa_payload_success(raw):
            body = raw.get("body") if isinstance(raw.get("body"), Mapping) else raw
            if isinstance(body, Mapping):
                acc_tok = str(body.get("AccessToken") or "").strip()
                cc = str(body.get("ClientCode") or "").strip()
                ref_tok = str(body.get("RefreshToken") or "").strip()
                if acc_tok:
                    self._update_session_tokens(
                        access_token=acc_tok,
                        refresh_token=ref_tok or None,
                        client_code=cc or None,
                    )
        return resp

    def authenticate_totp_session(
        self,
        *,
        client_code: str | None = None,
        totp: str | None = None,
        pin: str | None = None,
        encryption_key: str | None = None,
        user_id: str | None = None,
    ) -> RequestData:
        """Execute two-step headless `TOTPLogin` -> `GetAccessToken` authentication."""
        totp_resp = self.totp_login(client_code=client_code, totp=totp, pin=pin)
        raw = totp_resp.get_input_data()
        if not (isinstance(raw, Mapping) and is_5paisa_payload_success(raw)):
            return totp_resp
        return self.exchange_access_token(
            request_token=self.request_token,
            encryption_key=encryption_key,
            user_id=user_id,
        )

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[5PAISA___STK] Official 5paisa Xstream provides no bulk cancel_all endpoint; "
            "cancel open orders individually via cancel_order()"
        )
